"""Print Proxy - Intercepta trabajos de impresión y dispara llamadas a API."""

import argparse
import json
import logging
import logging.handlers
import socket
import threading
import time
from pathlib import Path
from urllib import request as urllib_request

# =============================================================================
# Configuración de logging
# =============================================================================

LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

logger = logging.getLogger("print_proxy")
logger.setLevel(logging.DEBUG)

# Handler para archivo con rotación diaria
file_handler = logging.handlers.TimedRotatingFileHandler(
    filename=LOG_DIR / "print_proxy.log",
    when="midnight",
    interval=1,
    backupCount=30,
    encoding="utf-8",
)
file_handler.setLevel(logging.DEBUG)
file_handler.setFormatter(
    logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
)
logger.addHandler(file_handler)

# Handler para consola
console_handler = logging.StreamHandler()
console_handler.setLevel(logging.INFO)
console_handler.setFormatter(logging.Formatter("[%(asctime)s] %(message)s", "%Y-%m-%d %H:%M:%S"))
logger.addHandler(console_handler)

# =============================================================================
# Constantes y estado global
# =============================================================================

POKEMON_COOLDOWN_S = 25.0
BUFFER_SIZE = 65536

_pokemon_lock = threading.Lock()
_last_pokemon_ts = 0.0

# =============================================================================
# Funciones de utilidad
# =============================================================================


def fetch_pokemon(pokemon: str) -> None:
    """Llama a la PokeAPI y registra el resultado."""
    url = f"https://pokeapi.co/api/v2/pokemon/{pokemon}"
    try:
        with urllib_request.urlopen(url, timeout=5) as resp:
            payload = json.load(resp)
            name = payload.get("name")
            height = payload.get("height")
            weight = payload.get("weight")
            logger.info(f"API_POKEMON name={name} height={height} weight={weight}")
    except Exception as e:
        logger.error(f"API_POKEMON_ERROR pokemon={pokemon} error={e}")


def throttle_pokemon() -> bool:
    """Dispara fetch_pokemon si ha pasado el cooldown. Retorna True si se disparó."""
    global _last_pokemon_ts
    now_ts = time.time()
    with _pokemon_lock:
        if now_ts - _last_pokemon_ts < POKEMON_COOLDOWN_S:
            return False
        _last_pokemon_ts = now_ts
    fetch_pokemon("pikachu")
    return True


def _safe_close(sock: socket.socket) -> None:
    """Cierra el socket de forma segura."""
    if sock:
        try:
            sock.close()
        except Exception:
            pass


# =============================================================================
# Manejo de conexiones TCP (trabajos de impresión)
# =============================================================================


def handle_client(
    client_sock: socket.socket,
    client_addr: tuple,
    first_bytes_timeout_s: float,
) -> None:
    """Maneja una conexión de cliente TCP (trabajo de impresión)."""
    client_ip, client_port = client_addr
    total_bytes = 0

    logger.info(f"PRINT_START from={client_ip}:{client_port}")

    try:
        # Esperar primeros bytes
        client_sock.settimeout(first_bytes_timeout_s)
        try:
            first = client_sock.recv(BUFFER_SIZE)
        except socket.timeout:
            logger.warning(
                f"PRINT_NO_DATA_TIMEOUT from={client_ip}:{client_port} "
                f"timeout_s={first_bytes_timeout_s}"
            )
            return

        if not first:
            return

        total_bytes += len(first)
        pokemon_triggered = throttle_pokemon()

        # Leer resto de datos (drenar el socket)
        client_sock.settimeout(None)
        while True:
            data = client_sock.recv(BUFFER_SIZE)
            if not data:
                break
            total_bytes += len(data)

        logger.info(
            f"PRINT_END from={client_ip}:{client_port} "
            f"bytes={total_bytes} pokemon_triggered={pokemon_triggered}"
        )

    except Exception as e:
        logger.error(f"PRINT_ERROR from={client_ip}:{client_port} error={e}")
    finally:
        _safe_close(client_sock)


# =============================================================================
# Relay UDP (discovery de impresoras)
# =============================================================================


def udp_relay(
    listen_host: str,
    listen_port: int,
    target_host: str,
    target_port: int,
    broadcast_host: str,
    broadcast_enabled: bool,
) -> None:
    """Reenvía paquetes UDP de discovery y dispara el cooldown de Pokémon."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((listen_host, listen_port))

    upstream = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    upstream.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    upstream.settimeout(0.2)

    if broadcast_enabled:
        logger.info(
            f"UDP relay on {listen_host}:{listen_port} -> "
            f"{target_host}:{target_port} (+ broadcast {broadcast_host}:{target_port})"
        )
    else:
        logger.info(
            f"UDP relay on {listen_host}:{listen_port} -> {target_host}:{target_port}"
        )

    while True:
        data, src = sock.recvfrom(BUFFER_SIZE)
        src_ip, src_port = src

        # Evita bucles en broadcast (macOS puede recibir su propio broadcast)
        if src_ip == listen_host:
            continue

        throttle_pokemon()

        try:
            upstream.sendto(data, (target_host, target_port))
            if broadcast_enabled and broadcast_host:
                upstream.sendto(data, (broadcast_host, target_port))

            # Reenviar respuestas al cliente original
            while True:
                try:
                    resp, resp_src = upstream.recvfrom(BUFFER_SIZE)
                except socket.timeout:
                    break

                if resp_src and resp_src[0] == listen_host:
                    continue

                sock.sendto(resp, src)

        except Exception as e:
            logger.debug(f"UDP_ERROR error={e}")


# =============================================================================
# Servidor TCP principal
# =============================================================================


def tcp_proxy(
    listen_host: str,
    listen_port: int,
    first_bytes_timeout_s: float,
) -> None:
    """Inicia el servidor TCP que escucha trabajos de impresión."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((listen_host, listen_port))
    srv.listen(200)

    logger.info(f"Listening on {listen_host}:{listen_port}")

    while True:
        client_sock, addr = srv.accept()
        threading.Thread(
            target=handle_client,
            args=(client_sock, addr, first_bytes_timeout_s),
            daemon=True,
        ).start()


# =============================================================================
# Punto de entrada
# =============================================================================


def parse_args() -> argparse.Namespace:
    """Parsea los argumentos de línea de comandos."""
    parser = argparse.ArgumentParser(
        description="Print Proxy - Intercepta trabajos de impresión"
    )
    parser.add_argument("--listen-host", default="0.0.0.0", help="IP para escuchar")
    parser.add_argument("--listen-port", type=int, default=9100, help="Puerto TCP")
    parser.add_argument("--udp-listen-port", type=int, default=3289, help="Puerto UDP discovery")
    parser.add_argument("--udp-target-port", type=int, default=3289, help="Puerto UDP destino")
    parser.add_argument("--udp-target-host", default=None, help="IP UDP destino")
    parser.add_argument("--udp-broadcast", action="store_true", help="Habilitar broadcast UDP")
    parser.add_argument("--udp-broadcast-host", default="192.168.1.255", help="IP broadcast")
    parser.add_argument("--first-bytes-timeout", type=float, default=10.0, help="Timeout primeros bytes")
    parser.add_argument("--verbose", action="store_true", help="Mostrar logs de debug en consola")
    return parser.parse_args()


def main() -> None:
    """Punto de entrada principal."""
    args = parse_args()

    # Ajustar nivel de consola si verbose
    if args.verbose:
        console_handler.setLevel(logging.DEBUG)

    # Iniciar relay UDP si hay destino configurado
    if args.udp_target_host or args.udp_broadcast:
        threading.Thread(
            target=udp_relay,
            args=(
                args.listen_host,
                args.udp_listen_port,
                args.udp_target_host,
                args.udp_target_port,
                args.udp_broadcast_host,
                args.udp_broadcast,
            ),
            daemon=True,
        ).start()

    # Iniciar servidor TCP (solo escucha, no reenvía)
    tcp_proxy(
        args.listen_host,
        args.listen_port,
        first_bytes_timeout_s=args.first_bytes_timeout,
    )


if __name__ == "__main__":
    main()