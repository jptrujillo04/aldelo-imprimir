"""Print Proxy - puente entre Aldelo (TCP) y una impresora local de macOS."""

import argparse
import json
import logging
import logging.handlers
import shutil
import socket
import subprocess
import tempfile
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
console_handler.setFormatter(
    logging.Formatter("[%(asctime)s] %(message)s", "%Y-%m-%d %H:%M:%S")
)
logger.addHandler(console_handler)

# =============================================================================
# Constantes y estado global
# =============================================================================

POKEMON_COOLDOWN_S = 25.0
BUFFER_SIZE = 65536
DEFAULT_TIMEOUT_S = 2.0

_pokemon_lock = threading.Lock()
_last_pokemon_ts = 0.0

# =============================================================================
# Funciones de utilidad
# =============================================================================


def fetch_pokemon(pokemon: str) -> None:
    """Llama a la PokeAPI y registra el resultado."""
    logger.info(f"API_POKEMON_CALL pokemon={pokemon}")
    url = f"https://pokeapi.co/api/v2/pokemon/{pokemon}"
    try:
        with urllib_request.urlopen(url, timeout=5) as resp:
            payload = json.load(resp)
            name = payload.get("name")
            height = payload.get("height")
            weight = payload.get("weight")
            logger.info(
                f"API_POKEMON name={name} height={height} weight={weight}"
            )
    except Exception as exc:
        logger.error(f"API_POKEMON_ERROR pokemon={pokemon} error={exc}")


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


def _unique_processed_name(processed_dir: Path, original_name: str) -> Path:
    """Genera un nombre único dentro de processed_dir."""
    ts = time.strftime("%Y%m%d-%H%M%S")
    candidate = processed_dir / f"{ts}_{original_name}"
    counter = 1
    while candidate.exists():
        candidate = processed_dir / f"{ts}_{counter}_{original_name}"
        counter += 1
    return candidate


def receive_print_job(
    client_sock: socket.socket, spool_dir: Path, timeout_s: float
) -> tuple[Path, int]:
    """Lee los datos del cliente y los guarda en un archivo temporal."""
    spool_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        delete=False, dir=spool_dir, prefix="job_", suffix=".bin"
    ) as temp_file:
        temp_path = Path(temp_file.name)
        total_bytes = 0
        client_sock.settimeout(timeout_s)

        while True:
            try:
                chunk = client_sock.recv(BUFFER_SIZE)
            except socket.timeout:
                if total_bytes == 0:
                    raise TimeoutError("Cliente no envió datos iniciales")
                break

            if not chunk:
                break

            temp_file.write(chunk)
            total_bytes += len(chunk)

    return temp_path, total_bytes


def send_to_printer(
    file_path: Path, printer_name: str, raw_mode: bool
) -> None:
    """Envía el archivo a la impresora local usando lp."""
    cmd = ["lp", "-d", printer_name]
    if raw_mode:
        cmd += ["-o", "raw"]
    cmd.append(str(file_path))
    subprocess.run(cmd, check=True)


def archive_job(file_path: Path, processed_dir: Path) -> Path:
    """Mueve el archivo procesado a la carpeta de históricos."""
    processed_dir.mkdir(parents=True, exist_ok=True)
    destination = _unique_processed_name(processed_dir, file_path.name)
    shutil.move(str(file_path), destination)
    return destination


def handle_client(
    client_sock: socket.socket,
    client_addr: tuple[str, int],
    printer_name: str,
    spool_dir: Path,
    processed_dir: Path,
    client_timeout_s: float,
    raw_mode: bool,
) -> None:
    client_ip, client_port = client_addr
    logger.info(f"PRINT_START from={client_ip}:{client_port}")

    temp_path: Path | None = None
    total_bytes = 0
    pokemon_triggered = False

    try:
        temp_path, total_bytes = receive_print_job(
            client_sock, spool_dir, client_timeout_s
        )

        if total_bytes == 0:
            logger.warning(
                f"PRINT_EMPTY from={client_ip}:{client_port} temp={temp_path}"
            )
            return

        pokemon_triggered = throttle_pokemon()
        send_to_printer(temp_path, printer_name, raw_mode)
        destination = archive_job(temp_path, processed_dir)

        logger.info(
            f"PRINT_DONE from={client_ip}:{client_port} bytes={total_bytes} "
            f"dest={destination} pokemon_triggered={pokemon_triggered}"
        )

    except TimeoutError as exc:
        logger.warning(
            f"PRINT_TIMEOUT from={client_ip}:{client_port} error={exc}"
        )
    except subprocess.CalledProcessError as exc:
        logger.error(
            f"PRINT_LP_ERROR from={client_ip}:{client_port} error={exc}"
        )
    except Exception as exc:
        logger.error(
            f"PRINT_ERROR from={client_ip}:{client_port} error={exc}"
        )
    finally:
        try:
            client_sock.close()
        except Exception:
            pass

        # Si hubo error antes de archivar, limpiamos el temporal
        if temp_path and temp_path.exists():
            try:
                temp_path.unlink()
            except Exception:
                pass


def start_server(
    listen_host: str,
    listen_port: int,
    printer_name: str,
    spool_dir: Path,
    processed_dir: Path,
    client_timeout_s: float,
    raw_mode: bool,
) -> None:
    """Inicia el servidor TCP que finge ser la impresora de red."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((listen_host, listen_port))
    srv.listen(20)

    logger.info(
        f"Listening on {listen_host}:{listen_port} "
        f"-> printer={printer_name}"
    )

    try:
        while True:
            client_sock, addr = srv.accept()
            threading.Thread(
                target=handle_client,
                args=(
                    client_sock,
                    addr,
                    printer_name,
                    spool_dir,
                    processed_dir,
                    client_timeout_s,
                    raw_mode,
                ),
                daemon=True,
            ).start()
    finally:
        srv.close()


# =============================================================================
# Punto de entrada
# =============================================================================


def parse_args() -> argparse.Namespace:
    """Parsea los argumentos de línea de comandos."""
    parser = argparse.ArgumentParser(
        description="Proxy TCP que reenvía trabajos a una impresora local"
    )
    default_spool = Path("/tmp/aldelo_spool")
    parser.add_argument(
        "--listen-host",
        default="0.0.0.0",
        help="IP donde el servidor TCP aceptará conexiones (default: todas)",
    )
    parser.add_argument(
        "--listen-port",
        type=int,
        default=9100,
        help="Puerto en el que escuchará el proxy (default: 9100)",
    )
    parser.add_argument(
        "--printer-name",
        default="PDFwriter",
        help="Nombre de la impresora local configurada en macOS",
    )
    parser.add_argument(
        "--spool-dir",
        type=Path,
        default=default_spool,
        help="Carpeta donde se guardan temporalmente los trabajos",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=default_spool / "processed",
        help="Carpeta donde se archivan los trabajos ya enviados",
    )
    parser.add_argument(
        "--client-timeout",
        type=float,
        default=DEFAULT_TIMEOUT_S,
        help="Timeout (s) para considerar que el cliente dejó de enviar datos",
    )
    parser.add_argument(
        "--no-raw",
        action="store_true",
        help="Desactiva la opción -o raw al invocar lp",
    )
    parser.add_argument(
        "--verbose", action="store_true", help="Mostrar logs de debug en consola"
    )
    return parser.parse_args()


def main() -> None:
    """Punto de entrada principal."""
    args = parse_args()

    if args.verbose:
        console_handler.setLevel(logging.DEBUG)

    start_server(
        listen_host=args.listen_host,
        listen_port=args.listen_port,
        printer_name=args.printer_name,
        spool_dir=args.spool_dir,
        processed_dir=args.processed_dir,
        client_timeout_s=args.client_timeout,
        raw_mode=not args.no_raw,
    )


if __name__ == "__main__":
    main()