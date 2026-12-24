import signal
import socket
import subprocess
import sys
import webbrowser
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from threading import Event, Thread
from time import monotonic

from pydantic import ValidationError
from uvicorn import Config, Server

from backend.settings import LOOPBACK_HOST, PROJECT_ROOT, ServerSettings


COMPOSE = ("docker", "compose")
SERVICES = ("postgres", "frontend")


def http_ready(port: int, path: str) -> bool:
    with closing(HTTPConnection(LOOPBACK_HOST, port, timeout=1)) as connection:
        try:
            connection.request("GET", path)
            return connection.getresponse().status == 200
        except (OSError, HTTPException):
            return False


def open_when_ready(
    settings: ServerSettings, server: Server, ready: Event, stopping: Event
) -> None:
    deadline = monotonic() + 30
    while not stopping.is_set() and monotonic() < deadline:
        if http_ready(settings.backend_port, "/health") and http_ready(
            settings.frontend_port, "/"
        ):
            if stopping.is_set() or server.should_exit:
                return
            ready.set()
            print(f"whitebox hazır. {settings.frontend_origin}", flush=True)
            try:
                if webbrowser.open(settings.frontend_origin, new=2):
                    return
            except (OSError, webbrowser.Error):
                pass
            print("Yukarıdaki adresi tarayıcıdan açabilirsin.", flush=True)
            return
        stopping.wait(0.25)

    if not stopping.is_set():
        server.should_exit = True


def serve(settings: ServerSettings, listener: socket.socket) -> None:
    server = Server(
        Config(
            "backend.main:app",
            host=LOOPBACK_HOST,
            port=settings.backend_port,
            access_log=False,
            timeout_graceful_shutdown=10,
        )
    )
    ready = Event()
    stopping = Event()
    Thread(
        target=open_when_ready, args=(settings, server, ready, stopping), daemon=True
    ).start()
    try:
        server.run(sockets=[listener])
    finally:
        stopping.set()

    if not ready.is_set():
        raise RuntimeError("Backend veya frontend sağlık kontrolü tamamlanamadı.")


def run() -> None:
    settings = ServerSettings()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        if sys.platform == "win32":
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind((LOOPBACK_HOST, settings.backend_port))
        except OSError as error:
            raise RuntimeError(
                f"Backend portu {settings.backend_port} kullanılamıyor. {error}"
            ) from error

        running = subprocess.run(
            [*COMPOSE, "ps", "--status", "running", "--services", *SERVICES],
            cwd=PROJECT_ROOT,
            check=True,
            stdout=subprocess.PIPE,
            text=True,
        ).stdout.split()
        started_services = [service for service in SERVICES if service not in running]

        try:
            print("PostgreSQL ve frontend başlatılıyor.", flush=True)
            subprocess.run(
                [
                    *COMPOSE,
                    "up",
                    "--build",
                    "--detach",
                    "--wait",
                    "--wait-timeout",
                    "90",
                    *SERVICES,
                ],
                cwd=PROJECT_ROOT,
                check=True,
            )
            print("Veritabanı migration'ları uygulanıyor.", flush=True)
            subprocess.run(
                [sys.executable, "-m", "alembic", "upgrade", "head"],
                cwd=PROJECT_ROOT,
                check=True,
            )
            serve(settings, listener)
        finally:
            if started_services:
                subprocess.run(
                    [*COMPOSE, "stop", "--timeout", "10", *started_services],
                    cwd=PROJECT_ROOT,
                    check=True,
                )


def main() -> int:
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    if sys.platform == "win32":
        signal.signal(signal.SIGBREAK, signal.default_int_handler)

    try:
        run()
    except KeyboardInterrupt:
        print("whitebox kapatıldı.", flush=True)
    except (OSError, RuntimeError, subprocess.CalledProcessError, ValidationError) as error:
        print(f"whitebox işlemi tamamlanamadı. {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
