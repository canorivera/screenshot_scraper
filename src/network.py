"""Network connectivity monitoring with automatic pause/resume."""

import socket
import time
import threading
from datetime import datetime


def check_network(host: str = "8.8.8.8", port: int = 53, timeout: int = 3) -> bool:
    """Quick TCP probe to Google DNS — returns True if the internet is reachable."""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect((host, port))
        sock.close()
        return True
    except (socket.error, OSError):
        return False


def _ts() -> str:
    return datetime.now().strftime("%H:%M:%S")


class NetworkMonitor:
    """
    Lightweight daemon thread that continuously checks connectivity.

    Workers call ``wait_until_online()`` before each task — if the network
    is down they block here until it comes back, keeping the rest of the
    code free of network-awareness logic.
    """

    def __init__(self, check_interval: int = 15):
        self.check_interval = check_interval
        self._offline = threading.Event()      # SET when network is down
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        was_online = True
        while not self._stop.is_set():
            online = check_network()
            if not online and was_online:
                self._offline.set()
                print(f"\n[{_ts()}] NETWORK: Connection lost — workers paused.")
            elif online and not was_online:
                self._offline.clear()
                print(f"[{_ts()}] NETWORK: Connection restored — resuming.")
            was_online = online
            self._stop.wait(self.check_interval)

    def wait_until_online(self, poll_interval: int = 5) -> None:
        """Block the calling thread until connectivity is available."""
        if not self._offline.is_set():
            return
        print(f"[{_ts()}] Waiting for network...")
        while self._offline.is_set() and not self._stop.is_set():
            time.sleep(poll_interval)

    @property
    def is_online(self) -> bool:
        return not self._offline.is_set()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)
