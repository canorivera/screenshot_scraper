"""Adaptive rate limiter with circuit-breaker pattern.

Shared across all worker threads so that a spike in failures from the
Wayback Machine slows *every* worker down, not just the one that hit the
error.
"""

import time
import random
import threading
from collections import deque


class RateLimiter:
    """
    Thread-safe rate limiter.

    * ``wait()``         — sleep the base delay + jitter before each request.
    * ``backoff_wait()`` — exponential backoff on retries.
    * Circuit breaker: when recent failures exceed *failure_threshold* within
      *failure_window* seconds, an extra *circuit_pause* is added to every
      ``wait()`` call until the failure rate drops.
    """

    def __init__(
        self,
        base_delay: float = 5.0,
        max_delay: float = 180.0,
        backoff_base: float = 2.0,
        jitter_max: float = 4.0,
        failure_threshold: int = 15,
        failure_window: float = 60.0,
        circuit_pause: float = 75.0,
    ):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.backoff_base = backoff_base
        self.jitter_max = jitter_max
        self.failure_threshold = failure_threshold
        self.failure_window = failure_window
        self.circuit_pause = circuit_pause

        self._failures: deque = deque()
        self._lock = threading.Lock()
        self._circuit_open = False

    # ── Public API ────────────────────────────────────────────────────

    def wait(self) -> None:
        """Sleep the polite inter-request delay (+ circuit-breaker penalty)."""
        delay = self.base_delay + random.uniform(0, self.jitter_max)
        if self._circuit_open:
            delay += self.circuit_pause
        time.sleep(delay)

    def backoff_wait(self, attempt: int) -> float:
        """Exponential back-off sleep.  Returns the actual delay used."""
        delay = min(self.backoff_base ** attempt, self.max_delay)
        delay += random.uniform(0, self.jitter_max)
        time.sleep(delay)
        return delay

    def record_failure(self) -> None:
        with self._lock:
            now = time.time()
            self._failures.append(now)
            self._prune()
            if (
                len(self._failures) >= self.failure_threshold
                and not self._circuit_open
            ):
                self._circuit_open = True
                print(
                    f"[RateLimiter] Circuit OPEN — "
                    f"{len(self._failures)} failures in {self.failure_window}s.  "
                    f"Adding {self.circuit_pause}s to every request."
                )

    def record_success(self) -> None:
        with self._lock:
            self._prune()
            if self._circuit_open and len(self._failures) < self.failure_threshold // 2:
                self._circuit_open = False
                print("[RateLimiter] Circuit CLOSED — failure rate back to normal.")

    @property
    def is_circuit_open(self) -> bool:
        return self._circuit_open

    # ── Internal ──────────────────────────────────────────────────────

    def _prune(self) -> None:
        cutoff = time.time() - self.failure_window
        while self._failures and self._failures[0] < cutoff:
            self._failures.popleft()
