"""
Retry handler with exponential backoff, jitter, and circuit breaker.
Provides configurable retry policies for resilient data operations.
"""
import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)


@dataclass
class RetryPolicy:
    max_retries: int = 3
    base_delay: float = 1.0
    max_delay: float = 60.0
    exponential_base: float = 2.0
    jitter: bool = True
    retryable_exceptions: tuple = (Exception,)

    def calculate_delay(self, attempt: int) -> float:
        delay = min(self.base_delay * (self.exponential_base ** attempt), self.max_delay)
        if self.jitter:
            delay = delay * (0.5 + random.random() * 0.5)
        return delay


@dataclass
class CircuitBreaker:
    failure_threshold: int = 5
    recovery_timeout: float = 60.0
    failure_count: int = 0
    last_failure_time: float = 0.0
    state: str = "closed"  # "closed", "open", "half_open"

    def record_success(self):
        self.failure_count = 0
        self.state = "closed"

    def record_failure(self):
        self.failure_count += 1
        self.last_failure_time = time.time()
        if self.failure_count >= self.failure_threshold:
            self.state = "open"

    def allow_request(self) -> bool:
        if self.state == "closed":
            return True
        if self.state == "open":
            if time.time() - self.last_failure_time > self.recovery_timeout:
                self.state = "half_open"
                return True
            return False
        return True  # half_open allows one request


class RetryHandler:
    """Manages retry logic with exponential backoff and circuit breaker."""

    def __init__(self, policy: RetryPolicy | None = None):
        self.policy = policy or RetryPolicy()
        self.circuit_breaker = CircuitBreaker()
        self.total_retries = 0
        self.total_failures = 0
        self.total_successes = 0
        logger.info("RetryHandler initialized")

    async def execute(self, func: Callable, *args, **kwargs) -> Any:
        """Execute a function with retry logic and circuit breaker."""
        if not self.circuit_breaker.allow_request():
            raise RuntimeError(f"Circuit breaker is open — too many failures")
        last_exception = None
        for attempt in range(self.policy.max_retries + 1):
            try:
                result = await func(*args, **kwargs) if asyncio.iscoroutinefunction(func) else func(*args, **kwargs)
                self.circuit_breaker.record_success()
                self.total_successes += 1
                return result
            except self.policy.retryable_exceptions as e:
                last_exception = e
                self.total_retries += 1
                self.circuit_breaker.record_failure()
                if attempt < self.policy.max_retries:
                    delay = self.policy.calculate_delay(attempt)
                    logger.warning("Attempt %d failed: %s. Retrying in %.1fs...", attempt+1, e, delay)
                    await asyncio.sleep(delay)
                else:
                    self.total_failures += 1
                    logger.error("All %d attempts failed: %s", self.policy.max_retries, e)
        raise last_exception

    def get_stats(self) -> dict[str, Any]:
        return {"total_retries": self.total_retries, "total_failures": self.total_failures,
                "total_successes": self.total_successes, "circuit_state": self.circuit_breaker.state}
