"""
Retry delay calculation for the three supported strategies. Pure function,
easy to unit test in isolation (see tests/test_retry_policy.py).
"""
from app.models import RetryStrategy


def compute_delay_seconds(strategy: RetryStrategy, attempt: int, base_delay: int, max_delay: int) -> int:
    """
    attempt is 1-indexed: this is the delay before the *next* attempt after
    `attempt` failures have occurred.

    FIXED:        base_delay
    LINEAR:       base_delay * attempt
    EXPONENTIAL:  base_delay * 2^(attempt-1)
    All strategies are capped at max_delay.
    """
    if attempt < 1:
        attempt = 1

    if strategy == RetryStrategy.FIXED:
        delay = base_delay
    elif strategy == RetryStrategy.LINEAR:
        delay = base_delay * attempt
    elif strategy == RetryStrategy.EXPONENTIAL:
        delay = base_delay * (2 ** (attempt - 1))
    else:
        raise ValueError(f"Unknown retry strategy: {strategy}")

    return min(delay, max_delay)
