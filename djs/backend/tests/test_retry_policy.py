from app.worker.retry import compute_delay_seconds
from app.models import RetryStrategy


def test_fixed_strategy_returns_constant_delay():
    assert compute_delay_seconds(RetryStrategy.FIXED, attempt=1, base_delay=10, max_delay=1000) == 10
    assert compute_delay_seconds(RetryStrategy.FIXED, attempt=5, base_delay=10, max_delay=1000) == 10


def test_linear_strategy_scales_with_attempt():
    assert compute_delay_seconds(RetryStrategy.LINEAR, attempt=1, base_delay=5, max_delay=1000) == 5
    assert compute_delay_seconds(RetryStrategy.LINEAR, attempt=3, base_delay=5, max_delay=1000) == 15
    assert compute_delay_seconds(RetryStrategy.LINEAR, attempt=4, base_delay=5, max_delay=1000) == 20


def test_exponential_strategy_doubles_each_attempt():
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=1, base_delay=2, max_delay=1000) == 2
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=2, base_delay=2, max_delay=1000) == 4
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=3, base_delay=2, max_delay=1000) == 8
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=4, base_delay=2, max_delay=1000) == 16


def test_delay_is_capped_at_max_delay():
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=10, base_delay=5, max_delay=60) == 60
    assert compute_delay_seconds(RetryStrategy.LINEAR, attempt=100, base_delay=5, max_delay=60) == 60


def test_attempt_below_one_is_clamped_to_one():
    assert compute_delay_seconds(RetryStrategy.FIXED, attempt=0, base_delay=7, max_delay=100) == 7
    assert compute_delay_seconds(RetryStrategy.EXPONENTIAL, attempt=-3, base_delay=7, max_delay=100) == 7
