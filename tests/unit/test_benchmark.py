"""Unit tests for stable benchmark percentile calculation."""

import pytest

from scripts.benchmark import Metrics, nearest_rank_percentile


def test_metrics_distinguish_created_transfers_and_deduplicated_retries() -> None:
    metrics = Metrics()
    metrics.record(latency_ms=12.0, status_code=201, replayed=False)
    metrics.record(latency_ms=8.0, status_code=201, replayed=True)
    metrics.record(latency_ms=5.0, status_code=409, replayed=False)

    assert metrics.requests == 3
    assert metrics.created_transfers == 1
    assert metrics.deduplicated_retries == 1
    assert metrics.failures == 1


def test_nearest_rank_percentiles_are_reported_without_interpolation() -> None:
    samples = [10.0, 20.0, 30.0, 40.0]
    assert nearest_rank_percentile(samples, 50) == 20.0
    assert nearest_rank_percentile(samples, 95) == 40.0
    assert nearest_rank_percentile(samples, 99) == 40.0


def test_nearest_rank_percentile_handles_empty_samples() -> None:
    assert nearest_rank_percentile([], 95) == 0.0


def test_nearest_rank_percentile_rejects_invalid_percentile() -> None:
    with pytest.raises(ValueError):
        nearest_rank_percentile([1.0], 0)
    with pytest.raises(ValueError):
        nearest_rank_percentile([1.0], 101)
