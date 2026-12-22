"""Public tests for Part 1 RDD fundamentals.

These tests define core behavior without revealing the implementation.
"""

import pytest

from tasks import (
    compute_analysis_by_type,
    compute_average_feature,
    filter_wines_by_quality,
    quality_distribution,
    repartition_rdd,
)


def sample_rows(sc):
    return sc.parallelize([
        ["7.4", "0.7", "0", "1.9", "0.076", "11", "34", "0.9978", "3.51", "0.56", "9.4", "5", "red"],
        ["7.8", "0.88", "0", "2.6", "0.098", "25", "67", "0.9968", "3.2", "0.68", "10.5", "7", "white"],
        ["7.0", "0.5", "0.1", "2.0", "0.070", "15", "40", "0.9970", "3.3", "0.60", "10.0", "6", "red"],
    ])


def test_filter_wines_by_quality(sc):
    result = filter_wines_by_quality(sample_rows(sc), 7, "gte")
    assert result.count() == 1
    assert result.first()[-2] == "7"


def test_filter_rejects_unknown_comparator(sc):
    with pytest.raises(ValueError):
        filter_wines_by_quality(sample_rows(sc), 7, "gt")


def test_compute_average_feature(sc):
    result = compute_average_feature(sample_rows(sc), 10)
    assert result == pytest.approx((9.4 + 10.5 + 10.0) / 3)


def test_quality_distribution(sc):
    assert sorted(quality_distribution(sample_rows(sc)).collect()) == [(5, 1), (6, 1), (7, 1)]


def test_analysis_by_type(sc):
    result = dict(compute_analysis_by_type(sample_rows(sc)).collect())
    assert result["red"] == pytest.approx(9.7)
    assert result["white"] == pytest.approx(10.5)


def test_repartition_rdd(sc):
    assert repartition_rdd(sample_rows(sc), 2).getNumPartitions() == 2
