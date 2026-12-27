"""Tests for forecast-quality: which hours are compared, the features and the error."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest
from pyspark.sql import functions as F

from src.backend.analytics.services import forecast_quality as module
from src.backend.analytics.services import taxi_pickups_by_hour as pickups_module
from src.backend.tests.conftest import (
    NOW,
    StubAnalytics,
    make_hbase_reader,
    taxi_frame,
    taxi_row,
)


class FakeModel:
    """Predicts last hour + 1, and keeps the features it was given."""

    name = "xgb"

    def __init__(self) -> None:
        self.features: Any = None

    def predict(self, spark: Any, features: Any) -> Any:
        self.features = features
        return features.withColumn("prediction", F.col("lag_1h") + 1.0)


@pytest.fixture
def fake_model(monkeypatch: pytest.MonkeyPatch) -> FakeModel:
    model = FakeModel()
    monkeypatch.setattr(module, "get_demand_model", lambda: model)
    return model


def use_counts(spark: Any, monkeypatch: pytest.MonkeyPatch, counts: list[int]) -> None:
    """Hourly JFK pickups for the hours that end at NOW, oldest first."""
    rows = [
        taxi_row(NOW - timedelta(hours=len(counts) - index, minutes=-5), 132)
        for index, count in enumerate(counts)
        for _ in range(count)
    ]
    rows.append(taxi_row(NOW - timedelta(minutes=30), 161))   # other zone: ignored
    rows.append(taxi_row(NOW + timedelta(minutes=5), 132))    # hour in progress: ignored
    monkeypatch.setattr(
        pickups_module, "read_hbase", make_hbase_reader(taxi_frame(spark, rows))
    )


def test_compares_each_hour_with_its_forecast(
    spark: Any, monkeypatch: pytest.MonkeyPatch, fake_model: FakeModel
) -> None:
    counts = [index % 5 + 1 for index in range(48)]
    use_counts(spark, monkeypatch, counts)

    result = module.ForecastQuality(1, NOW).compute(spark)

    assert result["model"] == "XGBoost"
    assert [hour["actual"] for hour in result["hours"]] == counts[24:]
    assert [hour["forecast"] for hour in result["hours"]] == [
        count + 1.0 for count in counts[23:47]
    ]
    assert result["hours"][-1]["datetime"] == "2026-12-14T11:59Z"
    errors = [abs(h["forecast"] - h["actual"]) for h in result["hours"]]
    assert result["mae"] == round(sum(errors) / 24, 1)

    last = fake_model.features.orderBy(F.desc("idx")).first()
    assert (last.lag_1h, last.lag_24h) == (counts[46], counts[23])
    assert (last.hour, last.dow) == (6.0, 1.0)   # 11:00 UTC Monday = 06:00 New York


def test_leaves_out_hours_without_records(
    spark: Any, monkeypatch: pytest.MonkeyPatch, fake_model: FakeModel
) -> None:
    # The records start 10 hours into the first day; one quiet hour is real.
    counts = [0] * 10 + [2] * 38
    counts[40] = 0
    use_counts(spark, monkeypatch, counts)

    result = module.ForecastQuality(1, NOW).compute(spark)

    assert [hour["actual"] for hour in result["hours"]] == counts[34:]


def test_no_records_gives_no_error(
    spark: Any, monkeypatch: pytest.MonkeyPatch, fake_model: FakeModel
) -> None:
    use_counts(spark, monkeypatch, [0] * 48)

    assert module.ForecastQuality(1, NOW).compute(spark) == {
        "model": "XGBoost", "mae": None, "hours": [],
    }


def test_known_hours_keeps_short_quiet_runs() -> None:
    assert module.known_hours([0] * 6 + [1] + [0] * 5) == [False] * 6 + [True] * 6


def test_cached_for_five_minutes_per_model_days_and_hour(fake_model: FakeModel) -> None:
    service = module.ForecastQuality(7, NOW.replace(minute=42))

    assert service.cache_ttl_seconds == 300
    assert service.cache_key == "analytics:forecast-quality:xgb:7:2026-12-14T12"


@pytest.mark.parametrize(("days", "status"), [(0, 422), (31, 422), (30, 200)])
def test_endpoint_limits_the_period(open_api_client: Any, days: int, status: int) -> None:
    stub = StubAnalytics({"model": "XGBoost", "mae": None, "hours": []})
    with open_api_client(analytics=stub) as (client, _cache, _analytics):
        response = client.post("/analytics/forecast-quality", json={"days": days})
    assert response.status_code == status
