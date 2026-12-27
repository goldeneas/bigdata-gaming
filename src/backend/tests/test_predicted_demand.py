from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest
from pyspark.sql import functions as F

from src.backend.analytics.services import predicted_demand as module
from src.backend.analytics.zones import NYC_BOROUGHS, TAXI_ZONES
from src.backend.tests.conftest import NOW, make_hbase_reader, taxi_frame, taxi_row


class FakeModel:
    name = "fake"

    def __init__(self) -> None:
        self.features: Any = None

    def predict(self, spark: Any, features: Any) -> Any:
        self.features = features
        return features.withColumn("prediction", F.col("lag_1h") * 2.0 + F.col("lag_24h"))


@pytest.fixture
def fake_model(monkeypatch: pytest.MonkeyPatch) -> FakeModel:
    model = FakeModel()
    monkeypatch.setattr(module, "get_demand_model", lambda: model)
    return model


def test_lags_use_last_hour_and_same_hour_yesterday(
    spark: Any, monkeypatch: pytest.MonkeyPatch, fake_model: FakeModel
) -> None:
    # NOW is 2026-12-14 12:00 UTC, so the predicted hour is 12:00-13:00
    rows = [
        taxi_row(NOW - timedelta(minutes=30), 132),             # 11:30 -> lag_1h
        taxi_row(NOW - timedelta(minutes=50), 132),             # 11:10 -> lag_1h
        taxi_row(NOW - timedelta(hours=23, minutes=30), 132),   # yesterday 12:30 -> lag_24h
        taxi_row(NOW - timedelta(hours=2), 132),                # 10:00 -> neither
        taxi_row(NOW + timedelta(minutes=5), 132),              # after now -> ignored
        taxi_row(NOW - timedelta(minutes=10), 161),             # 11:50 -> lag_1h
    ]
    monkeypatch.setattr(module, "read_hbase", make_hbase_reader(taxi_frame(spark, rows)))

    result = module.PredictedDemand(now=NOW).compute(spark)
    by_id = {item["zone_id"]: item for item in result}

    assert by_id[132]["last_hour"] == 2
    assert by_id[132]["predicted"] == 5.0   # 2 * 2 + 1
    assert by_id[161]["predicted"] == 2.0
    assert by_id[4]["predicted"] == 0.0     # a zone without rides is still included
    nyc = {zone.id for zone in TAXI_ZONES.values() if zone.borough in set(NYC_BOROUGHS)}
    assert set(by_id) == nyc
    assert result[0]["zone_id"] == 132      # sorted by predicted demand


def test_hour_and_day_are_new_york_time(
    spark: Any, monkeypatch: pytest.MonkeyPatch, fake_model: FakeModel
) -> None:
    monkeypatch.setattr(module, "read_hbase", make_hbase_reader(taxi_frame(spark, [])))

    module.PredictedDemand(now=NOW).compute(spark)
    row = fake_model.features.select("hour", "dow").first()

    assert row.hour == 7.0   # 12:00 UTC = 07:00 in New York in December
    assert row.dow == 1.0    # Monday (0 = Sunday)


def test_cache_key_has_model_and_hour(fake_model: FakeModel) -> None:
    service = module.PredictedDemand(now=NOW.replace(minute=42))
    assert service.cache_key == "analytics:predicted-demand:fake:2026-12-14T12"