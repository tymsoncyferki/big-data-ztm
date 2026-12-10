"""Smoke-test saved HDFS model without Kafka or Cassandra.

Requires an activated model, e.g. `bash scripts/train-model.sh --mode mock --activate`.
Use the exact same inference adapter as the real Streaming foreachBatch.
"""
from __future__ import annotations

import sys
from datetime import datetime

sys.path.insert(0, "/opt/project/spark/streaming")

from ml_common import build_spark
from inference import add_predictions


def main():
    spark = build_spark("ztm-model-inference-smoke")
    try:
        gps = spark.createDataFrame([
            ("test-1", "smoke-trip", "1001", datetime(2026, 11, 28, 16, 0), 52.23, 21.01, 3),
            ("test-2", "smoke-trip", "1002", datetime(2026, 11, 28, 18, 0), 52.18, 21.04, 0),
        ], "record_id string, trip_id string, side_number string, event_time timestamp, "
           "lat double, lon double, route_type int")
        result = add_predictions(gps).select(
            "record_id", "predicted_delay_s", "prediction_status",
            "model_version", "prediction_horizon_s",
        )
        rows = result.collect()
        for r in rows:
            print(r.asDict())
        assert all(r["predicted_delay_s"] is not None for r in rows), (
            "No model inference result. Ensure an active mock/real model exists in HDFS."
        )
        assert all(r["prediction_status"] in ("mock", "trained", "trained_partial") for r in rows), (
            "Model source missing or not labelled."
        )
        print("SMOKE TEST PASSED: active Spark ML model loaded and scored both rows")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
