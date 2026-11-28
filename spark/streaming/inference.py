"""Replaceable inference adapter, executed on each GPS micro-batch.

The feature schema is deliberately small and identical for real/mock models.
No fitted model -> NULL prediction and explicit unavailable status, not fake data.
"""
from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, functions as F

from model_contract import VECTOR_COLUMNS, HORIZON_S, FEATURE_VERSION, FEATURE_COLUMNS, prepare_features
from model_store import ActiveModel

LOG = logging.getLogger("ztm-inference")
REGISTRY = ActiveModel()
ENABLED = os.getenv("ENABLE_MODEL_INFERENCE", "true").lower() == "true"


def empty_prediction(frame: DataFrame, status: str) -> DataFrame:
    return (frame.withColumn("predicted_delay_s", F.lit(None).cast("double"))
            .withColumn("prediction_status", F.lit(status))
            .withColumn("model_version", F.lit(None).cast("string"))
            .withColumn("prediction_horizon_s", F.lit(None).cast("int")))


def add_predictions(frame: DataFrame) -> DataFrame:
    if not ENABLED:
        return empty_prediction(frame, "disabled")
    try:
        model, metadata = REGISTRY.get(frame.sparkSession)
        if model is None:
            return empty_prediction(frame, "unavailable")
        if metadata.get("feature_version") != FEATURE_VERSION or tuple(metadata.get("feature_columns", ())) != FEATURE_COLUMNS:
            raise ValueError(f"Model contract mismatch for active {metadata.get('version')}")
        transformed = model.transform(prepare_features(frame))
        # Bound the output to the same physical range allowed for delay labels.
        result = (transformed
                  .withColumn("predicted_delay_s", F.least(F.lit(7200.0),
                              F.greatest(F.lit(-7200.0), F.col("prediction").cast("double"))))
                  .withColumn("prediction_status", F.when(
                      F.lit(metadata["mode"] == "real") &
                      ((F.col("_model_weather_missing") > 0.5) |
                       (F.col("_model_air_missing") > 0.5)),
                      F.lit("trained_partial")
                  ).otherwise(F.lit("trained" if metadata["mode"] == "real" else "mock")))
                  .withColumn("model_version", F.lit(metadata["version"]))
                  .withColumn("prediction_horizon_s", F.lit(int(metadata.get("target_horizon_s", HORIZON_S)))))
        return result.drop("features", "prediction", *VECTOR_COLUMNS)
    except Exception:
        LOG.exception("ML prediction unavailable; saving GPS without predictions")
        return empty_prediction(frame, "error")
