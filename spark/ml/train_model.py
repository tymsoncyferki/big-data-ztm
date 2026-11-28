"""Daily full retraining from HDFS history, with chronological validation.

Small history: 80/20 chronological holdout plus 15 min purge.
At least 30 complete historical dates: last 28 train, next 2 validate.
Both splits are sampled separately and deterministically, if necessary.
The active model changes only when a quality gate passes.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import uuid
from datetime import datetime, timedelta, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, SparkSession, functions as F

from ml_common import BatchLock, HDFS, build_spark, exists, atomic_write_text, write_text
from model_contract import (
    FEATURE_COLUMNS, FEATURE_VERSION, HORIZON_S, TARGET, VECTOR_COLUMNS, prepare_features,
)
from model_store import MODEL_ROOT, version_dir, active_metadata

LOG = logging.getLogger("ztm-train")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def mock_data(spark: SparkSession) -> DataFrame:
    """Explicit smoke-test input; never confused with actual transit delay."""
    base = datetime(2026, 11, 2, 5, 0, 0)
    rows = []
    for i in range(960):
        when = base + timedelta(minutes=12 * i)
        lat = 52.05 + ((i * 13) % 280) / 1000.0
        lon = 20.80 + ((i * 17) % 420) / 1000.0
        route_type = 0 if i % 3 == 0 else 3
        target = 35 + (80 if when.hour in (7, 8, 16, 17) else 0) + 20 * route_type + (i % 7) * 3
        rows.append((when, lat, lon, route_type, float(target)))
    return spark.createDataFrame(rows,
        "event_time timestamp, lat double, lon double, route_type int, target_delay_s double")


def real_data(spark: SparkSession) -> DataFrame:
    path = f"{HDFS}/data/enriched/ml_dataset"
    if not exists(spark, path):
        raise RuntimeError(f"Missing {path}; run the ML dataset build first")
    return spark.read.parquet(path)


def choose_window(frame: DataFrame, mode: str) -> tuple[DataFrame, int | None, str]:
    """Select at most 30 days and determine the start of validation."""
    time_column = "event_time_utc" if "event_time_utc" in frame.columns else "event_time"
    frame = frame.withColumn("_sort_time", F.col(time_column).cast("long"))
    bounds = frame.agg(F.min("_sort_time").alias("start"), F.max("_sort_time").alias("end")).first()
    if not bounds or bounds["start"] is None:
        raise RuntimeError("No labelled observations with valid event time")
    max_epoch = int(bounds["end"])
    frame = frame.filter(F.col("_sort_time") >= max_epoch - 30 * 86400)
    if mode == "real":
        end_date = datetime.fromtimestamp(max_epoch, timezone.utc).date() - timedelta(days=1)
        start_date = end_date - timedelta(days=29)
        # Only use 28/2 when *each* of the 30 dates has examples.
        days = (frame.filter(F.to_date(F.from_unixtime("_sort_time")).between(
                start_date.isoformat(), end_date.isoformat()))
                .select(F.to_date(F.from_unixtime("_sort_time")).alias("d")).distinct().count())
        if days == 30:
            frame = frame.filter(F.to_date(F.from_unixtime("_sort_time")).between(
                start_date.isoformat(), end_date.isoformat()))
            border = int(datetime.combine(end_date - timedelta(days=1),
                          datetime.min.time(), tzinfo=timezone.utc).timestamp())
            return frame, border, "28d_train_2d_validation"
    # Handle the initial few hours/days and synthetic mode without imposing days.
    quantile = frame.approxQuantile("_sort_time", [0.80], 0.001)
    if not quantile:
        raise RuntimeError("Insufficient timestamps for chronological split")
    return frame, int(quantile[0]), "adaptive_80_20"


def split_time(frame: DataFrame, border: int, purge_s: int) -> tuple[DataFrame, DataFrame]:
    return (frame.filter(F.col("_sort_time") <= border - purge_s),
            frame.filter(F.col("_sort_time") > border))


def stable_cap(frame: DataFrame, max_rows: int) -> DataFrame:
    """Partition-independent, repeatable choice of records after time split."""
    # Full sort runs only if the cap is needed; otherwise preserve every example.
    if frame.limit(max_rows + 1).count() <= max_rows:
        return frame
    keys = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in
            ("_sort_time", "trip_id", "side_number", "lat", "lon") if c in frame.columns]
    tie_break = F.xxhash64(*[F.col(c).cast("string") for c in sorted(frame.columns)])
    return frame.orderBy(F.xxhash64(*keys), tie_break).limit(max_rows)


def metric_row(predictions: DataFrame) -> dict[str, float]:
    values = predictions.agg(
        F.avg(F.abs(F.col("prediction") - F.col(TARGET))).alias("mae_s"),
        F.sqrt(F.avg(F.pow(F.col("prediction") - F.col(TARGET), 2))).alias("rmse_s"),
    ).first()
    metrics = {k: float(values[k]) for k in ("mae_s", "rmse_s")}
    if not all(math.isfinite(v) for v in metrics.values()):
        raise RuntimeError(f"Nonfinite metrics: {metrics}")
    return metrics


def gate(spark: SparkSession, new_model: PipelineModel, valid: DataFrame,
         new_metrics: dict, mode: str, valid_start: int) -> tuple[bool, dict]:
    """Compare on the SAME independent holdout; avoid unfair overlapping histories."""
    baseline = valid.agg(F.avg(F.abs(F.col(TARGET)))).first()[0]
    baseline = float(baseline)
    detail: dict = {"zero_baseline_mae_s": baseline}
    if not math.isfinite(baseline) or new_metrics["mae_s"] >= baseline:
        return False, {**detail, "reason": "not_better_than_zero_baseline"}
    active = active_metadata(spark)
    if active is None or active.get("mode") != mode:
        return True, {**detail, "reason": "first_model_for_mode"}
    if active.get("feature_version") != FEATURE_VERSION:
        return True, {**detail, "reason": "new_feature_contract"}
    # A validation set already seen in the active model's training is NOT a fair
    # comparison; keep the old model until enough genuinely new labels arrive.
    prior_train_max = active.get("train_max_epoch")
    if prior_train_max is None or int(prior_train_max) >= valid_start:
        return False, {**detail, "reason": "validation_overlaps_active_training"}
    previous = PipelineModel.load(f"{version_dir(active['version'])}/pipeline")
    old_metrics = metric_row(previous.transform(valid))
    detail["previous_model_mae_s"] = old_metrics["mae_s"]
    detail["previous_version"] = active["version"]
    return (new_metrics["mae_s"] < old_metrics["mae_s"]), {
        **detail, "reason": "improvement" if new_metrics["mae_s"] < old_metrics["mae_s"]
        else "not_better_than_active_model",
    }


def run(spark: SparkSession, mode: str, activate: bool, min_rows: int,
        purge_s: int, max_rows: int) -> dict:
    source = mock_data(spark) if mode == "mock" else real_data(spark)
    source = source.filter(F.col(TARGET).isNotNull() & F.col(TARGET).between(-7200, 7200))
    if "has_target" in source.columns:
        source = source.filter(F.col("has_target") == True)  # noqa: E712
    source = source.filter(F.col("event_time_utc" if "event_time_utc" in source.columns
                                 else "event_time").isNotNull())
    source, border, strategy = choose_window(source, mode)
    available = source.count()
    train, valid = split_time(source, border, purge_s)
    train = stable_cap(train, int(max_rows * 0.8))
    valid = stable_cap(valid, max_rows - int(max_rows * 0.8))
    train = prepare_features(train).cache()
    valid = prepare_features(valid).cache()
    try:
        n_train, n_valid = train.count(), valid.count()
        if n_train < max(30, min_rows // 2) or n_valid < 10:
            raise RuntimeError(f"Not enough independent labelled observations: train={n_train}, validation={n_valid}")
        train_bounds = train.agg(F.min("_sort_time"), F.max("_sort_time")).first()
        valid_bounds = valid.agg(F.min("_sort_time"), F.max("_sort_time")).first()
        if train_bounds[1] + purge_s >= valid_bounds[0]:
            raise RuntimeError("Chronological holdout/purge boundary is invalid")
        pipeline = Pipeline(stages=[
            VectorAssembler(inputCols=list(VECTOR_COLUMNS), outputCol="features", handleInvalid="error"),
            GBTRegressor(labelCol=TARGET, predictionCol="prediction", featuresCol="features",
                         maxIter=15, maxDepth=4, maxBins=32, stepSize=0.1, seed=42),
        ])
        trained = pipeline.fit(train)
        metrics = metric_row(trained.transform(valid))
        version = f"{mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
        location = version_dir(version)
        trained.write().save(f"{location}/pipeline")
        reloaded = PipelineModel.load(f"{location}/pipeline")
        reloaded.transform(valid.limit(1)).select("prediction").first()
        do_activate, validation = gate(spark, reloaded, valid, metrics, mode, int(valid_bounds[0]))
        metadata = {
            "version": version, "mode": mode, "feature_version": FEATURE_VERSION,
            "feature_columns": list(FEATURE_COLUMNS), "target": TARGET,
            "target_horizon_s": HORIZON_S, "created_utc": datetime.now(timezone.utc).isoformat(),
            "source": "synthetic_only" if mode == "mock" else "hdfs_ml_dataset",
            "data_window": strategy, "records_available": available,
            "train_rows": n_train, "validation_rows": n_valid,
            "train_min_epoch": int(train_bounds[0]), "train_max_epoch": int(train_bounds[1]),
            "valid_min_epoch": int(valid_bounds[0]), "valid_max_epoch": int(valid_bounds[1]),
            "max_rows": max_rows, "seed": 42, "purge_seconds": purge_s,
            "model_params": {"maxIter": 15, "maxDepth": 4, "maxBins": 32, "stepSize": 0.1},
            "validation": {**metrics, **validation}, "passed_quality_gate": bool(do_activate),
            "activated": bool(activate and do_activate),
            "warning": "MOCK ONLY — synthetic targets" if mode == "mock" else None,
            "spark_version": spark.version,
        }
        write_text(spark, f"{location}/metadata.json", json.dumps(metadata, indent=2))
        if activate and do_activate:
            atomic_write_text(spark, f"{MODEL_ROOT}/active.json", json.dumps(metadata, indent=2))
            LOG.info("Activated %s after quality gate", version)
        else:
            LOG.warning("Saved %s inactive (gate=%s, reason=%s)",
                        version, do_activate, validation.get("reason"))
        return metadata
    finally:
        train.unpersist()
        valid.unpersist()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=["mock", "real"], default="real")
    p.add_argument("--activate", action="store_true")
    p.add_argument("--min-rows", type=int, default=100)
    p.add_argument("--purge-seconds", type=int, default=900)
    p.add_argument("--max-rows", type=int, default=int(os.getenv("MODEL_MAX_ROWS", "100000")))
    args = p.parse_args()
    if args.min_rows < 30 or args.purge_seconds < 0 or args.max_rows < args.min_rows:
        p.error("min-rows >=30, purge-seconds >=0, max-rows >=min-rows required")
    with BatchLock(timeout_s=45 * 60):
        spark = build_spark("ztm-delay-model-training")
        try:
            result = run(spark, args.mode, args.activate, args.min_rows,
                         args.purge_seconds, args.max_rows)
        finally:
            spark.stop()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
