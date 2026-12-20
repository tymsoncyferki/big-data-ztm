"""Daily retraining of the delay model from the HDFS ml_dataset.

What the script does, in order:
 1. read the labelled rows (has_target, |target| <= 2 h); real data only from
    --start-date on (the first collection days were incomplete, see eda_ml.ipynb)
 2. pick a time window and split it chronologically into train / validation:
    30 complete days -> 28 days train + 2 days validation, otherwise the last
    20 % of the time is validation; a 15 min gap ("purge") separates the two,
    because the target looks 10-15 min into the future
 3. keep a repeatable sample of at most --max-rows rows (80 % train, 20 % validation)
 4. build the model features with model_contract.prepare_features
    (the same function the streaming job uses, so training and inference match)
 5. train a small GBT (15 trees, depth 4) inside a Spark Pipeline
 6. evaluate on validation: MAE, RMSE, bias, both baselines (predict zero and
    no change), results per scenario and the most important features
 7. save the model and metadata.json as a new, never-changed version in HDFS
 8. quality gate: write active.json (= switch the live model) only if the new
    model beats the baseline(s) and the currently active model

Run on the cluster:  bash scripts/train-model.sh --mode real [--activate]
Daily via Airflow:   DAG ztm_model_retraining (paused until the team unpauses it)
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import uuid
from datetime import date, datetime, timedelta, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Column, DataFrame, SparkSession, functions as F

from ml_common import BatchLock, HDFS, build_spark, exists, atomic_write_text, write_text
from model_contract import (
    FEATURE_COLUMNS, FEATURE_VERSION, HORIZON_S, TARGET, VECTOR_COLUMNS, prepare_features,
)
from model_store import MODEL_ROOT, version_dir, active_metadata

LOG = logging.getLogger("ztm-train")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# --------------------------------------------------------------------------- #
# Settings
# --------------------------------------------------------------------------- #
MAX_ABS_TARGET_S = 7200          # same +-2 h limit as the ml_dataset build
TRAIN_SHARE = 0.8                # share of --max-rows used for training
GBT_PARAMS = {"maxIter": 15, "maxDepth": 4, "maxBins": 32, "stepSize": 0.1}
SEED = 42
# first complete day of data collection (15-17 Nov 2026 were start-up days)
DEFAULT_START_DATE = "2026-11-18"
# helper columns for the baselines, only used inside this script
NO_CHANGE = "_pred_nochange"                # baseline: the delay stays as it is now
ZERO = "_pred_zero"                         # baseline: the vehicle will be on time


# --------------------------------------------------------------------------- #
# 1. Input data
# --------------------------------------------------------------------------- #
def time_column(frame: DataFrame) -> str:
    """Real data has event_time_utc, the synthetic smoke test has event_time."""
    return "event_time_utc" if "event_time_utc" in frame.columns else "event_time"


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


def read_labelled(spark: SparkSession, mode: str, start_date: str | None) -> DataFrame:
    """All rows that can be used for training: a target exists and is within +-2 h."""
    if mode == "mock":
        source = mock_data(spark)
    else:
        path = f"{HDFS}/data/enriched/ml_dataset"
        if not exists(spark, path):
            raise RuntimeError(f"Missing {path}; run the ML dataset build first")
        source = spark.read.parquet(path)
        if start_date:
            # 'date' is the Hive partition column (date=YYYY-MM-DD), so Spark skips
            # the folders before start_date without reading them
            day = (F.col("date").cast("string") if "date" in source.columns
                   else F.to_date(F.col(time_column(source))).cast("string"))
            source = source.filter(day >= F.lit(start_date))
    source = source.filter(
        F.col(TARGET).isNotNull()
        & F.col(TARGET).between(-MAX_ABS_TARGET_S, MAX_ABS_TARGET_S)
        & F.col(time_column(source)).isNotNull())
    if "has_target" in source.columns:
        source = source.filter(F.col("has_target") == True)  # noqa: E712
    return source


# --------------------------------------------------------------------------- #
# 2. Chronological train / validation split
# --------------------------------------------------------------------------- #
def choose_window(frame: DataFrame, mode: str) -> tuple[DataFrame, int, str]:
    """Keep at most the last 30 days and find the time where validation starts.

    Returns (frame with a _sort_time column in epoch seconds, border epoch, name).
    """
    frame = frame.withColumn("_sort_time", F.col(time_column(frame)).cast("long"))
    bounds = frame.agg(F.min("_sort_time").alias("start"), F.max("_sort_time").alias("end")).first()
    if not bounds or bounds["start"] is None:
        raise RuntimeError("No labelled observations with valid event time")
    max_epoch = int(bounds["end"])
    frame = frame.filter(F.col("_sort_time") >= max_epoch - 30 * 86400)
    if mode == "real":
        # the newest day may still be incomplete, so the 30-day window ends one day earlier
        end_date = datetime.fromtimestamp(max_epoch, timezone.utc).date() - timedelta(days=1)
        start_date = end_date - timedelta(days=29)
        day = F.to_date(F.from_unixtime("_sort_time"))
        days = (frame.filter(day.between(start_date.isoformat(), end_date.isoformat()))
                .select(day.alias("d")).distinct().count())
        # use 28 + 2 days only when *each* of the 30 days has data
        if days == 30:
            frame = frame.filter(day.between(start_date.isoformat(), end_date.isoformat()))
            border = int(datetime.combine(end_date - timedelta(days=1),
                         datetime.min.time(), tzinfo=timezone.utc).timestamp())
            return frame, border, "28d_train_2d_validation"
    # fewer days (or the smoke test): the last 20 % of the time is validation
    quantile = frame.approxQuantile("_sort_time", [0.80], 0.001)
    if not quantile:
        raise RuntimeError("Insufficient timestamps for chronological split")
    return frame, int(quantile[0]), "adaptive_80_20"


def split_time(frame: DataFrame, border: int, purge_s: int) -> tuple[DataFrame, DataFrame]:
    """Train ends purge_s before the border, validation starts after it.

    Without the gap, a training row from 10:55 has its target at ~11:05, which is
    already inside validation: the model would be graded on what it has seen.
    """
    return (frame.filter(F.col("_sort_time") <= border - purge_s),
            frame.filter(F.col("_sort_time") > border))


# --------------------------------------------------------------------------- #
# 3. Repeatable sample
# --------------------------------------------------------------------------- #
def stable_cap(frame: DataFrame, max_rows: int) -> tuple[DataFrame, int]:
    """At most max_rows rows; the same input always gives the same rows.

    Returns (sample, number of rows before sampling). Each row gets a hash of
    its key. A cheap filter on the hash keeps ~10 % more rows than needed
    (no sort of millions of rows), then an exact cut is made on that small rest.
    """
    total = frame.count()
    if total <= max_rows:
        return frame, total
    keys = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in
            ("_sort_time", "trip_id", "side_number", "lat", "lon") if c in frame.columns]
    tie_break = F.xxhash64(*[F.col(c).cast("string") for c in sorted(frame.columns)])
    buckets = 1_000_000
    keep_below = int(min(1.0, 1.1 * max_rows / total) * buckets) + 1
    sample = (frame.withColumn("_cap_hash", F.xxhash64(*keys))
              .withColumn("_cap_tie", tie_break)
              .filter(F.pmod(F.col("_cap_hash"), F.lit(buckets)) < keep_below)
              .orderBy("_cap_hash", "_cap_tie")
              .limit(max_rows)
              .drop("_cap_hash", "_cap_tie"))
    return sample, total


# --------------------------------------------------------------------------- #
# 5. Model
# --------------------------------------------------------------------------- #
def build_pipeline(params: dict | None = None, features: list[str] | None = None) -> Pipeline:
    """VectorAssembler packs the features into one vector, the GBT learns the
    future delay from it. The output column 'prediction' (seconds) is what the
    streaming job reads. Defaults (GBT_PARAMS, all 35 features) are what the
    nightly run uses; the notebook passes other values for the grid / ablation."""
    assembler = VectorAssembler(inputCols=list(features or VECTOR_COLUMNS), outputCol="features",
                                handleInvalid="error")
    gbt = GBTRegressor(labelCol=TARGET, featuresCol="features", predictionCol="prediction",
                       seed=SEED, **(params or GBT_PARAMS))
    return Pipeline(stages=[assembler, gbt])


# --------------------------------------------------------------------------- #
# 6. Evaluation
# --------------------------------------------------------------------------- #
def add_baselines(scored: DataFrame) -> DataFrame:
    """The two simple guesses every model has to beat (see eda_ml.ipynb)."""
    return (scored.withColumn(ZERO, F.lit(0.0))
                  .withColumn(NO_CHANGE, F.col("_model_last_delay_s")))


def error_metrics(frame: DataFrame, prediction: str = "prediction") -> dict:
    """MAE, RMSE and bias (mean error; > 0 = predicts too late) in seconds."""
    error = F.col(prediction) - F.col(TARGET)
    row = frame.agg(F.count(F.lit(1)).alias("rows"),
                    F.avg(F.abs(error)).alias("mae_s"),
                    F.sqrt(F.avg(error * error)).alias("rmse_s"),
                    F.avg(error).alias("bias_s")).first()
    metrics = {"rows": int(row["rows"])}
    metrics.update({k: float(row[k]) for k in ("mae_s", "rmse_s", "bias_s")})
    if not all(math.isfinite(metrics[k]) for k in ("mae_s", "rmse_s", "bias_s")):
        raise RuntimeError(f"Nonfinite metrics: {metrics}")
    return metrics


def scenario_labels() -> dict[str, Column]:
    """The same scenarios as in eda_ml.ipynb, built from the prepared feature columns."""
    delay = F.col("_model_last_delay_s")
    return {
        "vehicle": (F.when(F.col("_model_route_type") == 0, "tram")
                    .when(F.col("_model_route_type") == 3, "bus").otherwise("other")),
        "day_type": F.when(F.col("_model_is_weekend") == 1, "weekend").otherwise("weekday"),
        "time": F.when(F.col("_model_is_rush_hour") == 1, "rush_hour").otherwise("off_peak"),
        "current_delay": (F.when(F.col("_model_last_delay_known") == 0, "0_no_history")
                          .when(delay < -60, "1_early")
                          .when(delay <= 180, "2_on_time")
                          .when(delay <= 600, "3_late_3_10_min")
                          .otherwise("4_late_over_10_min")),
    }


def scenario_metrics(scored: DataFrame) -> dict:
    """MAE of the model and of both baselines for every scenario (seconds)."""
    result: dict = {}
    for name, label in scenario_labels().items():
        rows = (scored.groupBy(label.alias("value"))
                .agg(F.count(F.lit(1)).alias("rows"),
                     F.avg(F.abs(F.col("prediction") - F.col(TARGET))).alias("model_mae_s"),
                     F.avg(F.abs(F.col(NO_CHANGE) - F.col(TARGET))).alias("nochange_mae_s"),
                     F.avg(F.abs(F.col(ZERO) - F.col(TARGET))).alias("zero_mae_s"),
                     F.avg(F.col("prediction") - F.col(TARGET)).alias("model_bias_s"))
                .collect())
        result[name] = {
            r["value"]: {"rows": int(r["rows"]),
                         **{k: round(float(r[k]), 1) for k in
                            ("model_mae_s", "nochange_mae_s", "zero_mae_s", "model_bias_s")}}
            for r in sorted(rows, key=lambda r: r["value"])
        }
    return result


def feature_importances(model: PipelineModel, top: int = 15) -> list[list]:
    """The most used features of the GBT (shares that sum to 1)."""
    gbt = next(stage for stage in model.stages if hasattr(stage, "featureImportances"))
    values = gbt.featureImportances.toArray()
    pairs = sorted(zip(FEATURE_COLUMNS, values), key=lambda p: -p[1])
    return [[name, round(float(v), 4)] for name, v in pairs[:top]]


# --------------------------------------------------------------------------- #
# 8. Quality gate
# --------------------------------------------------------------------------- #
def gate(spark: SparkSession, valid: DataFrame, new_metrics: dict, baselines: dict,
         mode: str, valid_start: int, require_nochange: bool) -> tuple[bool, dict]:
    """Decide whether the new model may replace the live one (same validation rows)."""
    zero_mae = baselines["zero"]["mae_s"]
    nochange_mae = baselines["no_change"]["mae_s"]
    detail: dict = {
        "zero_baseline_mae_s": zero_mae,
        "nochange_baseline_mae_s": nochange_mae,
        "beats_zero": new_metrics["mae_s"] < zero_mae,
        "beats_nochange": new_metrics["mae_s"] < nochange_mae,
        "require_beat_nochange": require_nochange,
    }
    if not detail["beats_zero"]:
        return False, {**detail, "reason": "not_better_than_zero_baseline"}
    if require_nochange and not detail["beats_nochange"]:
        return False, {**detail, "reason": "not_better_than_nochange_baseline"}
    active = active_metadata(spark)
    if active is None or active.get("mode") != mode:
        return True, {**detail, "reason": "first_model_for_mode"}
    if active.get("feature_version") != FEATURE_VERSION:
        return True, {**detail, "reason": "new_feature_contract"}
    # If the active model was trained on these validation rows, comparing on them
    # is not fair; keep the old model until enough genuinely new labels arrive.
    prior_train_max = active.get("train_max_epoch")
    if prior_train_max is None or int(prior_train_max) >= valid_start:
        return False, {**detail, "reason": "validation_overlaps_active_training"}
    previous = PipelineModel.load(f"{version_dir(active['version'])}/pipeline")
    old_mae = error_metrics(previous.transform(valid))["mae_s"]
    better = new_metrics["mae_s"] < old_mae
    return better, {**detail, "previous_model_mae_s": old_mae,
                    "previous_version": active["version"],
                    "reason": "improvement" if better else "not_better_than_active_model"}


# --------------------------------------------------------------------------- #
# Whole run
# --------------------------------------------------------------------------- #
def run(spark: SparkSession, mode: str, activate: bool, min_rows: int, purge_s: int,
        max_rows: int, start_date: str | None, require_nochange: bool) -> dict:
    # 1-2: data and chronological split
    source = read_labelled(spark, mode, start_date if mode == "real" else None)
    source, border, strategy = choose_window(source, mode)
    train, valid = split_time(source, border, purge_s)
    # 3: repeatable sample
    train, train_available = stable_cap(train, int(max_rows * TRAIN_SHARE))
    valid, valid_available = stable_cap(valid, max_rows - int(max_rows * TRAIN_SHARE))
    # 4: features (identical to streaming)
    train = prepare_features(train).cache()
    valid = prepare_features(valid).cache()
    scored = None
    try:
        n_train, n_valid = train.count(), valid.count()
        if n_train < max(30, min_rows // 2) or n_valid < 10:
            raise RuntimeError(f"Not enough independent labelled observations: "
                               f"train={n_train}, validation={n_valid}")
        train_bounds = train.agg(F.min("_sort_time"), F.max("_sort_time")).first()
        valid_bounds = valid.agg(F.min("_sort_time"), F.max("_sort_time")).first()
        if train_bounds[1] + purge_s >= valid_bounds[0]:
            raise RuntimeError("Chronological holdout/purge boundary is invalid")
        LOG.info("Training on %d rows (of %d), validating on %d rows (of %d), window %s",
                 n_train, train_available, n_valid, valid_available, strategy)

        # 5: train, save as a new version and load it back (checks the saved files work)
        trained = build_pipeline().fit(train)
        version = (f"{mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-"
                   f"{uuid.uuid4().hex[:8]}")
        location = version_dir(version)
        trained.write().save(f"{location}/pipeline")
        reloaded = PipelineModel.load(f"{location}/pipeline")

        # 6: evaluation on the validation rows
        scored = add_baselines(reloaded.transform(valid)).cache()
        metrics = error_metrics(scored, "prediction")
        baselines = {"zero": error_metrics(scored, ZERO),
                     "no_change": error_metrics(scored, NO_CHANGE)}
        scenarios = scenario_metrics(scored)
        importances = feature_importances(trained)
        LOG.info("Validation MAE: model %.1f s, no change %.1f s, zero %.1f s",
                 metrics["mae_s"], baselines["no_change"]["mae_s"], baselines["zero"]["mae_s"])

        # 8: quality gate
        do_activate, validation = gate(spark, valid, metrics, baselines, mode,
                                       int(valid_bounds[0]), require_nochange)

        # 7: metadata next to the model (and in active.json if activated)
        metadata = {
            "version": version, "mode": mode, "feature_version": FEATURE_VERSION,
            "feature_columns": list(FEATURE_COLUMNS), "target": TARGET,
            "target_horizon_s": HORIZON_S, "created_utc": datetime.now(timezone.utc).isoformat(),
            "source": "synthetic_only" if mode == "mock" else "hdfs_ml_dataset",
            "start_date": start_date if mode == "real" else None,
            "data_window": strategy,
            "train_rows": n_train, "validation_rows": n_valid,
            "train_rows_available": train_available, "validation_rows_available": valid_available,
            "train_min_epoch": int(train_bounds[0]), "train_max_epoch": int(train_bounds[1]),
            "valid_min_epoch": int(valid_bounds[0]), "valid_max_epoch": int(valid_bounds[1]),
            "max_rows": max_rows, "seed": SEED, "purge_seconds": purge_s,
            "model_params": GBT_PARAMS,
            "validation": {**metrics, **validation},
            "baselines": baselines,
            "scenarios": scenarios,
            "feature_importances": importances,
            "passed_quality_gate": bool(do_activate),
            "activated": bool(activate and do_activate),
            "warning": "MOCK ONLY — synthetic targets" if mode == "mock" else None,
            "spark_version": spark.version,
        }
        write_text(spark, f"{location}/metadata.json", json.dumps(metadata, indent=2))
        if activate and do_activate:
            atomic_write_text(spark, f"{MODEL_ROOT}/active.json", json.dumps(metadata, indent=2))
            LOG.info("Activated %s after quality gate", version)
        else:
            LOG.warning("Saved %s inactive (gate=%s, activate flag=%s, reason=%s)",
                        version, do_activate, activate, validation.get("reason"))
        return metadata
    finally:
        train.unpersist()
        valid.unpersist()
        if scored is not None:
            scored.unpersist()


def env_flag(name: str) -> bool:
    return os.getenv(name, "0").strip().lower() in ("1", "true", "yes")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["mock", "real"], default="real",
                   help="real = HDFS ml_dataset, mock = synthetic smoke test")
    p.add_argument("--activate", action="store_true",
                   help="switch the live model if the quality gate passes")
    p.add_argument("--min-rows", type=int, default=100)
    p.add_argument("--purge-seconds", type=int, default=900,
                   help="gap between train and validation (target looks 10-15 min ahead)")
    p.add_argument("--max-rows", type=int, default=int(os.getenv("MODEL_MAX_ROWS", "100000")),
                   help="rows used in total (80 %% train, 20 %% validation)")
    p.add_argument("--start-date", default=os.getenv("MODEL_START_DATE", DEFAULT_START_DATE),
                   help="ignore real data before this day (YYYY-MM-DD); empty = use all")
    p.add_argument("--require-beat-nochange", action="store_true",
                   default=env_flag("MODEL_REQUIRE_NOCHANGE"),
                   help="the gate also requires beating the 'no change' baseline")
    args = p.parse_args()
    if args.min_rows < 30 or args.purge_seconds < 0 or args.max_rows < args.min_rows:
        p.error("min-rows >=30, purge-seconds >=0, max-rows >=min-rows required")
    start_date = args.start_date.strip() or None
    if start_date:
        try:
            date.fromisoformat(start_date)
        except ValueError:
            p.error("--start-date must be YYYY-MM-DD")
    with BatchLock(timeout_s=45 * 60):
        spark = build_spark("ztm-delay-model-training")
        try:
            result = run(spark, args.mode, args.activate, args.min_rows, args.purge_seconds,
                         args.max_rows, start_date, args.require_beat_nochange)
        finally:
            spark.stop()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
    