# ZTM model training — version 2

- Data: `/data/enriched/ml_dataset/date=...` in HDFS, prepared after Raw/Cleaned/GTFS processing.
- Model: Spark ML `GBTRegressor` (`maxIter=15`, `maxDepth=4`), retrained from scratch on every run.
- Features: `spark/ml/model_contract.py` (`FEATURE_VERSION=2`), shared by training and inference.
  They include GPS, time, GTFS, speed/delay history, weather, and PM10, PM2.5, and NO2.
  Missing values have explicit indicator features. Future delay labels are not model inputs.
- Time reference: `event_time_utc`; data are not sorted by processing time.
- Data selection: up to the last 30 days; with a short history, an 80/20 chronological split
  and a 15-minute gap. Once 30 complete days are available: 28 days for training and 2 for validation.
  `max_rows=100000` is allocated after the time split (80k/20k); selection is deterministic.
- Activation: a new model must improve MAE over the zero-delay baseline and, where possible,
  over the active model on **the same, independent validation data**.
  Otherwise, the new version remains inactive, and Airflow does not treat the outcome
  as a training failure. If validation data overlap with the active model's training data,
  automatic replacement is blocked.
- Registry: `/data/models/delay_prediction/versions/<version>/pipeline` and `metadata.json`.
  The `active.json` pointer is published atomically in HDFS. Streaming retains the
  last successfully loaded model if the pointer or new model version cannot be loaded.
- Schedule: `ztm_model_retraining` at 03:00 UTC (04:00 in Warsaw during winter time),
  initially `paused`; this does not affect the 12-hour ML dataset refresh limit.

Manual commands (after the infrastructure and datasets are ready):

```bash
bash scripts/start-online.sh
bash scripts/train-model.sh --mode real --activate
bash scripts/test-model.sh
```

Synthetic test: `--mode mock` is clearly marked and must not be used to evaluate
real-world delays. Before production use, run tests with real Cassandra, HDFS,
Spark, and Kafka; static code checks alone are insufficient.
