# Streaming, Cassandra, dashboard

1. NiFi sends GPS, weather, and air-quality data to separate Kafka topics and HDFS Raw.
2. Spark Structured Streaming runs three queries with independent HDFS checkpoints.
3. The weather and air-quality streams write measurements to the Cassandra tables
   `weather_by_hour` and `air_by_hour` (48-hour TTL).
4. Each GPS micro-batch reads the last 20 minutes of positions from `gps_by_hour`,
   versioned GTFS `schedule_stops`, and current environmental measurements
   from Cassandra. It builds features using the same Spark functions as the batch
   pipeline and invokes the v2 model through the shared `model_contract.py`.
   Missing measurements are represented by indicator features.
5. Results are upserted into `gps_by_hour`, and Streamlit displays positions,
   ML predictions, environmental measurements, and route statistics.

For each `service_date`, the timetable is published to an immutable directory under
`/data/enriched/schedule_stops_versions/...`. Its active version is referenced by
`/data/enriched/schedule_stops_active/YYYY-MM-DD.json`. The pointer is updated
atomically; older versions are retained (without automatic deletion).

On **the first start without a checkpoint**, Spark reads from `earliest`, meaning the
oldest offset **still available** in Kafka. On restart, an existing checkpoint takes
precedence. With `failOnDataLoss=true`, Spark stops the query if Kafka has deleted
unprocessed messages, requiring manual investigation of the missing data.
Kafka retains messages for 7 days by default (`KAFKA_RETENTION_HOURS=168`).
Do not delete checkpoints during normal restarts or reset offsets without checking
the consequences.

Limitations: processing in separate queries does not guarantee that an exact weather
or air-quality measurement has already reached Cassandra when a GPS record is processed.
When a measurement is unavailable, the model receives a missing-value indicator
(`trained_partial`). The online GPS history window is limited, so the last confirmed
delay may be unknown. Environmental observations are intentionally joined by minute.
The dashboard is intentionally delayed by approximately 15 minutes relative to
source events.

```bash
bash scripts/start-online.sh
bash scripts/train-model.sh --mode real --activate
bash scripts/load-history.sh
bash scripts/stop-online.sh
```
