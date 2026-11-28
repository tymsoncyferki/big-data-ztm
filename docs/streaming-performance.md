# Spark Streaming GPS performance patch

## Scope

This patch improves the existing Cassandra-backed rolling GPS feature pipeline. It does **not** replace it with a stateful per-vehicle processor. It does not alter the model feature contract, Kafka starting offsets, Cassandra schema, HDFS checkpoint directories or historical training jobs.

Changes:

- Cache the raw Kafka micro-batch, deduplicated GPS records, GTFS-enriched GPS and complete online feature frame using `DISK_ONLY`, releasing each cache in `finally`. This reduces repeated evaluation of the same Kafka/GTFS/history query plan and avoids retaining multiple copies in JVM memory.
- Limit the GPS history used for online features to vehicle/trip/service-date keys present in the current micro-batch. Cassandra partition/time filtering remains in place.
- Compute nearest-weather/air station lookup cells once from the original GPS frame. Avoid computing each pollutant's nearest stations from the DataFrame already enriched by earlier pollutant joins (a recursively growing Spark plan).
- Apply the **same confirmed past visit rule** as offline feature engineering but do not construct unused future target/label columns in online inference.
- Log completion and elapsed time for the GPS stages: input/deduplication, GTFS, feature enrichment, and final Cassandra commit.

## Validation

Run fast static checks in a local Python environment:

```bash
python -m pytest -q tests/test_integration_contracts_static.py tests/test_airflow_migration.py
```

Run Spark regression checks in an environment with `pyspark==3.5.7`:

```bash
python -m pytest -q tests/test_online_streaming_optimization.py
```

To inspect the stream after updating the mounted source and recreating only its container:

```bash
docker compose --profile serving --profile streaming up -d --no-deps --force-recreate spark-streaming
docker logs --since=10m big-data-ztm-spark-streaming-1 2>&1 \
  | grep -E 'GPS microbatch|Exception|TimeoutException|OutOfMemoryError' | tail -60
docker stats --no-stream big-data-ztm-spark-streaming-1
```

Interpret last completed milestone: `input=... dedup=...` means the Kafka read/dedup finished; `GTFS ready` means schedule enrichment finished; `features ready` means rolling GPS/history/weather/air features finished; `committed` means the Cassandra write succeeded. An absent milestone indicates which stage requires the next profiler investigation, not necessarily a fault in that stage.

### Operational constraints

- Preserve all HDFS streaming checkpoints and Cassandra rows. Never clear them to address memory pressure.
- Do not run multiple copies of the GPS streaming job at once against the same checkpoint.
- Changing the Spark image is not necessary for these mounted `.py` sources; the earlier NumPy/SciPy image fix must remain installed.
- `maxOffsetsPerTrigger=500` is a **per-micro-batch cap, not a throughput guarantee**. Compare Kafka offset growth and successful GPS commit rate; if GPS ingestion exceeds processing, backlog grows and the dashboard may remain stale even if the pipeline is stable. Increase the cap only after measured end-to-end performance and RAM allow it.
- Without a live Docker/Spark/Cassandra environment, the patch cannot be treated as a verified resolution of the memory bottleneck. Future work may require a truly incremental, checkpointed per-vehicle state store, preserving exact offline/online feature semantics and late-event handling.
