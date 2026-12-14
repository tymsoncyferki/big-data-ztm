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
- `maxOffsetsPerTrigger` is a **per-micro-batch cap, not a throughput guarantee**. Compare Kafka offset growth and successful GPS commit rate; if GPS ingestion exceeds processing, backlog grows and the dashboard may remain stale even if the pipeline is stable.

## Live measurement (2026-12-14)

Measured on the collection PC (WSL2, 9.7 GiB RAM + 8 GiB swap) at about 19:15-19:42, with
about 4500-5400 GPS records per minute from Kafka and the 15-minute `ztm_spark_batch` running at the
same time. The offline stack used about 4 GiB RAM. Commit `2fa8f8d` (timetable filtered to the
trips of the micro-batch) was included.

| Settings (`maxOffsets` / trigger / driver / mem limit / history cache) | GPS rows per batch | `GTFS ready` | `features ready` | whole batch | streaming RAM | keeps up with Kafka |
|---|---:|---:|---:|---:|---:|---|
| 500 / 30 s / 1200m / 2 GiB / off | 400-430 | 1.6-1.9 s | 19-25 s | 27-30 s | 1.91 GiB | no, max ~1000 rec/min |
| 4000 / 60 s / 1200m / 2 GiB / off | 2700-3100 | 2.3-2.5 s | 50-51 s | 58-61 s | 1.98 GiB | no |
| 4000 / 60 s / 1200m / 2 GiB / on | 2900-3200 | 1.8-2.9 s | 10-13.5 s | 17-23 s | 1.97 GiB | no, cap 4000/min is too low |
| 3000 / 30 s / 900m / 1.5 GiB / on | 1800-2400 | 1.9-2.2 s | 13-14 s | 20-25 s | 1.42 GiB | yes, up to 6000 rec/min |

The first batch after a start is slower (cold start, 34-41 s). Cassandra used about 1.2 GiB with
`CASSANDRA_HEAP=512M`.

Conclusions:

- After `2fa8f8d` the timetable step takes only about 2 s, so it is no longer the bottleneck.
- The old cap of 500 records per 30 s cannot keep up with the live traffic.
- With the history cache and 3000 records per 30 s the stream keeps up with Kafka. Only when a
  batch overlaps with `ztm_spark_batch` one micro-batch can take about 36 s.
- The old driver memory (2500m, 4g limit) was too high. 1200m (2g limit) works well and 900m
  (1536m limit) also works without OOM.

The new defaults are: `STREAM_MAX_OFFSETS_PER_TRIGGER=3000`, `STREAM_TRIGGER="30 seconds"`,
`STREAM_DRIVER_MEMORY=1200m`, `STREAM_MEM_LIMIT=2g`, `ONLINE_HISTORY_CACHE=true`,
`ONLINE_HISTORY_CACHE_MAX_BATCH_ROWS=5000`, `CASSANDRA_HEAP=512M`, `CASSANDRA_HEAP_NEW=128M`,
`CASSANDRA_MEM_LIMIT=1536m`.
