# Driver-local GPS rolling history cache

## Purpose

The existing online feature path reads the previous 20 minutes of all GPS rows
from hour/shard Cassandra partitions, then filters to active vehicle trips and
recomputes motion and stop visits for each micro-batch. This option avoids
repeating the Cassandra *read* in normal consecutive GPS micro-batches. It does
**not** yet incrementally maintain the calculated motion or stop-visit features:
those computations still run for the bounded recent pings.

Cassandra remains the durable source of truth; the cache is strictly an
acceleration in the single streaming driver's Python process. It is initialized
from Cassandra once per driver start and updated only **after** `gps_by_hour`
has been written successfully. Kafka checkpoints, deduplication, event-time
windows, training/serving features, and the Cassandra schema are unchanged.

The cache was checked on live data on 2026-12-14 and is **ON by default**.

## Live results (2026-12-14)

Same workload (about 4500-5400 GPS records per minute from Kafka), `maxOffsetsPerTrigger=4000`,
trigger 60 s, driver memory 1200m:

| | cache off | cache on |
|---|---:|---:|
| `features ready` stage | 50-51 s | 10-13.5 s |
| whole micro-batch | 58-61 s | 17-23 s |
| extra Python memory | - | 92-105 MiB (21-32 thousand history rows) |

With `maxOffsetsPerTrigger=3000` and a 30 s trigger one micro-batch has about 2100-2500 GPS rows
after deduplication, so `ONLINE_HISTORY_CACHE_MAX_BATCH_ROWS` must be at least 5000. With the old
value 2000 the cache was silently skipped for most batches.

## Settings

Defaults in `docker-compose.yml` (can be changed in `.env`):

```env
ONLINE_HISTORY_CACHE=true
ONLINE_HISTORY_CACHE_MAX_ROWS=100000
ONLINE_HISTORY_CACHE_MAX_BATCH_ROWS=5000
```

The corresponding environment variables are forwarded by `docker-compose.yml`
into the `spark-streaming` service. Source files in `./spark` are bind-mounted,
so a Spark image rebuild is not required for this patch.

After changing the settings recreate only the streaming service:

```bash
docker compose --profile serving --profile streaming up -d --no-deps --force-recreate spark-streaming
```

Never delete HDFS checkpoints and never run two GPS streaming drivers against
the same checkpoint. Check:

```bash
docker logs --since=10m big-data-ztm-spark-streaming-1 2>&1 \
 | grep -E 'GPS history cache|GPS microbatch|Exception|OutOfMemoryError' | tail -60

docker stats --no-stream big-data-ztm-spark-streaming-1
```

Expected: an initial `GPS history cache warmed from Cassandra (...)` followed
by `GPS microbatch ... cached history=...` and successive `committed` logs.

## Fallback and restart semantics

- A Kafka micro-batch with more than `ONLINE_HISTORY_CACHE_MAX_BATCH_ROWS`
  deduplicated GPS rows is processed by the **original Cassandra path**. The
  driver does not collect large backlogs into Python memory.
- If the historical time range is not covered, the cache fails closed and the
  original Cassandra path is used for the micro-batch. It is reinitialized on
  the next eligible batch.
- If Cassandra history exceeds `ONLINE_HISTORY_CACHE_MAX_ROWS`, the cache is
  not used for that micro-batch (never silently truncate history).
- If a cache preparation step fails, the existing Cassandra path is used.
- Cache rows are not added before Cassandra has committed. A retried batch
  will still prefer its current GPS rows over any matching historic record.
- On process restart, in-memory state is intentionally discarded and rebuilt
  from Cassandra, using previously committed rows. **Keep the Cassandra TTL
  long enough for the full history window and the recovery period**.
- Only a single writer to `gps_by_hour` is supported. Multiple concurrent
  writers might make the cache stale; in that case disable it.

## Limitations and rollback

This does not eliminate window/sort/stop-visit processing or replace it with
Spark Structured Streaming stateful APIs. It is a low-risk bounded optimization
for repeated Cassandra reads, with a small cost of extra Python memory (see the
live results above).

To roll back, set `ONLINE_HISTORY_CACHE=false` in `.env` and recreate only
`spark-streaming`. No Cassandra or HDFS migration/rollback is needed.
