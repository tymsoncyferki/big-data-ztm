-- Local single-node serving layer. Run repeatedly with cqlsh -f (idempotent DDL).
CREATE KEYSPACE IF NOT EXISTS ztm WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Bounded UTC hour + shard partitions. Idempotent Kafka replay: same logical GPS key.
CREATE TABLE IF NOT EXISTS ztm.gps_by_hour (
    hour_bucket text,
    shard int,
    event_time timestamp,
    trip_id text,
    side_number text,
    record_id text,
    service_date text,
    lat double,
    lon double,
    bearing double,
    route_short_name text,
    route_type int,
    stop_id text,
    stop_distance_m double,
    near_stop_deviation_s int,
    feed_version text,
    PRIMARY KEY ((hour_bucket, shard), event_time, trip_id, side_number)
) WITH CLUSTERING ORDER BY (event_time DESC, trip_id ASC, side_number ASC)
  AND default_time_to_live = 172800;

CREATE TABLE IF NOT EXISTS ztm.weather_by_hour (
    hour_bucket text,
    shard int,
    event_time timestamp,
    station_id text,
    station_name text,
    lat double,
    lon double,
    temp_air double,
    temp_road double,
    humidity double,
    wind_speed double,
    wind_dir double,
    precip_intensity double,
    PRIMARY KEY ((hour_bucket, shard), event_time, station_id)
) WITH CLUSTERING ORDER BY (event_time DESC, station_id ASC)
  AND default_time_to_live = 172800;

CREATE TABLE IF NOT EXISTS ztm.air_by_hour (
    hour_bucket text,
    shard int,
    event_time timestamp,
    station_id text,
    param_code text,
    station_name text,
    lat double,
    lon double,
    value double,
    unit text,
    PRIMARY KEY ((hour_bucket, shard), event_time, station_id, param_code)
) WITH CLUSTERING ORDER BY (event_time DESC, station_id ASC, param_code ASC)
  AND default_time_to_live = 172800;

-- The historical batch loader writes one row per route/date; no TTL.
CREATE TABLE IF NOT EXISTS ztm.route_daily_delays (
    service_date text,
    route_short_name text,
    visits bigint,
    mean_delay_s double,
    median_delay_s double,
    late_share double,
    PRIMARY KEY ((service_date), route_short_name)
);

-- In-place upgrade for projects which already have gps_by_hour. Safe to rerun.
-- An absent model yields NULL predicted_delay_s, never a fabricated forecast.
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS predicted_delay_s double;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS prediction_status text;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS model_version text;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS prediction_horizon_s int;

ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS route_type int;
