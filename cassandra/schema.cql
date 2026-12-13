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

-- Historical statistics written by spark/serving/load_history.py (no TTL).
-- They are computed from daily partial sums in HDFS, so only means and shares
-- (no median). Thresholds same as in the batch EDA: on time = delay between
-- -60 s and 180 s, late = over 180 s, very late = over 600 s.
-- Hours are Europe/Warsaw local time.

-- Daily trend for the whole city, one row per day, with the daily weather.
-- incomplete = day with gaps in the data collection (too few visits).
-- precip_share = share of weather measurements with precipitation above the station
-- threshold (0, or PRECIP_THRESHOLD in spark/ml/ml_common.py for 3 stations).
CREATE TABLE IF NOT EXISTS ztm.city_daily_delays (
    service_date text,
    visits bigint,
    incomplete boolean,
    mean_delay_s double,
    on_time_share double,
    late_share double,
    very_late_share double,
    temp_air_mean double,
    temp_road_min double,
    precip_share double,
    PRIMARY KEY (service_date)
);

-- Daily trend per route, one partition per day.
CREATE TABLE IF NOT EXISTS ztm.route_daily_delays (
    service_date text,
    route_short_name text,
    vehicle text,
    visits bigint,
    mean_delay_s double,
    on_time_share double,
    late_share double,
    very_late_share double,
    PRIMARY KEY ((service_date), route_short_name)
);

-- Ranking of routes for the last N days (whole table rewritten every night).
CREATE TABLE IF NOT EXISTS ztm.route_delays (
    route_short_name text,
    vehicle text,
    period_start text,
    period_end text,
    visits bigint,
    mean_delay_s double,
    on_time_share double,
    late_share double,
    very_late_share double,
    PRIMARY KEY (route_short_name)
);

-- Hour profile of one route for the last N days, one partition per route
-- so the dashboard reads only the route chosen by the user.
CREATE TABLE IF NOT EXISTS ztm.route_hour_delays (
    route_short_name text,
    is_weekend boolean,
    hour_local int,
    visits bigint,
    mean_delay_s double,
    on_time_share double,
    late_share double,
    very_late_share double,
    PRIMARY KEY ((route_short_name), is_weekend, hour_local)
);

-- Ranking and map of stops for the last N days (whole table rewritten every night).
CREATE TABLE IF NOT EXISTS ztm.stop_delays (
    stop_id text,
    stop_name text,
    lat double,
    lon double,
    period_start text,
    period_end text,
    visits bigint,
    mean_delay_s double,
    on_time_share double,
    late_share double,
    very_late_share double,
    PRIMARY KEY (stop_id)
);

-- route_daily_delays already exists on older installs (late_share there meant > 60 s,
-- the old median_delay_s column is not filled anymore).
ALTER TABLE ztm.route_daily_delays ADD IF NOT EXISTS vehicle text;
ALTER TABLE ztm.route_daily_delays ADD IF NOT EXISTS on_time_share double;
ALTER TABLE ztm.route_daily_delays ADD IF NOT EXISTS very_late_share double;

-- weather columns added after the weather EDA
ALTER TABLE ztm.city_daily_delays ADD IF NOT EXISTS temp_air_mean double;
ALTER TABLE ztm.city_daily_delays ADD IF NOT EXISTS temp_road_min double;
ALTER TABLE ztm.city_daily_delays ADD IF NOT EXISTS precip_share double;

-- In-place upgrade for projects which already have gps_by_hour. Safe to rerun.
-- An absent model yields NULL predicted_delay_s, never a fabricated forecast.
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS predicted_delay_s double;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS prediction_status text;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS model_version text;
ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS prediction_horizon_s int;

ALTER TABLE ztm.gps_by_hour ADD IF NOT EXISTS route_type int;
