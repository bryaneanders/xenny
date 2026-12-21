CREATE DATABASE IF NOT EXISTS green;

-- Every clean trip. A record redelivered by Kafka has the same key, so the copies collapse into one
-- when ClickHouse merges parts in the background; FINAL collapses any not yet merged at query time.
CREATE TABLE IF NOT EXISTS green.trips (
  source_file String,
  row_number Int64,
  ingested_at DateTime64(3, 'UTC'),
  vendor_id Nullable(Int32),
  pickup_time DateTime64(3, 'America/New_York'),
  dropoff_time DateTime64(3, 'America/New_York'),
  passenger_count Nullable(Int64),
  trip_distance Nullable(Float64),
  ratecode_id Nullable(Int64),
  store_and_fwd_flag Nullable(String),
  pickup_location_id Int32,
  pickup_borough String,
  pickup_zone String,
  dropoff_location_id Int32,
  dropoff_borough String,
  dropoff_zone String,
  payment_type Nullable(Int64),
  trip_type Nullable(Int64),
  fare_amount Nullable(Float64),
  extra Nullable(Float64),
  mta_tax Nullable(Float64),
  tip_amount Nullable(Float64),
  tolls_amount Nullable(Float64),
  ehail_fee Nullable(Float64),
  improvement_surcharge Nullable(Float64),
  total_amount Nullable(Float64),
  congestion_surcharge Nullable(Float64),
  cbd_congestion_fee Nullable(Float64),
  request_source Nullable(String)
) ENGINE = ReplacingMergeTree ORDER BY (source_file, row_number);

-- Reads clean.green as consumer group clickhouse-green, decoding Avro via the registry.
-- Stores nothing itself: the view below moves each batch it reads into green.trips.
CREATE TABLE IF NOT EXISTS green.trips_queue AS green.trips
ENGINE = Kafka SETTINGS
  kafka_broker_list = 'xenny-kafka-bootstrap.kafka:9092',
  kafka_topic_list = 'clean.green',
  kafka_group_name = 'clickhouse-green',
  kafka_format = 'AvroConfluent',
  format_avro_schema_registry_url = 'http://apicurio-registry.kafka:8080/apis/ccompat/v7';

CREATE MATERIALIZED VIEW IF NOT EXISTS green.trips_mv TO green.trips AS SELECT * FROM green.trips_queue;

-- Trips the cleaner rejected (dlq.green), as they arrived, with the rule each one failed.
CREATE TABLE IF NOT EXISTS green.rejects (
  rule LowCardinality(String),
  source_file String,
  row_number Int64,
  ingested_at DateTime64(3, 'UTC'),
  vendor_id Nullable(Int32),
  pickup_time Nullable(DateTime64(6, 'America/New_York')),
  dropoff_time Nullable(DateTime64(6, 'America/New_York')),
  passenger_count Nullable(Int64),
  trip_distance Nullable(Float64),
  ratecode_id Nullable(Int64),
  store_and_fwd_flag Nullable(String),
  pickup_location_id Nullable(Int32),
  dropoff_location_id Nullable(Int32),
  payment_type Nullable(Int64),
  trip_type Nullable(Int64),
  fare_amount Nullable(Float64),
  extra Nullable(Float64),
  mta_tax Nullable(Float64),
  tip_amount Nullable(Float64),
  tolls_amount Nullable(Float64),
  ehail_fee Nullable(Float64),
  improvement_surcharge Nullable(Float64),
  total_amount Nullable(Float64),
  congestion_surcharge Nullable(Float64),
  cbd_congestion_fee Nullable(Float64),
  request_source Nullable(String)
) ENGINE = ReplacingMergeTree ORDER BY (source_file, row_number);

-- The rule is a Kafka header, not an Avro field, so the queue leaves it empty and the view fills it in.
CREATE TABLE IF NOT EXISTS green.rejects_queue AS green.rejects
ENGINE = Kafka SETTINGS
  kafka_broker_list = 'xenny-kafka-bootstrap.kafka:9092',
  kafka_topic_list = 'dlq.green',
  kafka_group_name = 'clickhouse-green-rejects',
  kafka_format = 'AvroConfluent',
  format_avro_schema_registry_url = 'http://apicurio-registry.kafka:8080/apis/ccompat/v7',
  input_format_avro_allow_missing_fields = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS green.rejects_mv TO green.rejects AS
SELECT * REPLACE (_headers.value[indexOf(_headers.name, 'rule')] AS rule) FROM green.rejects_queue;

-- Gold: trips and money per pickup zone per hour, in New York time. Recomputed from trips FINAL
-- every minute rather than added to on each insert, so a redelivered record is never counted twice.
CREATE MATERIALIZED VIEW IF NOT EXISTS green.zone_hourly
REFRESH EVERY 1 MINUTE
ENGINE = MergeTree ORDER BY (hour, pickup_zone)
AS SELECT toStartOfHour(pickup_time) AS hour, pickup_borough, pickup_zone,
          count() AS trips, sum(fare_amount) AS fares, sum(tip_amount) AS tips, sum(total_amount) AS revenue
   FROM green.trips FINAL
   GROUP BY hour, pickup_borough, pickup_zone;
