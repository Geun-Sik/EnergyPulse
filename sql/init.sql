CREATE DATABASE IF NOT EXISTS energy;
CREATE TABLE IF NOT EXISTS energy.readings(
 ts DateTime('Asia/Seoul'), supply_mw Float64, demand_mw Float64, kpx_max_forecast_mw Float64,
 supply_reserve_mw Float64, supply_reserve_pct Float64, operating_reserve_mw Float64, operating_reserve_pct Float64,
 source LowCardinality(String), version UInt64
) ENGINE=ReplacingMergeTree(version) PARTITION BY toYYYYMM(ts) ORDER BY ts;
CREATE TABLE IF NOT EXISTS energy.forecasts(
 target_ts DateTime('Asia/Seoul'), origin_ts DateTime('Asia/Seoul'), actual_mw Nullable(Float64),
 predicted_mw Float64, persistence_mw Float64, seasonal_mw Nullable(Float64),
 split LowCardinality(String), anomaly UInt8, version UInt64
) ENGINE=ReplacingMergeTree(version) PARTITION BY toYYYYMM(target_ts) ORDER BY (version,target_ts,split);
CREATE TABLE IF NOT EXISTS energy.model_runs(
 version UInt64, created_at DateTime('Asia/Seoul'), summary String
) ENGINE=ReplacingMergeTree(version) ORDER BY version;
CREATE TABLE IF NOT EXISTS energy.stream_hour(
 run_id String, hour DateTime('Asia/Seoul'), samples UInt32, avg_mw Float64, min_mw Float64,
 max_mw Float64, min_operating_reserve_mw Float64, alerts UInt32, version UInt64
) ENGINE=ReplacingMergeTree(version) ORDER BY (run_id,hour);
CREATE TABLE IF NOT EXISTS energy.stream_runs(
 run_id String, created_at DateTime('Asia/Seoul'), summary String
) ENGINE=ReplacingMergeTree ORDER BY run_id;
CREATE TABLE IF NOT EXISTS energy.ingestions(
 version UInt64, observed_at DateTime('Asia/Seoul'), summary String
) ENGINE=ReplacingMergeTree(version) ORDER BY version;
CREATE TABLE IF NOT EXISTS energy.weather(
 station UInt16, ts DateTime('Asia/Seoul'), temp_c Nullable(Float64), humid_pct Nullable(Float64), version UInt64
) ENGINE=ReplacingMergeTree(version) ORDER BY (station,ts);
CREATE TABLE IF NOT EXISTS energy.stream_late(
 run_id String,event_ms Int64,event_ts DateTime('Asia/Seoul'),version UInt64
) ENGINE=ReplacingMergeTree(version) ORDER BY (run_id,event_ms);