# EnergyPulse | 전국 전력수급 예측·스트리밍 플랫폼

Live dashboard: [gsleelab.com/energypulse/](https://gsleelab.com/energypulse/)

A public-data engineering portfolio combining actual KPX nationwide electricity supply/demand observations, KMA ASOS hourly weather, chronological short-horizon forecasting, a verified Kafka/Flink event-time replay and ClickHouse analytical serving. No simulated energy-demand observations or private keys are published.

## Pipeline
```text
KPX official 5-minute historical CSV -> validated raw byte hash -> ClickHouse readings
KPX GW current API (15-minute poll; 100/day quota) -----------^
KMA ASOS 5-station hourly observations -> ClickHouse weather
                  |
         lag features / chronological train + validation + test
                  |
      HistGradientBoostingRegressor (60-minute ahead) -> forecast versions
                  |
        read-only FastAPI -> interactive Chart.js dashboard

Separate bounded, reproducible stream verification:
   real 5-minute observations (7 days) -> Kafka -> Flink event-time hourly
   aggregation / duplicate suppression / late-event quarantine -> ClickHouse
   -> exact comparison with authoritative archive GROUP BY hour
```

## Verified real results (2026-12-23 KST)
- Original KPX national 5-minute CSV from 2026-01-01 00:00 through 2026-12-22 23:55: **102,212 actual observations**, 316 missing slots of 102,528 expected (no imputation); 0 contradictory/duplicate input rows. Repeated ingestion kept 102,212 unique timestamps.
- December 23 current-day official archive backfill plus working GW service; snapshot and actual GW timestamp displayed separately.
- KMA ASOS **42,720 station-hour records**, five public stations Seoul (108), Daejeon (133), Daegu (143), Gwangju (156), Busan (159); 42,716 temperature values valid.
- Independent retrospective validation: forecast horizon 60 minutes, train target times before 2026-11-01, November validation, December 1 through December 23 17:50 test (6,539 targets). Weather-enhanced model MAE **695.43 MW**, MAPE **1.005%**; same target persistence baseline MAE 2,093.25 MW. These are held-out historical errors, not a guarantee of future accuracy.
- Kafka/Flink actual job in bounded streaming execution: 2,013 unique genuine observations, 168 closed hours, 2 injected in-window duplicates suppressed, adjacent events swapped, 1 deliberately late duplicate isolated. Hour-level count, mean, min, max, min reserve and illustrative low-reserve event count matched the ClickHouse source exactly (0 mismatches). Kafka and Flink stop after verification to conserve home-server RAM. Current polling ingests directly to ClickHouse; this is **not** a continuously running Kafka/Flink cluster.
- Forecast outliers use the validation residual 99th percentile. Operating reserve < 5,000 MW is explicitly an illustrative portfolio rule, not an official emergency threshold.

## Data and feature decisions
KPX publishes nationwide capacity/demand in MW at 5-minute resolution; MW is power rather than MWh energy. Source timestamps are KST. Provider maximum forecast is stored separately from our 60-minute forecast. Exact duplicates are deduplicated; conflicting duplicates fail validation, gaps are retained, and date-time bounds are explicitly Asia/Seoul. Timestamp-keyed ReplacingMergeTree plus FINAL makes archive reingestion idempotent.
The forecast uses actually available demand lags, previous-day / previous-week same-target time, last-hour mean, calendar and 24-hour-lagged average temperature (ASOS hourly archive serves through D-1). The test target never enters training. Forecast model versions are kept independently, and a published model_runs record appears only after row counts reconcile. The fixed historical split is not a forecast-accuracy promise or live operational model. Forecasts are for demonstration, not grid management or investment advice.
The collector fetches previous-day complete CSV and ASOS after 06:00 KST, refreshes the fixed historical test evaluation, and calls the authorized live GW at most once per 15-minute slot (96 scheduled calls/day). Slot state persists on restart. Current polling cannot reconstruct every 5-minute interval; the daily archive reconciles those later. The chart labels 5/15/60/180/1440-minute aggregate bins and preserves missing slots.

## Sources and license
- [KPX 5-minute nationwide archive](https://openapi.kpx.or.kr/sukub.do) / [data.go.kr metadata](https://www.data.go.kr/data/15099819/fileData.do).
- [KPX current national supply and demand GW service](https://www.data.go.kr/data/15158704/openapi.do), API authorization required.
- [KMA ASOS hourly observed weather](https://www.data.go.kr/data/15057210/openapi.do), five major stations; attribution to KMA. Requires specific service authorization.
- Chart.js 4.4.8; vendored license in frontend/vendor.

## Reproduce locally
1. Copy .env.example to .env, choose two different random passwords; optional KPX_API_KEY and ASOS_API_KEY are an authorized data.go.kr credential (apply to both specific APIs first). Run scripts/setup-db.ps1 to start the internal ClickHouse and create read-only reader. No database host port is published.
2. Build the worker: docker compose --profile worker build worker.
3. Load actual historic CSV with docker compose --profile worker run --rm worker python -m app.source --start 2026-01-01 --end 2026-12-22 . Source bytes are saved under ignored data/raw/. Use --file to ingest an official downloaded file.
4. Collect weather: docker compose --profile worker run --rm worker python -m app.live weather --start 2026-01-01 --end 2026-12-22 . Run docker compose --profile worker run --rm worker to train and persist evaluated forecasts.
5. Test the authorized live API with docker compose --profile worker run --rm worker python -m app.live power. Run docker compose --profile collector up -d collector to enable the daily backfill and 15-minute polling. Do not repeatedly restart the collector to circumvent the upstream quota.
6. Run scripts/replay.ps1 to exercise actual Kafka/Flink against the December 16–22 archive and stop ephemeral stream services after verification.
7. Run docker compose up -d --build api. Local dashboard: http://127.0.0.1:8099/. Optional external read-only gateway profile: docker compose --profile public up -d public_proxy, behind a separately authorized HTTPS reverse proxy. The profile assumes the GS Lee Lab public-edge Docker network exists.

Only explicitly allowed GET/HEAD assets and aggregate endpoints are exposed by the public gateway; database ports, owner credentials, API credentials, raw files and arbitrary ClickHouse queries are never public. Reader login has SELECT only. The public code repository excludes downloaded origin files and model binaries; aggregate test results are under evidence/.