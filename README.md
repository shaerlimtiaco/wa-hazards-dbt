# WA Hazards: Earthquakes Near South Sound Cities (dbt + BigQuery, rebuilt on Databricks)

An ELT pipeline that loads the USGS earthquake feed into BigQuery, models it with dbt, and serves tested, defined metrics through a dbt semantic layer (MetricFlow). The same pipeline is rebuilt on Databricks with PySpark and Delta Lake, and the two platforms are reconciled against each other. It answers one question: **how many earthquakes happened within 10 miles of each city in the Seattle–Tacoma corridor, and when?**

**Why trust the numbers**
- Every load is reconciled against the feed's own count, and every load so far has matched.
- Raw history is append-only. Duplicates are removed in staging, and the result was checked: 64,632 raw rows → 10,960 unique earthquakes, with row count equal to unique IDs.
- 11 dbt tests pass, including a spatial test that no city–earthquake pair is more than 10 miles apart.
- Two platforms, one answer: BigQuery + dbt and Databricks + PySpark both find 37 city–earthquake pairs and 5 unique earthquakes, with every city's count identical.

**Skills shown:** ELT design, BigQuery, dbt (sources, freshness, seeds, staging and marts, generic and singular tests), dbt semantic layer and metrics, geospatial SQL (`ST_GEOGPOINT`, `ST_DWITHIN`, `ST_DISTANCE`), Databricks (PySpark, Delta Lake, Unity Catalog, Jobs), medallion architecture, idempotent loads, scheduling, data reconciliation.

---

## Pipeline

```mermaid
flowchart LR
    A[USGS GeoJSON feed<br/>all_month] -->|extract_load.py<br/>daily, WRITE_APPEND + reconciliation| B[(raw.usgs_earthquakes<br/>untouched JSON)]
    A -->|same run| Z[(Local raw archive<br/>compressed daily files)]
    B --> C[stg_usgs_earthquakes<br/>view: parse JSON, dedup]
    S[cities seed<br/>14 city points] --> D
    C --> D[mart_city_earthquakes<br/>one row per city]
    C --> E[fct_city_earthquakes<br/>one row per city–earthquake pair]
    S --> E
    E --> F[Semantic layer<br/>MetricFlow metrics]
    T[metricflow_time_spine<br/>one row per day] --> F
    Z -->|uploaded to a volume| DB[Databricks<br/>bronze → silver → gold]
```

| Layer | Model | Grain | Materialized |
|---|---|---|---|
| Raw | `raw.usgs_earthquakes` | one row per feature per load | table (append) |
| Staging | `stg_usgs_earthquakes` | one row per earthquake | view |
| Seed | `cities` | one row per city | table |
| Mart | `mart_city_earthquakes` | one row per city | table |
| Mart | `fct_city_earthquakes` | one row per city–earthquake pair | table |
| Mart | `metricflow_time_spine` | one row per day | table |

## How it works

**Extract and load (`extract_load.py`).** It downloads the USGS 30-day feed and loads each feature as raw JSON with a `loaded_at` timestamp. Loads **append**, so history is never overwritten. After each load, the script counts the rows stamped with that run's `loaded_at` and compares them with the feed's `metadata.count`. It prints `MATCH` or `MISMATCH`. Each run also saves the feed to a compressed file in a local archive before loading.

**Daily schedule (`run_load.bat`).** Windows Task Scheduler runs the loader every morning. The batch file calls the project's Python environment directly and appends each run's output, with a timestamp, to a log file, so a failed run leaves a trace. If a day is missed, the next run still catches up, because the feed covers 30 days and staging removes the overlap.

**Staging (`stg_usgs_earthquakes`).** It parses the JSON fields (magnitude, place, time, depth, coordinates, event type, review status) and builds a `GEOGRAPHY` point. It also removes duplicates: the feed overlaps from day to day, so each earthquake keeps only its newest load (`QUALIFY ROW_NUMBER() OVER (PARTITION BY earthquake_id ORDER BY loaded_at DESC) = 1`). A source freshness check warns if no load has arrived in 36 hours.

**Marts.** Only events of type `earthquake` are used. Quarry blasts, explosions and deleted events are excluded. "Near" means the epicenter is within 10 miles (16,093.44 m) of the city's center point.
- `mart_city_earthquakes` uses a **left join**, so every city appears, including cities with 0 earthquakes. It shows each city's strongest magnitude and `most_recent_quake_at`, which can be different events.
- `fct_city_earthquakes` keeps one row per city–earthquake pair, with the distance in miles. It feeds the semantic layer.

## Reconciliation evidence

| Check | Result |
|---|---|
| Every load: feed count vs rows loaded this run | MATCH on every run (for example 10,787 = 10,787 and 10,765 = 10,765) ✅ |
| Raw rows after repeated loads | 64,632 (history kept, duplicates included) |
| Staging rows vs unique IDs | 10,960 = 10,960 ✅ (dedup proven) |
| Fact rows vs sum of mart counts | 37 = 37 ✅ |
| `dbt test` | 11 of 11 pass ✅ |

## Metrics (dbt semantic layer)

| Metric | Definition | Empty days |
|---|---|---|
| `earthquakes_near_city` | Count of **distinct** earthquakes within 10 miles of the city center | Shown as **0** (joined to the time spine) |
| `strongest_magnitude_near_city` | Largest magnitude among those earthquakes | Left **blank**: no quake means no magnitude |

The metric counts **distinct** earthquakes because one earthquake can be near several cities. The fact table has 37 city–earthquake pairs, but only **5 different earthquakes**. Counting rows would overstate regional activity more than 7 times.

```
mf query --metrics earthquakes_near_city
mf query --metrics earthquakes_near_city,strongest_magnitude_near_city --group-by city_quake__city
mf query --metrics earthquakes_near_city --group-by metric_time__day --start-time 2026-12-01 --end-time 2026-12-15 --order metric_time__day
```

## Results (data window Nov 16 – Dec 16, 2026, UTC)

- **5** earthquakes were within 10 miles of at least one of the 14 cities, giving **37** city–earthquake pairs.
- Kent and Des Moines had the most nearby earthquakes (5 each). Lakewood had none.
- The strongest nearby earthquake was magnitude **3.41**, within 10 miles of 7 cities.
- Dec 1–15: earthquakes occurred near the cities on Dec 4, 7 and 12, one each. The other 12 days were 0.

## Second build: Databricks (PySpark + Delta Lake)

The same pipeline rebuilt on Databricks Free Edition, to show the design holds on a second platform. Code is in `databricks/`.

| Layer | Databricks table | BigQuery equivalent |
|---|---|---|
| Bronze | `bronze_usgs_earthquakes` | `raw.usgs_earthquakes` |
| Silver | `silver_earthquakes` | `stg_usgs_earthquakes` |
| Gold | `gold_fct_city_earthquakes`, `gold_mart_city_earthquakes` | `fct_city_earthquakes`, `mart_city_earthquakes` |

**What's different on Databricks**
- **Reads from the raw archive.** Free Edition restricts outbound internet, so the archived feed file and the same `cities.csv` seed are uploaded to a Unity Catalog volume and read from there.
- **Idempotent bronze load.** Files already in bronze are skipped. A second run wrote 0 rows, and the Delta history shows a single write.
- **Deterministic dedup.** Silver keeps each earthquake's newest load, with the source file name as a tie-breaker, so the same input always gives the same output.
- **Distance by formula.** The haversine formula, using the same Earth radius as BigQuery (6,371,008.8 m), so both platforms measure distance the same way.
- **Orchestration.** A Databricks Job runs bronze → silver → gold; each task starts only if the one before it succeeds.

**Cross-platform reconciliation**

| Check | BigQuery + dbt | Databricks |
|---|---|---|
| Feed count vs rows loaded | MATCH on every load | 10,765 = 10,765 (Delta `numOutputRows` 10,765) ✅ |
| One row per earthquake after dedup | staging rows = unique IDs ✅ | 10,765 rows = 10,765 IDs ✅ |
| City–earthquake pairs | 37 | 37 ✅ |
| Unique earthquakes near cities | 5 | 5 ✅ |
| Max pair distance | under 10 mi (tested) | 9.87 mi ✅ |
| Every city's count, Lakewood = 0 | baseline | identical ✅ |

The Databricks file covered Nov 16 15:06 to Dec 16 14:28 UTC, while the BigQuery history starts earlier (Nov 16 01:30). None of the 5 nearby earthquakes fell in that gap, which is why the counts match exactly.

## Caveats

- **Center points, not boundaries.** Distance is measured from an approximate city center, not from the city limits.
- **One earthquake, several cities.** City counts overlap and should not be added up to get a regional total. Use the metric without grouping for that.
- **Strongest is not latest.** `strongest_magnitude_near_city` refers to one event, which is not necessarily the most recent one.
- **Zero-quake cities.** The metric is built on the pair-grain fact table, so cities with no nearby earthquakes (Lakewood) do not appear when grouping by city. The mart is the source for "every city, including zeros."
- **History starts at the first load.** The USGS feed only covers 30 days, so earlier history depends on the daily schedule. The scheduled task runs only when the PC is on and signed in.
- **Sandbox expiration.** The BigQuery sandbox deletes tables 60 days after creation; the raw table expires Feb 14, 2027. The local raw archive means the raw table can be rebuilt with no history lost.
- **Databricks uses archived files.** The Databricks build is only as current as the last archive file uploaded to its volume.

## Cost

Free tiers only: the BigQuery sandbox and Databricks Free Edition. Because staging is a view, each mart build scans all raw history: 16 MiB at 21,571 raw rows, 57 MiB at 64,632. Cost grows with history, so an incremental staging model is the planned next step.

## Run it yourself

Requirements: Python 3.12, a Google Cloud project with BigQuery, and a service account with BigQuery access.

```
conda create -n dbt --override-channels -c conda-forge python=3.12 git -y
conda activate dbt
pip install "dbt-core<1.13" dbt-bigquery dbt-metricflow google-cloud-bigquery requests
```

Credentials stay **outside** the repo. Set these environment variables:
- `GOOGLE_APPLICATION_CREDENTIALS`: path to your service-account key file
- `DBT_PROFILES_DIR`: folder that holds your `profiles.yml`

`profiles.yml` (outside the repo):
```yaml
wa_hazards:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: <your-gcp-project>
      dataset: analytics
      keyfile: <path to your key file>
      location: US
      threads: 4
```

Then:
```
python extract_load.py
dbt seed
dbt run
dbt test
dbt source freshness
dbt parse
mf query --metrics earthquakes_near_city
```

For the Databricks build, upload an archive file and `seeds/cities.csv` to a Unity Catalog volume, import the three notebooks in `databricks/`, and run them in order (or as a Job).

## Repo layout

```
extract_load.py                 load, reconciliation and raw archive
run_load.bat                    daily scheduled run with a log
dbt_project.yml
seeds/cities.csv                14 city center points
models/staging/                 source, freshness, staging view, tests
models/marts/                   mart, fact, time spine, semantic model and metrics
tests/assert_distance_within_10_miles.sql
databricks/                     PySpark notebooks: bronze, silver, gold
```

Data: [USGS Earthquake Hazards Program](https://earthquake.usgs.gov/earthquakes/feed/), public domain.