# Masar Mini-Lakehouse — Modern Data Engineering for AI Systems

[![SDAIA Academy](https://img.shields.io/badge/SDAIA-Academy-0A7E8C)](https://github.com/SDAIAAcademy)
![Course](https://img.shields.io/badge/Course-SDA--DSC--214-informational)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.8-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.3.3-00ADD4)
![dbt](https://img.shields.io/badge/dbt-1.9.8-FF694B?logo=dbt&logoColor=white)
[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/hamadaldokhail/DAICO_MODERN_DATA_ENGINEERING_HAMED_ALDKHYYAL/blob/main/Masar_project.ipynb)

A five-day, hands-on build of a small **Bronze → Silver → Gold lakehouse** for *Masar*, a synthetic
ride-hailing / transport dataset. The project shows how to turn messy, repeated and late-arriving
operational data into trustworthy BI tables and AI-ready features.

**Author:** Hamed Aldkhyyal ([@hamadaldokhail](https://github.com/hamadaldokhail))

---

## Table of contents

- [Course credit](#course-credit)
- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Repository structure](#repository-structure)
- [Day-by-day progress](#day-by-day-progress)
- [Observed results](#observed-results)
- [dbt project](#dbt-project)
- [How to run](#how-to-run)
- [Governance and limitations](#governance-and-limitations)
- [Acknowledgements](#acknowledgements)

---

## Course credit

Developed as part of **Modern Data Engineering for AI Systems (SDA-DSC-214)** at
**[SDAIA Academy](https://github.com/SDAIAAcademy)**, using course materials by **Meaad Al-Marri**.
#SDAIAAcademy

- Course repository: [almiyead-rgb/masar-ai-data-engineering-ksu](https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu)
- Original Masar materials: [almiyead-rgb/masar-modern-data-engineering](https://github.com/almiyead-rgb/masar-modern-data-engineering)
- Executed notebook (all five days): [`Masar_project.ipynb`](Masar_project.ipynb)
- Full project write-up: [`day05_github/student/PROJECT_README.md`](day05_github/student/PROJECT_README.md)

---

## Business problem

Transport reports often disagree because the raw data is not clean:

- **Repeated deliveries** — the same trip receipt arrives more than once (144 receipts, but only 72 real trips).
- **Late arrivals** — trips show up days after they happened and must not be dropped.
- **Fare corrections** — an approved revision (e.g. SAR 18 → SAR 23) must be applied exactly once, even if it is replayed.
- **Invalid rows** — bad records must be quarantined with a reason, not silently mixed into reports.

The pipeline produces a single, reconciled version of each trip and publishes it as BI star-schema
tables and AI feature/label tables.

---

## Architecture

```
  Raw sources                Bronze                 Silver                     Gold / Serving
 ─────────────          ─────────────────      ──────────────────       ─────────────────────────────
  trip receipts  ──►    Delta snapshots   ──►   one current row   ──►   gold.zone_hourly_demand
  drivers               (append-only,           per trip_id             gold.driver_daily
  GPS events (JSON /     full receipt           (dbt incremental        bi.fact_trips + dim_* (star)
   Kafka stream)         history kept)           MERGE, revision-aware)  ai.zone_hourly_features/labels
                                │                      │
                                └── Great Expectations quality gates ──► quarantine (invalid rows)
```

| Layer | Purpose | Tooling |
|---|---|---|
| **Bronze** | Keep every receipt exactly as delivered, with ingestion timestamps | Spark + Delta Lake |
| **Silver** | Deduplicate to one current row per `trip_id`; apply newer `source_revision` only | dbt (`incremental`, `merge`) on Delta |
| **Gold / BI** | Business aggregates and a star schema for reporting | dbt marts, Spark SQL |
| **AI** | Point-in-time features and labels per zone / cutoff / horizon | Spark |
| **Quality** | Contract tests, reconciliation and quarantine of invalid rows | dbt tests, Great Expectations |
| **Streaming** | GPS events through a message broker | Kafka |

Computation runs in **Google Colab**; each day's outputs are exported into this repository as the
recovery copy / handoff for the next day.

---

## Tech stack

| Component | Version |
|---|---|
| Python | 3.12 |
| Java (OpenJDK) | 17 |
| PySpark | 3.5.8 |
| delta-spark | 3.3.3 |
| dbt-core / dbt-spark | 1.9.8 / 1.9.1 |
| Great Expectations | 1.7.0 |
| kafka-python | 2.2.15 |
| pandas | 2.2.3 |

Dataset: `MASAR_SMALL_V1` (fully synthetic).

---

## Repository structure

Each `dayNN_github/` folder is a cumulative snapshot of the project at the end of that day.
**`day05_github/` is the most complete version.**

```
.
├── README.md                     ← you are here
├── Masar_project.ipynb           ← executed Colab notebook, Day 1 → Day 5
├── day01_github/ … day04_github/ ← daily snapshots
└── day05_github/                 ← final snapshot
    ├── day02/dbt/                ← dbt project (models, tests, profiles)
    │   ├── models/
    │   │   ├── sources.yml       ← Bronze sources + freshness rules
    │   │   ├── staging/          ← stg_trips, stg_drivers, stg_gps
    │   │   ├── intermediate/     ← int_trip_candidates
    │   │   ├── silver/           ← silver_trips (incremental MERGE)
    │   │   └── marts/            ← mart_city_daily
    │   └── tests/                ← singular data-contract tests
    └── student/
        ├── PROJECT_README.md     ← project write-up
        ├── DECISIONS.md          ← architecture decision log
        ├── GOVERNANCE.md         ← lineage, access, retention
        ├── BENCHMARKS.md         ← benchmark method and results
        ├── day01/ … day05/       ← lab notes + daily reflections
        └── results/day01/ … day05/ ← exported metrics and reports (JSON)
```

---

## Day-by-day progress

All five days run in one notebook, [`Masar_project.ipynb`](Masar_project.ipynb).

| Day | Topic | Labs (notebook steps) | Key question | Reflection |
|---|---|---|---|---|
| 1 | Bronze ingestion with Spark + Delta | Lab 01 source profiling + Bronze ingest · Lab 02 cost model + benchmark | 144 receipts but 72 unique trip IDs: how many trips are there? | [day01](day05_github/student/day01/REFLECTION.md) |
| 2 | Silver modelling with dbt (incremental, idempotent) | Lab 03a staging · Lab 03b incremental Silver · dbt build | Should re-delivering a late file add 3 more trips? | [day02](day05_github/student/day02/REFLECTION.md) |
| 3 | Delta corrections and revision-aware MERGE | Lab 04a transactions · Lab 04b table maintenance | Should a replayed SAR 18 → 23 correction become SAR 28? | [day03](day05_github/student/day03/REFLECTION.md) |
| 4 | Streaming (Kafka) and data quality (Great Expectations) | Lab 05 Kafka streaming · Lab 06 quality gate | 82 candidate rows, 7 invalid: what must happen before approval? | [day04](day05_github/student/day04/REFLECTION.md) |
| 5 | Gold, BI star schema, AI features and release | Lab 07 Gold recovery · Lab 08 BI/AI serving | 75 fact rows vs. 3 feature rows: were 72 trips lost? | [day05](day05_github/student/day05/REFLECTION.md) |

---

## Observed results

Values come from the exported metric files in
[`day05_github/student/results/`](day05_github/student/results/).

| Stage | Observed result | Evidence |
|---|---|---|
| **Bronze** | 144 trip receipts → **72 unique trips**; 6 drivers; 216 GPS events | [`day01_metrics.json`](day05_github/student/results/day05/day01_metrics.json) |
| **Silver + dbt** | 3 late arrivals → **75 Silver trips**; dbt phases 72 → 72 → 75 → 75; total fare SAR 1,875.60 | [`day02_metrics.json`](day05_github/student/results/day05/day02_metrics.json) |
| **Delta correction** | Fare corrected to **SAR 23.00** (applied once); total fare SAR 1,880.60; still 75 trips | [`day03_metrics.json`](day05_github/student/results/day05/day03_metrics.json) |
| **Streaming + quality** | 82 candidate rows → **7 quarantined**, 75 approved; 219 receipts → 217 unique events | [`day04_metrics.json`](day05_github/student/results/day05/day04_metrics.json) |
| **BI / AI release** | `bi.fact_trips` 75 · `bi.dim_driver` 6 · `bi.dim_zone` 3 · `bi.dim_date` 3 · `gold.zone_hourly_demand` 75 · `gold.driver_daily` 18 · `ai.zone_hourly_features` 3 · `ai.zone_hourly_labels` 3 | [`day05_metrics.json`](day05_github/student/results/day05/day05_metrics.json) |

Total fare stays at **SAR 1,880.60** from Day 3 to Day 5, so the BI layer reconciles with Silver.

---

## dbt project

Located in [`day05_github/day02/dbt/`](day05_github/day02/dbt/) (project `masar_day02_design`).

| Folder | Materialization | Notes |
|---|---|---|
| `staging/` | view | Light cleaning and typing of Bronze tables; tagged `premerge` |
| `intermediate/` | view | Builds trip candidates from staged receipts |
| `silver/` | incremental, Delta, `merge` on `trip_id` | Uses an ingestion-time look-back window, so late trips are not dropped. Keeps a row only if it is new or has a higher `source_revision`. |
| `marts/` | table, Delta | `mart_city_daily` daily aggregates |

**Data tests** (`tests/`): ingestion contract, stage contract, driver relationship, dimension and GPS
contract, no same-revision conflicts, mart key uniqueness, and mart reconciliation.

---

## How to run

1. Open [`Masar_project.ipynb`](Masar_project.ipynb) in **Google Colab** (use the *Open in Colab* badge at the top).
2. Each day starts with a setup cell (`DAY = 1` … `DAY = 5`). It clones the
   [course repository](https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu), installs the pinned
   packages from [Tech stack](#tech-stack) and runs a dependency preflight.
3. **Day 1** mounts Google Drive (`MyDrive/Masar_Project`) and saves a `day01_handoff.zip` at the end.
4. **Days 2–5** restore the previous day's handoff first (`dayNN_handoff.zip`). The notebook looks for it in
   `/content` and then on Drive. Doing this lets you continue after a Colab runtime reset.
5. Run the lab cells in order. Then fill `MY_ANSWER` / `MY_EVIDENCE` in the reflection cell.
6. The final cell of each day runs `save_day(...)`. It writes the handoff and downloads a GitHub bundle,
   which is committed here as the `dayNN_github/` snapshot.

To run only the dbt project (in `day05_github/day02/dbt/`, profile `masar_local`):

```bash
export MASAR_DBT_BRONZE_SCHEMA=<your_bronze_schema>
dbt build --profiles-dir profiles
```

---

## Governance and limitations

- **Synthetic data only.** No real personal data is used. Driver and trip records are generated for training.
- **Lineage:** sources → Bronze → Silver → Gold/BI/AI, documented in [`GOVERNANCE.md`](day05_github/student/GOVERNANCE.md).
- **Quality:** invalid rows are quarantined with reasons. A candidate is approved only after its checks pass.
- **Scope:** this is a small, local training project. It makes no claim of production scale, cloud cost,
  guaranteed speed-up, or trained-model accuracy.
- **Status:** the lab notes, `DECISIONS.md`, `GOVERNANCE.md` and `BENCHMARKS.md` are still templates
  marked *PENDING*. The metrics above come from exported run outputs.

---

## Acknowledgements

- **[SDAIA Academy](https://github.com/SDAIAAcademy)** — for delivering the *Modern Data Engineering for AI Systems* program.
- **Meaad Al-Marri** — course author and instructor materials.

<p align="center"><sub>Built during the SDAIA Academy Modern Data Engineering program · #SDAIAAcademy</sub></p>
