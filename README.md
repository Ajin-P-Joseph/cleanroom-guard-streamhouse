# CleanroomGuard AI

**Real-Time Pharma & Biologics Sterile Fill-Finish Line Guard on Confluent Streamhouse**

CleanroomGuard AI continuously monitors high-value sterile biologics fill-finish lines using Apache Kafka + Avro Schema Registry, Confluent Cloud for Apache Flink (`ML_DETECT_ANOMALIES` + Streaming Agents via `AI_RUN_AGENT`), sub-second **Lightning Tables**, and Confluent **Real-Time Context Engine (RTCE) MCP**. Instead of discovering HVAC condenser drift, spindle overstrain, or sterile tool wear in post-batch SCADA logs after a batch is exposed, CleanroomGuard AI detects multivariate excursions within 10-second streaming windows and issues auditable GMP directives (`CONTINUE`, `DERATE_RPM_15PCT`, `HOLD_LINE_QA_INSPECT`) before FDA 21 CFR quarantine occurs.

---

## Target Industry & Demographics

- **Industry:** Pharmaceutical & Biologics Sterile Fill-Finish Manufacturing (ISO-5 aseptic vial filling, pre-filled syringe lines, lyophilized vial suites, and cell-therapy isolator lines operating under **FDA 21 CFR Part 211** and **EU GMP Annex 1**).
- **Primary Operational Personas:**
  - **Plant Reliability Engineers:** Track real-time spindle torque (`Nm`), rotary speed (`RPM`), mechanical power (`W`), cumulative sterile tool wear (`min`), and thermal dissipation delta (`ΔT = process_temp_k - air_temp_k`) to catch degrading hardware before catastrophic line seizure.
  - **Cleanroom Supervisors & Suite Leads:** Execute immediate, line-specific directives (`DERATE_RPM_15PCT` vs. `HOLD_LINE_QA_INSPECT`) enriched with on-site spare spindle stock (`spare_spindle_stock`) and assigned QA owners.
  - **QA Directors & Qualified Persons (QP):** Safeguard sterile drug product integrity with an append-only Flink decision audit log (`cleanroom_guard_audit`), full Confluent Stream Lineage, and instant natural-language risk interrogation through the **RTCE MCP Ops Copilot**.

---

## Critical Business Problem & Measurable ROI

Sterile fill-finish lines operate under strict thermodynamic and mechanical tolerances. Four physical failure modes from the industrial predictive maintenance domain translate directly into acute GMP cleanroom hazards:

| Failure Mode | Physics / Trigger Condition | Cleanroom Fill-Finish Impact | Flink Streaming Agent Action |
| :--- | :--- | :--- | :--- |
| **`HDF` (Heat Dissipation Failure)** | `thermal_delta_k < 8.6 K` with low speed (`< 1380 RPM`) or ARIMA thermal anomaly | Isolator condenser / cooling failure risks drive overheat, pressure imbalance, and ISO-5 particulate excursion | `HOLD_LINE_QA_INSPECT` |
| **`OSF` (Overstrain Failure)** | High torque (`>= 58–60 Nm`) + elevated wear (`torque * wear > 11,000`) or ARIMA torque anomaly | Capping chuck overstrain damages vial stopper/crimp seals, risking container-closure integrity (CCI) failure | `DERATE_RPM_15PCT` / `HOLD_LINE_QA_INSPECT` |
| **`TWF` (Tool Wear Failure)** | Cumulative sterile spindle/seal tool wear `>= 200 min` (`>= 220 min` critical) | Worn sealing heads shed metal particulates and cause torque drift across aseptic lots | `DERATE_RPM_15PCT` / `HOLD_LINE_QA_INSPECT` |
| **`PWF` (Power Failure)** | Mechanical power (`torque_nm * rotational_speed_rpm * 0.10472`) `< 3500 W` or `> 9000 W` | Servo drive power sag or overload halts rotary indexing mid-fill | `HOLD_LINE_QA_INSPECT` |

### Quantified Fleet Exposure & Business Value Protected

CleanroomGuard AI guards **5 active sterile fill-finish lines** (`FILL-LINE-01`..`FILL-LINE-05`) carrying **$12,000,000** in combined live batch value against **~$25,000/hr baseline** unplanned cleanroom downtime (per-line SLA downtime rates range from **$22,000/hr to $35,000/hr**, averaging **$28,000/hr**):

| Line ID | Sterile Drug Product | Batch ID | Active Batch Value | SLA Downtime Rate | QA On-Call |
| :--- | :--- | :--- | ---: | ---: | :--- |
| `FILL-LINE-01` | mAb-Oncology-402 (Sterile Vial 20mL) | `BATCH-2026-F01` | $2,450,000 | $28,000/hr | Dr. Elena Rostova |
| `FILL-LINE-02` | mRNA-Vax-118 (Lipid Nanoparticle Fill) | `BATCH-2026-F02` | $3,200,000 | $35,000/hr | Marcus Vance |
| `FILL-LINE-03` | GLP1-Peptide-905 (Pre-Filled Syringe) | `BATCH-2026-F03` | $1,850,000 | $22,000/hr | Priya Nair |
| `FILL-LINE-04` | ADC-Bioconjugate-310 (Lyophilized Vial) | `BATCH-2026-F04` | $2,900,000 | $31,000/hr | David Chen |
| `FILL-LINE-05` | CellTherapy-Cryo-77 (Isolator Bag Fill) | `BATCH-2026-F05` | $1,600,000 | $24,000/hr | Sofia Lindqvist |

---

## Streamhouse Architecture

```mermaid
flowchart LR
    P["Producer CLI - producer/stream_telemetry.py (AI4I 2020 + Surge Cascades)"] -->|"Avro + Schema Registry"| K["Kafka + Schema Registry (cleanroom_telemetry, cleanroom_batch_context)"]
    K -->|"10s TUMBLE + Dual ARIMA"| F1["Flink ML_DETECT_ANOMALIES (cleanroom_telemetry_anomalies)"]
    F1 -->|"LATERAL SNAPSHOT + AI_RUN_AGENT"| F2["Streaming Agent - cleanroom_guard_agent (llm_textgen_model)"]
    F2 -->|"Append cleanroom_guard_audit -> Upsert line_id"| LT["Confluent Lightning Tables (cleanroom_guard_decisions)"]
    LT -->|"POST /query/v1"| UI["FastAPI War Room (app/main.py + index.html)"]
    LT -->|"Streamable HTTP MCP (listTopics, getMetadata, queryData)"| MCP["RTCE MCP Ops Copilot (app/mcp_copilot.py)"]
    MCP --> UI
```

---

## Data Attribution & Telemetry Replay

- **Primary Real-World Dataset:** **AI4I 2020 Predictive Maintenance Dataset** ([UCI Machine Learning Repository #601](https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset), Stephan Matzka, 2020).
  - Contains **10,000 real industrial sensor observations** across 14 fields (`UDI`, `Product ID`, `Type`, `Air temperature [K]`, `Process temperature [K]`, `Rotational speed [rpm]`, `Torque [Nm]`, `Tool wear [min]`, `Machine failure`, `TWF`, `HDF`, `PWF`, `OSF`, `RNF`).
  - Stored locally at [`data/ai4i2020.csv`](data/ai4i2020.csv) alongside a curated 30-row multi-mode sample at [`data/sample_ai4i2020.csv`](data/sample_ai4i2020.csv), verified and reproducible via [`data/fetch_dataset.py`](data/fetch_dataset.py).
- **Synthetic Fault-Cascade Modes:** [`producer/stream_telemetry.py`](producer/stream_telemetry.py) replays authentic AI4I 2020 rows round-robin across `FILL-LINE-01`..`FILL-LINE-05` and supports deterministic excursion modes for live demos:
  - `--mode baseline` — Normal AI4I operating observations across all 5 lines.
  - `--mode hdf-cascade` — Progressive Heat Dissipation Failure (`HDF`) ramp on `FILL-LINE-02` (`mRNA-Vax-118`, $3.2M batch).
  - `--mode osf-cascade` — Progressive Overstrain Failure (`OSF`) torque/wear ramp on `FILL-LINE-04` (`ADC-Bioconjugate-310`, $2.9M batch).
  - `--mode twf-cascade` — Sterile tool wear escalation (`TWF`) on `FILL-LINE-03` (`GLP1-Peptide-905`, $1.85M batch).
  - `--mode demo-cycle` — 180-event automated demo loop (75 baseline → 40 `HDF` on `FILL-LINE-02` → 40 `OSF` on `FILL-LINE-04` → 25 recovery).

---

## 5-Minute Reproducible Quickstart

### Prerequisites
- Python `>= 3.11` and [`uv`](https://docs.astral.sh/uv/)
- A Confluent Cloud environment with Kafka, Schema Registry, Confluent Cloud for Apache Flink, and Real-Time Context Engine (Lightning Tables / MCP) — **or run immediately in Local Stream Preview mode with zero credentials!**

### 1. Install Dependencies

```bash
uv sync
```

### 2. Configure Environment (`.env`)

Copy `.env.example` to `.env` and fill in your Confluent Cloud keys, **or** import an existing Streamhouse workshop credential card automatically (secrets are never echoed to stdout):

```bash
# Option A: Import workshop credential card (maps F1_* -> CONFLUENT_*)
uv run python -m producer.import_workshop_env

# Option B: Manual configuration
cp .env.example .env
```

> **Offline / Local Preview Mode:** If `.env` is absent or incomplete, the FastAPI dashboard and `--dry-run` producer CLIs still start cleanly using the real AI4I 2020 dataset (`LOCAL PREVIEW` badge).

### 3. Verify Dataset & Dry-Run Telemetry Producer

```bash
# (Optional) Re-download / verify data/ai4i2020.csv and regenerate data/sample_ai4i2020.csv
uv run python data/fetch_dataset.py

# Dry-run the producer without requiring Confluent Cloud credentials
uv run python -m producer.stream_telemetry --dry-run --limit 5
```

### 4. Deploy the Confluent Cloud Flink SQL Pipeline

Validate the SQL scripts locally first, then deploy either via the automated Confluent Flink REST API CLI or by pasting into the Confluent Cloud Flink SQL Workspace (`ee010-environment` / `streamhouse-ed9c6ba5-cluster` / `lfcp-do5zqjd`):

```bash
# Parse and inspect all 10 Flink DDL/DML statements locally
uv run python flink/deploy_flink_sql.py --dry-run

# Submit 01_tables.sql, 02_anomalies_and_state.sql, and 03_streaming_agent.sql in order
uv run python flink/deploy_flink_sql.py

# Check statement status (or tear down with --stop-all)
uv run python flink/deploy_flink_sql.py --status
```

Manual execution order if running in Confluent Cloud Flink SQL Workspace:
1. [`flink/01_tables.sql`](flink/01_tables.sql) — Creates `cleanroom_telemetry` (append), `cleanroom_batch_context` (upsert), `cleanroom_guard_decisions` (upsert), and `cleanroom_guard_audit` (append).
2. [`flink/02_anomalies_and_state.sql`](flink/02_anomalies_and_state.sql) — Creates and continuously populates `cleanroom_telemetry_anomalies` using 10-second `TUMBLE` windows, mechanical power calculations, and dual `ML_DETECT_ANOMALIES` ARIMA models.
3. [`flink/03_streaming_agent.sql`](flink/03_streaming_agent.sql) — Registers `llm_textgen_model` (`anthropic.claude-sonnet-4-6`), creates `cleanroom_guard_agent`, joins `cleanroom_batch_context` via `LATERAL SNAPSHOT`, invokes `AI_RUN_AGENT`, writes to `cleanroom_guard_audit`, and upserts `cleanroom_guard_decisions`.

### 5. Enable 1-Click Lightning Tables in Confluent Cloud Console

In Confluent Cloud Console, navigate to **Environments → `ee010-environment` → `streamhouse-ed9c6ba5-cluster` → Topics** and enable **Lightning Table** on:
1. **`cleanroom_guard_decisions`** *(Required — Upsert mode keyed by `line_id`)*
2. **`cleanroom_batch_context`** *(Recommended — Upsert mode keyed by `line_id`)*
3. **`cleanroom_telemetry`** *(Recommended — Append mode for live time-series chart history)*

### 6. Stream Live AI4I 2020 Telemetry

```bash
uv run python -m producer.stream_telemetry --mode demo-cycle --rate 2.0
```

### 7. Launch the FastAPI War Room & RTCE MCP Copilot

```bash
uv run uvicorn app.main:app --port 8080
```

Open **`http://localhost:8080`**:
- The header badge automatically flips from **`LOCAL PREVIEW`** to **`LIVE: Lightning Tables (XX ms)`** as soon as `cleanroom_guard_decisions` serves live rows from `/query/v1`.
- Use the **1-Click Fault Injection Buttons** (`Start AI4I Replay`, `Inject Thermal Excursion (HDF)`, `Inject Torque Overstrain (OSF)`, `Reset`) to trigger real-time excursions.
- Ask natural-language operational questions in the **RTCE MCP Ops Copilot** (e.g., *"Which fill-finish line is closest to thermal excursion?"* or *"What is the total batch value at risk right now?"*).

---

## Schemas, Flink Tables & API Reference

### Avro Schemas (`schemas/`)

| Schema File | Topic / Table | Mode | Key Fields & Logical Types |
| :--- | :--- | :--- | :--- |
| [`schemas/cleanroom_telemetry.avsc`](schemas/cleanroom_telemetry.avsc) | `cleanroom_telemetry` | Append | 13 fields including `event_id`, `line_id`, `air_temp_k`, `process_temp_k`, `thermal_delta_k`, `rotational_speed_rpm`, `torque_nm`, `tool_wear_min`, `failure_label`, `failure_mode`, `event_time` (`timestamp-millis`) |
| [`schemas/cleanroom_batch_context.avsc`](schemas/cleanroom_batch_context.avsc) | `cleanroom_batch_context` | Upsert (`line_id`) | 9 fields including `line_id`, `facility`, `drug_product`, `batch_id`, `batch_value_usd`, `sla_downtime_cost_per_hr`, `spare_spindle_stock`, `qa_engineer_on_call`, `updated_at` (`timestamp-millis`) |
| [`schemas/cleanroom_guard_decisions.avsc`](schemas/cleanroom_guard_decisions.avsc) | `cleanroom_guard_decisions` | Upsert (`line_id`) | 15 fields including `line_id`, `latest_process_temp_k`, `latest_thermal_delta_k`, `latest_torque_nm`, `latest_rpm`, `latest_tool_wear_min`, `anomaly_detected`, `risk_level`, `recommended_action`, `suspected_mode`, `estimated_savings_usd`, `agent_rationale`, `decision_time` (`timestamp-millis`) |

### FastAPI Endpoints (`app/main.py`)

| Method & Path | Description |
| :--- | :--- |
| `GET /` | Serves the zero-build Tailwind + Chart.js Cleanroom War Room ([`app/static/index.html`](app/static/index.html)). |
| `GET /api/health` | Reports Kafka, Schema Registry, RTCE Lightning Table, MCP endpoint config, and per-table reachability. |
| `GET /api/state` | Queries Lightning Tables (`/query/v1`, falling back to local preview when unconfigured) and returns KPIs, 5 line cards, chart history, and `latency_ms`. |
| `POST /api/simulate` | Accepts `{"action": "baseline|hdf_excursion|osf_overstrain|twf_wear|stop|reset", "rate": 1.5}` to control live Kafka Avro production or local stream preview. |
| `POST /api/copilot` | Accepts `{"question": "..."}` and executes Confluent RTCE MCP JSON-RPC (`initialize`, `listTopics`, `getMetadata`, `queryData`) with Lightning/local fallback and full tool traces. |

---

## Repository Structure

```text
cleanroom-guard-streamhouse/
├── .env.example                     # Confluent Cloud environment & key placeholders
├── .gitignore                       # Excludes .env, *.env, .venv/, __pycache__/, tmp/
├── pyproject.toml                   # uv Python >= 3.11 dependencies
├── README.md                        # Project overview, architecture & quickstart
├── SUBMISSION_GUIDE.md              # Hackathon submission checklist & form mapping
├── data/
│   ├── fetch_dataset.py             # Downloads & validates AI4I 2020 dataset
│   ├── ai4i2020.csv                 # Full 10,000-row AI4I 2020 dataset
│   └── sample_ai4i2020.csv          # Curated 30-row multi-failure sample
├── producer/
│   ├── __init__.py
│   ├── import_workshop_env.py       # Redacted workshop card -> .env importer
│   └── stream_telemetry.py          # Avro Kafka producer + synthetic cascade CLI
├── schemas/
│   ├── cleanroom_telemetry.avsc     # Input sensor telemetry Avro schema
│   ├── cleanroom_batch_context.avsc # Cleanroom batch metadata Avro schema
│   └── cleanroom_guard_decisions.avsc # Output Streaming Agent decision Avro schema
├── flink/
│   ├── 01_tables.sql                # Confluent Flink DDL for source, audit & decision tables
│   ├── 02_anomalies_and_state.sql   # 10s TUMBLE windows & dual ML_DETECT_ANOMALIES
│   ├── 03_streaming_agent.sql       # Managed Claude model, agent & continuous AI_RUN_AGENT
│   ├── submission_query.sql         # Single combined Flink query reference
│   └── deploy_flink_sql.py          # Confluent Flink Statements REST API deployer
└── app/
    ├── __init__.py
    ├── main.py                      # FastAPI server & simulation/copilot orchestration
    ├── lightning_client.py          # Confluent Lightning Tables /query/v1 async client
    ├── mcp_copilot.py               # Confluent RTCE Streamable HTTP MCP client
    └── static/
        └── index.html               # Dark-mode Pharma Cleanroom War Room UI
```
