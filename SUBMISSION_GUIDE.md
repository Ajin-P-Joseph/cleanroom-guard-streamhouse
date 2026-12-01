# CleanroomGuard AI — Hackathon Submission Guide

Use this exact checklist for the final **15 minutes** to publish the repository, verify the live Confluent Streamhouse pipeline, capture the required Confluent UI **Stream Lineage** screenshot, and complete the **Confluent Streamhouse AI Day** Google Form accurately.

---

## Final 15-Minute Execution Checklist

### Step 1 (Minutes 0–3): Verify Hygiene & Push to GitHub

1. Confirm no secrets or `.env` files are staged (`.gitignore` excludes `.env`, `*.env`, `.venv/`, `__pycache__/`, `tmp/`):
   ```bash
   git status
   ```
2. Run a quick local smoke check (requires zero Confluent credentials):
   ```bash
   uv run python -m producer.stream_telemetry --dry-run --limit 5
   uv run python flink/deploy_flink_sql.py --dry-run
   ```
3. Commit and push to your public GitHub repository:
   ```bash
   git init   # only if not initialized yet
   git add .
   git commit -m "CleanroomGuard AI: Confluent Streamhouse pharma fill-finish guard"
   git branch -M main
   git remote add origin <YOUR_PUBLIC_GITHUB_REPO_URL>
   git push -u origin main
   ```

---

### Step 2 (Minutes 3–8): Deploy Flink SQL & Stream Live Telemetry

1. Populate `.env` from your Streamhouse workshop card (secrets are redacted from terminal output):
   ```bash
   uv run python -m producer.import_workshop_env
   ```
2. Deploy all Flink DDL, `ML_DETECT_ANOMALIES`, Managed Model (`anthropic.claude-sonnet-4-6`), and `cleanroom_guard_agent` statements:
   ```bash
   uv run python flink/deploy_flink_sql.py
   ```
   *(Or copy-paste `flink/01_tables.sql` → `flink/02_anomalies_and_state.sql` → `flink/03_streaming_agent.sql` sequentially in Confluent Cloud Flink SQL Workspace with catalog **`ee010-environment`**, database **`streamhouse-ed9c6ba5-cluster`**, compute pool **`lfcp-do5zqjd`**.)*
3. Start streaming real AI4I 2020 + cascade telemetry (this also seeds `cleanroom_batch_context`):
   ```bash
   uv run python -m producer.stream_telemetry --mode demo-cycle --rate 2.0
   ```
4. Confirm continuous Flink statements are **`RUNNING`**:
   ```bash
   uv run python flink/deploy_flink_sql.py --status
   ```

---

### Step 3 (Minutes 8–10): Enable 1-Click Lightning Tables & Verify War Room

1. In **Confluent Cloud Console**, open Environment **`ee010-environment`** (`env-xvqwpx`) → Cluster **`streamhouse-ed9c6ba5-cluster`** (`lkc-6kny292`) → **Topics**.
2. Enable **1-click Lightning Table** on:
   - **`cleanroom_guard_decisions`** *(Upsert mode keyed by `line_id` — primary table)*
   - **`cleanroom_batch_context`** *(Upsert mode keyed by `line_id`)*
   - **`cleanroom_telemetry`** *(Append mode)*
3. Launch the FastAPI War Room in a second terminal:
   ```bash
   uv run uvicorn app.main:app --port 8080
   ```
4. Open `http://localhost:8080` and verify:
   - The top-right badge switches to **`LIVE: Lightning Tables (XX ms)`**.
   - All 5 lines (`FILL-LINE-01`..`FILL-LINE-05`) populate with live temperatures, torque, wear, and agent directives.
   - Ask a question in the **RTCE MCP Ops Copilot** (e.g., *"Which fill-finish line is closest to thermal excursion?"*) and confirm citations + trace appear.

---

### Step 4 (Minutes 10–12): Capture Confluent Cloud **Stream Lineage** Screenshot `[do not use AI]`

> **CRITICAL RULE:** The screenshot field is marked **`[do not use AI]`**. Do NOT submit an AI-generated image or architecture diagram here — take a genuine screenshot directly from your live Confluent Cloud Console!

1. In **Confluent Cloud Console**, go to **Environments → `ee010-environment`** (or Cluster **`streamhouse-ed9c6ba5-cluster`**) → click **Stream Lineage** in the left navigation sidebar.
2. Wait ~15–30 seconds (with `producer.stream_telemetry` running) so active throughput/edges appear across the full graph:
   - Producers → **`cleanroom_telemetry`** & **`cleanroom_batch_context`**
   - Flink jobs → **`cleanroom_telemetry_anomalies`** → **`cleanroom_guard_audit`** → **`cleanroom_guard_decisions`**
   - Downstream consumers / Lightning Tables / RTCE
3. Zoom/center the Stream Lineage canvas so the entire flow and topic names are legible, then take an authentic screenshot (`Win + Shift + S` on Windows).
4. **Hosting / Attaching the Screenshot:**
   - If the Google Form provides a direct **Add file** upload button, upload the PNG directly.
   - If the Google Form expects a **public URL**, upload the PNG to a public GitHub issue comment (drag-and-drop into an issue on your repo to get a `https://github.com/user-attachments/...` link) or commit it under a `docs/` image path in your public GitHub repo and paste the direct image URL.

---

### Step 5 (Minutes 12–15): Fill the Hackathon Google Form

Use the field-by-field guide below. *(Verify exact field prompts on your open Google Form; metadata labels may vary slightly.)*

---

## Google Form Field-by-Field Mapping

### 1. Standard Project Metadata Fields
- **Project / App Name:** `CleanroomGuard AI`
- **GitHub Repository URL:** `<YOUR_PUBLIC_GITHUB_REPO_URL>`
- **Confluent Cloud Environment / Cluster / Region:** `ee010-environment` (`env-xvqwpx`) / `streamhouse-ed9c6ba5-cluster` (`lkc-6kny292`) / `aws us-east-1`
- **Dataset Used:** Real-world **AI4I 2020 Predictive Maintenance Dataset** (UCI ML Repo #601, 10,000 rows in `data/ai4i2020.csv`) + deterministic fault cascades (`HDF`, `OSF`, `TWF`).

---

### 2. `What business problem does your app solve, who is affected, and what is the measurable benefit?` `[do not use AI]`

> **CRITICAL `[do not use AI]` REMINDER:**
> **Do NOT copy-paste AI-generated prose into this box.** Write 3–5 concise sentences **in your own authentic words** using the verified facts and numbers below!

**Factual Project Reference Bullets (Write Your Own Paragraph From These Facts):**
- **Business problem:** Sterile pharmaceutical fill-finish lines suffer sudden thermal cooling loss (`HDF`: thermal delta `< 8.6 K` at `< 1380 RPM`), capping spindle overstrain (`OSF`: high torque `>= 58–60 Nm` + tool wear), sterile tool wear (`TWF`: `>= 200 min`), and servo power faults (`PWF`: `< 3500 W` or `> 9000 W`). Traditional SCADA/MES batch logs detect excursions too late, forcing aseptic line halts and **FDA 21 CFR Part 211** batch quarantine.
- **Who is affected:** Plant Reliability Engineers, Cleanroom Suite Supervisors, QA Directors / Qualified Persons (QP), and patients waiting on sterile biologics (oncology mAbs, mRNA vaccines, GLP-1 syringes, ADCs, cell therapy).
- **How CleanroomGuard AI solves it:** Streams telemetry to Kafka + Schema Registry, detects thermal and torque anomalies every **10 seconds** via Flink **`ML_DETECT_ANOMALIES`**, enriches events with live batch value/spare-spindle context via **`LATERAL SNAPSHOT`**, issues GMP directives (`CONTINUE`, `DERATE_RPM_15PCT`, `HOLD_LINE_QA_INSPECT`) via Flink **`AI_RUN_AGENT`**, and serves sub-second state + natural-language Q&A via **Lightning Tables** (`/query/v1`) and **RTCE MCP**.
- **Verified measurable metrics in our deployment:**
  - Monitors **5 fill-finish lines** (`FILL-LINE-01`..`FILL-LINE-05`) protecting **$12,000,000** in combined active sterile batch value (`$1.6M`–`$3.2M` per batch).
  - Mitigates **~$25,000/hr** industry-baseline cleanroom downtime (**$22,000–$35,000/hr** SLA rates configured across the 5 lines).
  - Delivers **sub-second operational reads** via Lightning Tables instead of post-batch manual review.

---

### 3. `Screenshot from Confluent UI` `[do not use AI]`

> **CRITICAL `[do not use AI]` REMINDER:**
> Capture a real screenshot of **Stream Lineage** directly from your Confluent Cloud Console (`ee010-environment` → `streamhouse-ed9c6ba5-cluster` → **Stream Lineage**) while `producer.stream_telemetry` and Flink statements are actively running. See **Step 4** above for exact capture & hosting steps.

---

### 4. `Paste here your Flink stream processing query`

Copy-paste the exact combined stream processing query below (extracted verbatim from [`flink/submission_query.sql`](flink/submission_query.sql)):

```sql
INSERT INTO `cleanroom_guard_decisions`
WITH windowed AS (
  SELECT
    window_start,
    window_end,
    window_time,
    line_id,
    MAX(batch_id) AS batch_id,
    MAX(machine_type) AS machine_type,
    AVG(air_temp_k) AS avg_air_temp_k,
    AVG(process_temp_k) AS avg_process_temp_k,
    AVG(process_temp_k - air_temp_k) AS avg_thermal_delta_k,
    AVG(CAST(rotational_speed_rpm AS DOUBLE)) AS avg_rotational_speed_rpm,
    AVG(torque_nm) AS avg_torque_nm,
    MAX(tool_wear_min) AS max_tool_wear_min,
    AVG(torque_nm * CAST(rotational_speed_rpm AS DOUBLE) * 0.10472) AS avg_mechanical_power_w,
    MAX(failure_label) AS any_failure_label,
    COALESCE(
      MAX(CASE WHEN failure_mode <> 'NONE' AND failure_mode <> '' THEN failure_mode END),
      'NONE'
    ) AS observed_failure_mode
  FROM TABLE(
    TUMBLE(TABLE `cleanroom_telemetry`, DESCRIPTOR(`event_time`), INTERVAL '10' SECOND)
  )
  GROUP BY window_start, window_end, window_time, line_id
),
anomaly AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      avg_thermal_delta_k,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 4,
        'maxTrainingSize' VALUE 48,
        'confidencePercentage' VALUE 99.0,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY line_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS thermal_anomaly_result,
    ML_DETECT_ANOMALIES(
      avg_torque_nm,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 4,
        'maxTrainingSize' VALUE 48,
        'confidencePercentage' VALUE 99.0,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY line_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS torque_anomaly_result
  FROM windowed
),
enriched AS (
  SELECT
    a.line_id,
    COALESCE(b.batch_id, a.batch_id) AS batch_id,
    COALESCE(b.facility, 'RTP Sterile Biologics Campus') AS facility,
    COALESCE(b.drug_product, 'mAb-Sterile-Biologic') AS drug_product,
    COALESCE(b.batch_value_usd, 2000000.0) AS batch_value_usd,
    COALESCE(b.sla_downtime_cost_per_hr, 25000.0) AS sla_downtime_cost_per_hr,
    COALESCE(b.spare_spindle_stock, 2) AS spare_spindle_stock,
    COALESCE(b.qa_engineer_on_call, 'On-Call QA Lead') AS qa_engineer_on_call,
    a.machine_type,
    a.window_time,
    a.avg_air_temp_k,
    a.avg_process_temp_k,
    a.avg_thermal_delta_k,
    a.avg_rotational_speed_rpm,
    a.avg_torque_nm,
    a.max_tool_wear_min,
    a.avg_mechanical_power_w,
    a.any_failure_label,
    a.observed_failure_mode,
    CASE
      WHEN (
        a.thermal_anomaly_result.is_anomaly = TRUE
        AND (
          a.thermal_anomaly_result.actual_value < a.thermal_anomaly_result.lower_bound
          OR a.thermal_anomaly_result.actual_value > a.thermal_anomaly_result.upper_bound
        )
      ) OR (
        a.torque_anomaly_result.is_anomaly = TRUE
        AND a.torque_anomaly_result.actual_value > a.torque_anomaly_result.upper_bound
      )
      THEN TRUE
      ELSE FALSE
    END AS anomaly_detected,
    CONCAT(a.line_id, '-', DATE_FORMAT(a.window_time, 'yyyyMMddHHmmss')) AS request_id
  FROM anomaly AS a
  LEFT JOIN LATERAL SNAPSHOT(
    input => TABLE `cleanroom_batch_context`,
    on_time => DESCRIPTOR($rowtime),
    load_completed_idle_timeout => INTERVAL '10' SECOND
  ) AS b
    ON a.line_id = b.line_id
)
SELECT
  e.line_id,
  e.batch_id,
  e.drug_product,
  e.avg_process_temp_k AS latest_process_temp_k,
  e.avg_thermal_delta_k AS latest_thermal_delta_k,
  e.avg_torque_nm AS latest_torque_nm,
  CAST(ROUND(e.avg_rotational_speed_rpm, 0) AS INT) AS latest_rpm,
  e.max_tool_wear_min AS latest_tool_wear_min,
  e.anomaly_detected,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}RISK_LEVEL:\*{0,2}\s*([A-Z_]+)', 1)), ''),
    CASE WHEN e.anomaly_detected OR e.any_failure_label = 1 THEN 'CRITICAL' ELSE 'NOMINAL' END
  ) AS risk_level,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}ACTION:\*{0,2}\s*([A-Z0-9_]+)', 1)), ''),
    CASE WHEN e.anomaly_detected OR e.any_failure_label = 1 THEN 'HOLD_LINE_QA_INSPECT' ELSE 'CONTINUE' END
  ) AS recommended_action,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}SUSPECTED_MODE:\*{0,2}\s*([A-Z_]+)', 1)), ''),
    CASE WHEN e.observed_failure_mode <> 'NONE' THEN e.observed_failure_mode ELSE 'NONE' END
  ) AS suspected_mode,
  COALESCE(
    TRY_CAST(
      NULLIF(
        REGEXP_REPLACE(
          REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}SAVINGS_USD:\*{0,2}\s*([^\n]+)', 1),
          '[^0-9.]',
          ''
        ),
        ''
      ) AS DOUBLE
    ),
    CASE WHEN e.anomaly_detected OR e.any_failure_label = 1 THEN e.batch_value_usd ELSE 0.0 END
  ) AS estimated_savings_usd,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}RATIONALE:\*{0,2}\s*([\s\S]+?)$', 1)), ''),
    CONCAT('Cleanroom telemetry evaluated for ', e.line_id, ' (delta=', CAST(ROUND(e.avg_thermal_delta_k, 2) AS STRING), 'K).')
  ) AS agent_rationale,
  e.window_time AS decision_time
FROM enriched AS e,
LATERAL TABLE(AI_RUN_AGENT(
  'cleanroom_guard_agent',
  CONCAT(
    'CLEANROOM LINE STATE | Line: ', e.line_id, ' | Facility: ', e.facility, '\n',
    'Drug Product: ', e.drug_product, ' | Batch ID: ', e.batch_id, '\n',
    'Batch Value USD: ', CAST(ROUND(e.batch_value_usd, 0) AS STRING),
    ' | SLA Downtime Cost/Hr USD: ', CAST(ROUND(e.sla_downtime_cost_per_hr, 0) AS STRING),
    ' | Spare Spindles: ', CAST(e.spare_spindle_stock AS STRING),
    ' | QA On-Call: ', e.qa_engineer_on_call, '\n',
    'TELEMETRY WINDOW (10s): Air=', CAST(ROUND(e.avg_air_temp_k, 2) AS STRING),
    'K | Process=', CAST(ROUND(e.avg_process_temp_k, 2) AS STRING),
    'K | Delta=', CAST(ROUND(e.avg_thermal_delta_k, 2) AS STRING),
    'K | RPM=', CAST(ROUND(e.avg_rotational_speed_rpm, 0) AS STRING),
    ' | Torque=', CAST(ROUND(e.avg_torque_nm, 2) AS STRING),
    'Nm | Wear=', CAST(e.max_tool_wear_min AS STRING),
    'min | Power=', CAST(ROUND(e.avg_mechanical_power_w, 1) AS STRING), 'W\n',
    'ML_DETECT_ANOMALIES Flag: ', CAST(e.anomaly_detected AS STRING),
    ' | Sensor Failure Label: ', CAST(e.any_failure_label AS STRING),
    ' | Observed Failure Mode: ', e.observed_failure_mode
  ),
  e.request_id
)) AS r(agent_status, response);
```

*(Note: The full deployed modular pipeline also defines `CREATE MODEL IF NOT EXISTS llm_textgen_model` and `CREATE AGENT IF NOT EXISTS cleanroom_guard_agent` in [`flink/03_streaming_agent.sql`](flink/03_streaming_agent.sql), plus `cleanroom_telemetry_anomalies` and `cleanroom_guard_audit` across [`flink/01_tables.sql`](flink/01_tables.sql) and [`flink/02_anomalies_and_state.sql`](flink/02_anomalies_and_state.sql).)*

---

### 5. `Paste here your schema`

If the form asks for your **primary output decision schema** (`cleanroom_guard_decisions`), paste the Avro schema below (`schemas/cleanroom_guard_decisions.avsc`). If you want to include the full multi-topic Streamhouse contract, the two input schemas follow right underneath.

#### Primary Lightning Table Output Schema — [`schemas/cleanroom_guard_decisions.avsc`](schemas/cleanroom_guard_decisions.avsc)

```json
{
  "type": "record",
  "name": "CleanroomGuardDecisions",
  "namespace": "com.cleanroomguard.avro",
  "doc": "Real-time AI-driven cleanroom line risk assessments and GMP operational directives (Upsert / Lightning Table ready).",
  "fields": [
    {
      "name": "line_id",
      "type": "string",
      "doc": "Cleanroom fill-finish line primary key"
    },
    {
      "name": "batch_id",
      "type": "string",
      "doc": "Active sterile drug batch identifier"
    },
    {
      "name": "drug_product",
      "type": "string",
      "doc": "Sterile biologic drug product on the line"
    },
    {
      "name": "latest_process_temp_k",
      "type": "double",
      "doc": "Windowed average process temperature in Kelvin"
    },
    {
      "name": "latest_thermal_delta_k",
      "type": "double",
      "doc": "Windowed average thermal differential (process minus air temp) in Kelvin"
    },
    {
      "name": "latest_torque_nm",
      "type": "double",
      "doc": "Windowed average spindle torque in Newton-meters"
    },
    {
      "name": "latest_rpm",
      "type": "int",
      "doc": "Windowed average spindle speed in RPM"
    },
    {
      "name": "latest_tool_wear_min",
      "type": "int",
      "doc": "Latest maximum sterile tool wear in minutes"
    },
    {
      "name": "anomaly_detected",
      "type": "boolean",
      "doc": "True when Flink ML_DETECT_ANOMALIES flags an out-of-bounds thermal or torque excursion"
    },
    {
      "name": "risk_level",
      "type": "string",
      "doc": "Assessed cleanroom line risk level (NOMINAL, ELEVATED, CRITICAL)"
    },
    {
      "name": "recommended_action",
      "type": "string",
      "doc": "Streaming Agent operational directive (CONTINUE, DERATE_RPM_15PCT, HOLD_LINE_QA_INSPECT)"
    },
    {
      "name": "suspected_mode",
      "type": "string",
      "doc": "Suspected failure mode (NONE, HDF, OSF, TWF, PWF)"
    },
    {
      "name": "estimated_savings_usd",
      "type": "double",
      "doc": "Estimated prevented batch loss or unplanned downtime savings in USD"
    },
    {
      "name": "agent_rationale",
      "type": "string",
      "doc": "Streaming Agent explanation grounded in telemetry, ARIMA anomaly bounds, and FDA GMP context"
    },
    {
      "name": "decision_time",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Decision window timestamp in UTC epoch milliseconds"
    }
  ]
}
```

<details>
<summary>Input Stream & Reference Context Avro Schemas (cleanroom_telemetry.avsc & cleanroom_batch_context.avsc)</summary>

#### [`schemas/cleanroom_telemetry.avsc`](schemas/cleanroom_telemetry.avsc)

```json
{
  "type": "record",
  "name": "CleanroomTelemetry",
  "namespace": "com.cleanroomguard.avro",
  "doc": "Sterile fill-finish spindle & cleanroom environmental telemetry mapped from AI4I 2020.",
  "fields": [
    {
      "name": "event_id",
      "type": "string",
      "doc": "Unique telemetry event identifier"
    },
    {
      "name": "line_id",
      "type": "string",
      "doc": "Cleanroom fill-finish line identifier (e.g., FILL-LINE-01)"
    },
    {
      "name": "batch_id",
      "type": "string",
      "doc": "Active sterile drug batch identifier"
    },
    {
      "name": "machine_type",
      "type": "string",
      "doc": "AI4I 2020 machine quality variant (L, M, H)"
    },
    {
      "name": "air_temp_k",
      "type": "double",
      "doc": "Cleanroom ambient air temperature in Kelvin"
    },
    {
      "name": "process_temp_k",
      "type": "double",
      "doc": "Fill-finish drive process temperature in Kelvin"
    },
    {
      "name": "thermal_delta_k",
      "type": "double",
      "doc": "Process minus ambient air temperature differential in Kelvin"
    },
    {
      "name": "rotational_speed_rpm",
      "type": "int",
      "doc": "Rotary fill-finish spindle speed in RPM"
    },
    {
      "name": "torque_nm",
      "type": "double",
      "doc": "Spindle drive torque in Newton-meters"
    },
    {
      "name": "tool_wear_min",
      "type": "int",
      "doc": "Cumulative sterile tool wear in minutes"
    },
    {
      "name": "failure_label",
      "type": "int",
      "doc": "Ground-truth failure indicator (0 = normal, 1 = failure)"
    },
    {
      "name": "failure_mode",
      "type": "string",
      "doc": "Failure classification tag (NONE, HDF, OSF, TWF, PWF, RNF)"
    },
    {
      "name": "event_time",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Telemetry event timestamp in UTC epoch milliseconds"
    }
  ]
}
```

#### [`schemas/cleanroom_batch_context.avsc`](schemas/cleanroom_batch_context.avsc)

```json
{
  "type": "record",
  "name": "CleanroomBatchContext",
  "namespace": "com.cleanroomguard.avro",
  "doc": "Upsert reference context for sterile biologics fill-finish lines and active batches.",
  "fields": [
    {
      "name": "line_id",
      "type": "string",
      "doc": "Cleanroom fill-finish line primary key (e.g., FILL-LINE-01)"
    },
    {
      "name": "facility",
      "type": "string",
      "doc": "Cleanroom manufacturing campus and suite"
    },
    {
      "name": "drug_product",
      "type": "string",
      "doc": "Sterile biologic drug product currently running on the line"
    },
    {
      "name": "batch_id",
      "type": "string",
      "doc": "Active batch lot identifier"
    },
    {
      "name": "batch_value_usd",
      "type": "double",
      "doc": "Financial value of the active drug batch in USD"
    },
    {
      "name": "sla_downtime_cost_per_hr",
      "type": "double",
      "doc": "Unplanned cleanroom line downtime cost per hour in USD"
    },
    {
      "name": "spare_spindle_stock",
      "type": "int",
      "doc": "Count of calibrated sterile spare spindles available on-site"
    },
    {
      "name": "qa_engineer_on_call",
      "type": "string",
      "doc": "Assigned GMP quality assurance engineer on call"
    },
    {
      "name": "updated_at",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Batch context update timestamp in UTC epoch milliseconds"
    }
  ]
}
```

</details>
