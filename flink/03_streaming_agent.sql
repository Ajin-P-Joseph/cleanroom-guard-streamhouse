-- CleanroomGuard AI — Confluent Managed Model, Streaming Agent, Audit Log, and Decisions Upsert
-- Requires: flink/01_tables.sql and flink/02_anomalies_and_state.sql deployed first.

-- 1. Confluent Managed Inference model (idempotent — safe if llm_textgen_model already exists)
CREATE MODEL IF NOT EXISTS `llm_textgen_model`
INPUT (`prompt` STRING)
OUTPUT (`response` STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.params.max_tokens' = '1024'
);

-- 2. Streaming Agent for Pharma & Biologics Cleanroom Fill-Finish Safety (FDA 21 CFR Part 211)
CREATE AGENT IF NOT EXISTS `cleanroom_guard_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — respond with exactly these 5 labeled lines in this order. Plain text only, no markdown, no bold, no extra lines.

RISK_LEVEL: [NOMINAL | ELEVATED | CRITICAL]
ACTION: [CONTINUE | DERATE_RPM_15PCT | HOLD_LINE_QA_INSPECT]
SUSPECTED_MODE: [NONE | HDF | OSF | TWF | PWF]
SAVINGS_USD: [numeric USD amount without commas or dollar sign, e.g. 0 or 250000]
RATIONALE: [1-2 concise sentences referencing exact telemetry readings, batch value at risk, and FDA 21 CFR GMP cleanroom safety]

Example NOMINAL output:
RISK_LEVEL: NOMINAL
ACTION: CONTINUE
SUSPECTED_MODE: NONE
SAVINGS_USD: 0
RATIONALE: Sterile fill-finish thermal differential (10.1 K) and drive torque (41.2 Nm) remain within ARIMA bounds with zero anomaly flags. Active biologic batch remains compliant for uninterrupted aseptic filling.

Example CRITICAL output:
RISK_LEVEL: CRITICAL
ACTION: HOLD_LINE_QA_INSPECT
SUSPECTED_MODE: HDF
SAVINGS_USD: 3200000
RATIONALE: ML_DETECT_ANOMALIES flagged a thermal dissipation collapse (delta 7.8 K below 8.6 K GMP margin) risking drive overheat and ISO-5 cleanroom particulate excursion on mRNA-Vax-118. Holding the line for immediate QA inspection protects the $3.2M batch from FDA 21 CFR quarantine.

---

You are CleanroomGuard AI, the real-time GMP Reliability & Sterile Fill-Finish Supervisor for biologics aseptic filling lines.

DECISION RULES (evaluate strictly in priority order):
1. CRITICAL -> HOLD_LINE_QA_INSPECT: Trigger when anomaly_detected is true OR failure_label=1 OR thermal_delta_k < 8.6 OR torque_nm >= 60.0 OR mechanical_power_w > 9000 OR tool_wear_min >= 220. Identify the dominant AI4I failure mode:
   - HDF (Heat Dissipation Failure): thermal_delta_k < 8.6 K with low RPM (< 1380) or thermal anomaly.
   - OSF (Overstrain Failure): high torque (> 56 Nm) combined with elevated tool wear (> 190 min) or torque anomaly.
   - TWF (Tool Wear Failure): sterile spindle tool wear >= 200 min.
   - PWF (Power Failure): mechanical power < 3500 W or > 9000 W.
   Set SAVINGS_USD to the protected batch_value_usd when preventing batch quarantine, or 2x sla_downtime_cost_per_hr when mitigating an unplanned line stop.
2. ELEVATED -> DERATE_RPM_15PCT: Trigger when no critical failure is active yet, but tool_wear_min >= 180 OR thermal_delta_k is between 8.6 and 9.1 OR torque_nm >= 52.0. Set SAVINGS_USD to sla_downtime_cost_per_hr.
3. NOMINAL -> CONTINUE: All parameters inside normal cleanroom operating window. Set SUSPECTED_MODE: NONE and SAVINGS_USD: 0.'
WITH (
  'max_iterations' = '5',
  'handle_exception' = 'continue'
);

-- 3. Continuous Streaming Agent execution into the append-only audit log
-- Enriches the append anomaly stream with the latest batch context snapshot via LATERAL SNAPSHOT,
-- invokes AI_RUN_AGENT once per actionable window (or every 20s heartbeat), and parses structured lines.
INSERT INTO `cleanroom_guard_audit`
WITH actionable_windows AS (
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
    a.window_end,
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
    a.anomaly_detected,
    a.temp_anomaly_detected,
    a.torque_anomaly_detected,
    CONCAT(a.line_id, '-', DATE_FORMAT(a.window_time, 'yyyyMMddHHmmss')) AS decision_id
  FROM `cleanroom_telemetry_anomalies` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ AS a
  LEFT JOIN LATERAL SNAPSHOT(
    input => TABLE `cleanroom_batch_context`,
    on_time => DESCRIPTOR($rowtime),
    load_completed_idle_timeout => INTERVAL '10' SECOND
  ) AS b
    ON a.line_id = b.line_id
  WHERE a.anomaly_detected = TRUE
     OR a.any_failure_label = 1
     OR a.avg_thermal_delta_k < 8.8
     OR a.max_tool_wear_min >= 180
     OR EXTRACT(SECOND FROM a.window_end) IN (0, 20, 40)
)
SELECT
  e.decision_id,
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
    CASE
      WHEN e.anomaly_detected = TRUE OR e.any_failure_label = 1 THEN 'CRITICAL'
      WHEN e.max_tool_wear_min >= 180 OR e.avg_thermal_delta_k < 8.8 THEN 'ELEVATED'
      ELSE 'NOMINAL'
    END
  ) AS risk_level,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}ACTION:\*{0,2}\s*([A-Z0-9_]+)', 1)), ''),
    CASE
      WHEN e.anomaly_detected = TRUE OR e.any_failure_label = 1 THEN 'HOLD_LINE_QA_INSPECT'
      WHEN e.max_tool_wear_min >= 180 OR e.avg_thermal_delta_k < 8.8 THEN 'DERATE_RPM_15PCT'
      ELSE 'CONTINUE'
    END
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
    CASE
      WHEN e.anomaly_detected = TRUE OR e.any_failure_label = 1 THEN e.batch_value_usd
      WHEN e.max_tool_wear_min >= 180 OR e.avg_thermal_delta_k < 8.8 THEN e.sla_downtime_cost_per_hr
      ELSE 0.0
    END
  ) AS estimated_savings_usd,
  COALESCE(
    NULLIF(TRIM(REGEXP_EXTRACT(CAST(r.response AS STRING), '\*{0,2}RATIONALE:\*{0,2}\s*([\s\S]+?)$', 1)), ''),
    CONCAT(
      'Evaluated ', e.line_id, ' (', e.drug_product, '): thermal_delta=',
      CAST(ROUND(e.avg_thermal_delta_k, 2) AS STRING), 'K, torque=',
      CAST(ROUND(e.avg_torque_nm, 2) AS STRING), 'Nm, wear=',
      CAST(e.max_tool_wear_min AS STRING), 'min.'
    )
  ) AS agent_rationale,
  e.window_time AS decision_time,
  CAST(r.agent_status AS STRING) AS agent_status,
  CAST(r.response AS STRING) AS raw_response
FROM actionable_windows AS e,
LATERAL TABLE(AI_RUN_AGENT(
  'cleanroom_guard_agent',
  CONCAT(
    'CLEANROOM LINE STATE | Line: ', e.line_id, ' | Facility: ', e.facility, '\n',
    'Drug Product: ', e.drug_product, ' | Batch ID: ', e.batch_id, '\n',
    'Batch Value USD: ', CAST(ROUND(e.batch_value_usd, 0) AS STRING),
    ' | SLA Downtime Cost/Hr USD: ', CAST(ROUND(e.sla_downtime_cost_per_hr, 0) AS STRING),
    ' | Spare Spindles: ', CAST(e.spare_spindle_stock AS STRING),
    ' | QA On-Call: ', e.qa_engineer_on_call, '\n',
    'TELEMETRY WINDOW (10s):\n',
    '  Machine Tier: ', e.machine_type,
    ' | Air Temp K: ', CAST(ROUND(e.avg_air_temp_k, 2) AS STRING),
    ' | Process Temp K: ', CAST(ROUND(e.avg_process_temp_k, 2) AS STRING),
    ' | Thermal Delta K: ', CAST(ROUND(e.avg_thermal_delta_k, 2) AS STRING), '\n',
    '  Rotational Speed RPM: ', CAST(ROUND(e.avg_rotational_speed_rpm, 0) AS STRING),
    ' | Torque Nm: ', CAST(ROUND(e.avg_torque_nm, 2) AS STRING),
    ' | Tool Wear Min: ', CAST(e.max_tool_wear_min AS STRING),
    ' | Mechanical Power W: ', CAST(ROUND(e.avg_mechanical_power_w, 1) AS STRING), '\n',
    'ANOMALY & FAILURE SIGNALS:\n',
    '  ML_DETECT_ANOMALIES Flag: ', CAST(e.anomaly_detected AS STRING),
    ' (Thermal Anomaly: ', CAST(e.temp_anomaly_detected AS STRING),
    ', Torque Anomaly: ', CAST(e.torque_anomaly_detected AS STRING), ')\n',
    '  Sensor Failure Label: ', CAST(e.any_failure_label AS STRING),
    ' | Observed Failure Mode: ', e.observed_failure_mode
  ),
  e.decision_id
)) AS r(agent_status, response);

-- 4. Project latest decision per line_id into the Lightning-ready upsert table
INSERT INTO `cleanroom_guard_decisions`
SELECT
  line_id,
  batch_id,
  drug_product,
  latest_process_temp_k,
  latest_thermal_delta_k,
  latest_torque_nm,
  latest_rpm,
  latest_tool_wear_min,
  anomaly_detected,
  risk_level,
  recommended_action,
  suspected_mode,
  estimated_savings_usd,
  agent_rationale,
  decision_time
FROM `cleanroom_guard_audit` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */;
