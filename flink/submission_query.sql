-- CleanroomGuard AI — Single Combined Stream Processing Query (Hackathon Submission Reference)
-- Combines 10s tumbling window feature engineering, ARIMA ML_DETECT_ANOMALIES over thermal delta
-- and drive torque, LATERAL SNAPSHOT batch context enrichment, and Streaming Agent inference.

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
