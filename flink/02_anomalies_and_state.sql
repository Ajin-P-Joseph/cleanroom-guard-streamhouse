-- CleanroomGuard AI — Continuous Feature Engineering & ARIMA Anomaly Detection
-- Computes 10-second tumbling telemetry windows per fill-finish line, mechanical power (W),
-- and Confluent Cloud Flink built-in ML_DETECT_ANOMALIES over thermal delta and drive torque.

CREATE TABLE IF NOT EXISTS `cleanroom_telemetry_anomalies` (
  `line_id` STRING COMMENT 'Cleanroom fill-finish line identifier',
  `batch_id` STRING COMMENT 'Active sterile drug batch identifier',
  `machine_type` STRING COMMENT 'AI4I 2020 machine quality variant (L, M, H)',
  `window_start` TIMESTAMP(3) COMMENT '10s tumble window start',
  `window_end` TIMESTAMP(3) COMMENT '10s tumble window end',
  `window_time` TIMESTAMP(3) COMMENT '10s tumble window rowtime',
  `avg_air_temp_k` DOUBLE COMMENT 'Window average cleanroom ambient temperature in Kelvin',
  `avg_process_temp_k` DOUBLE COMMENT 'Window average spindle process temperature in Kelvin',
  `avg_thermal_delta_k` DOUBLE COMMENT 'Window average thermal delta (process - air) in Kelvin',
  `avg_rotational_speed_rpm` DOUBLE COMMENT 'Window average spindle speed in RPM',
  `avg_torque_nm` DOUBLE COMMENT 'Window average drive torque in Nm',
  `max_tool_wear_min` INT COMMENT 'Window peak sterile tool wear in minutes',
  `avg_mechanical_power_w` DOUBLE COMMENT 'Window average mechanical power (torque * rpm * 0.10472) in Watts',
  `any_failure_label` INT COMMENT '1 if any telemetry event in the window flagged a sensor failure',
  `observed_failure_mode` STRING COMMENT 'Observed AI4I failure tag in the window (NONE, HDF, OSF, TWF, PWF, RNF)',
  `event_count` BIGINT COMMENT 'Telemetry events aggregated in this window',
  `temp_anomaly_detected` BOOLEAN COMMENT 'True when ARIMA ML_DETECT_ANOMALIES flags a thermal delta excursion',
  `torque_anomaly_detected` BOOLEAN COMMENT 'True when ARIMA ML_DETECT_ANOMALIES flags an upward torque spike',
  `anomaly_detected` BOOLEAN COMMENT 'Combined thermal or torque ML anomaly signal',
  `thermal_delta_forecast_k` DOUBLE COMMENT 'ARIMA expected thermal delta in Kelvin',
  `thermal_delta_lower_bound_k` DOUBLE COMMENT 'ARIMA lower confidence bound for thermal delta in Kelvin',
  `torque_forecast_nm` DOUBLE COMMENT 'ARIMA expected torque in Nm',
  `torque_upper_bound_nm` DOUBLE COMMENT 'ARIMA upper confidence bound for torque in Nm',
  WATERMARK FOR `window_time` AS `window_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

INSERT INTO `cleanroom_telemetry_anomalies`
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
    ) AS observed_failure_mode,
    COUNT(*) AS event_count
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
)
SELECT
  line_id,
  batch_id,
  machine_type,
  window_start,
  window_end,
  window_time,
  avg_air_temp_k,
  avg_process_temp_k,
  avg_thermal_delta_k,
  avg_rotational_speed_rpm,
  avg_torque_nm,
  max_tool_wear_min,
  avg_mechanical_power_w,
  any_failure_label,
  observed_failure_mode,
  event_count,
  CASE
    WHEN thermal_anomaly_result.is_anomaly = TRUE
      AND (
        thermal_anomaly_result.actual_value < thermal_anomaly_result.lower_bound
        OR thermal_anomaly_result.actual_value > thermal_anomaly_result.upper_bound
      )
    THEN TRUE
    ELSE FALSE
  END AS temp_anomaly_detected,
  CASE
    WHEN torque_anomaly_result.is_anomaly = TRUE
      AND torque_anomaly_result.actual_value > torque_anomaly_result.upper_bound
    THEN TRUE
    ELSE FALSE
  END AS torque_anomaly_detected,
  CASE
    WHEN (
      thermal_anomaly_result.is_anomaly = TRUE
      AND (
        thermal_anomaly_result.actual_value < thermal_anomaly_result.lower_bound
        OR thermal_anomaly_result.actual_value > thermal_anomaly_result.upper_bound
      )
    ) OR (
      torque_anomaly_result.is_anomaly = TRUE
      AND torque_anomaly_result.actual_value > torque_anomaly_result.upper_bound
    )
    THEN TRUE
    ELSE FALSE
  END AS anomaly_detected,
  thermal_anomaly_result.forecast_value AS thermal_delta_forecast_k,
  thermal_anomaly_result.lower_bound AS thermal_delta_lower_bound_k,
  torque_anomaly_result.forecast_value AS torque_forecast_nm,
  torque_anomaly_result.upper_bound AS torque_upper_bound_nm
FROM anomaly;
