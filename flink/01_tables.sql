-- CleanroomGuard AI — Confluent Cloud Flink SQL Source, Enriched State, and Decision Tables
-- Target Environment: ee010-environment / streamhouse-ed9c6ba5-cluster (aws us-east-1)
-- Format: Avro with Confluent Schema Registry ('value.format' = 'avro-registry')
-- Single-bucket distribution keeps telemetry, watermarks, and Lightning queries strictly ordered.

-- 1. Raw telemetry stream (append-only) populated from AI4I 2020 + cleanroom cascades
CREATE TABLE IF NOT EXISTS `cleanroom_telemetry` (
  `event_id` STRING NOT NULL COMMENT 'Unique telemetry event identifier',
  `line_id` STRING NOT NULL COMMENT 'Cleanroom fill-finish line identifier (FILL-LINE-01..05)',
  `batch_id` STRING NOT NULL COMMENT 'Active sterile drug batch identifier',
  `machine_type` STRING NOT NULL COMMENT 'AI4I 2020 machine quality variant (L, M, H)',
  `air_temp_k` DOUBLE NOT NULL COMMENT 'Cleanroom ambient air temperature in Kelvin',
  `process_temp_k` DOUBLE NOT NULL COMMENT 'Fill-finish spindle process temperature in Kelvin',
  `thermal_delta_k` DOUBLE NOT NULL COMMENT 'Process minus ambient air temperature differential in Kelvin',
  `rotational_speed_rpm` INT NOT NULL COMMENT 'Rotary spindle speed in RPM',
  `torque_nm` DOUBLE NOT NULL COMMENT 'Spindle drive torque in Newton-meters',
  `tool_wear_min` INT NOT NULL COMMENT 'Cumulative sterile tool wear in minutes',
  `failure_label` INT NOT NULL COMMENT 'Ground-truth AI4I binary failure indicator (0 or 1)',
  `failure_mode` STRING NOT NULL COMMENT 'AI4I failure mode tag (NONE, HDF, OSF, TWF, PWF, RNF)',
  `event_time` TIMESTAMP(3) NOT NULL COMMENT 'Event timestamp in UTC epoch millis',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.bounded.mode' = 'unbounded',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

-- 2. Reference cleanroom batch context (upsert table keyed by line_id)
CREATE TABLE IF NOT EXISTS `cleanroom_batch_context` (
  `line_id` STRING NOT NULL COMMENT 'Cleanroom fill-finish line primary key',
  `facility` STRING NOT NULL COMMENT 'Cleanroom manufacturing campus and suite',
  `drug_product` STRING NOT NULL COMMENT 'Sterile biologic drug product on the line',
  `batch_id` STRING NOT NULL COMMENT 'Active batch lot identifier',
  `batch_value_usd` DOUBLE NOT NULL COMMENT 'Total financial value of active drug batch in USD',
  `sla_downtime_cost_per_hr` DOUBLE NOT NULL COMMENT 'Unplanned cleanroom downtime cost per hour in USD',
  `spare_spindle_stock` INT NOT NULL COMMENT 'Calibrated sterile spare spindles in stock',
  `qa_engineer_on_call` STRING NOT NULL COMMENT 'On-call GMP quality assurance engineer',
  `updated_at` TIMESTAMP(3) NOT NULL COMMENT 'Context update timestamp in UTC epoch millis',
  PRIMARY KEY (`line_id`) NOT ENFORCED
)
DISTRIBUTED BY (`line_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);

-- 3. Latest Streaming Agent decision per line (Upsert mode — ready for 1-click Lightning Table!)
CREATE TABLE IF NOT EXISTS `cleanroom_guard_decisions` (
  `line_id` STRING NOT NULL COMMENT 'Cleanroom fill-finish line primary key',
  `batch_id` STRING COMMENT 'Active sterile drug batch identifier',
  `drug_product` STRING COMMENT 'Sterile biologic drug product on the line',
  `latest_process_temp_k` DOUBLE COMMENT 'Windowed average process temperature in Kelvin',
  `latest_thermal_delta_k` DOUBLE COMMENT 'Windowed average thermal differential in Kelvin',
  `latest_torque_nm` DOUBLE COMMENT 'Windowed average spindle torque in Nm',
  `latest_rpm` INT COMMENT 'Windowed average spindle rotational speed in RPM',
  `latest_tool_wear_min` INT COMMENT 'Latest maximum sterile tool wear in minutes',
  `anomaly_detected` BOOLEAN COMMENT 'True when Flink ML_DETECT_ANOMALIES flags an excursion',
  `risk_level` STRING COMMENT 'Assessed cleanroom line risk level (NOMINAL, ELEVATED, CRITICAL)',
  `recommended_action` STRING COMMENT 'Agent directive (CONTINUE, DERATE_RPM_15PCT, HOLD_LINE_QA_INSPECT)',
  `suspected_mode` STRING COMMENT 'Suspected failure mode (NONE, HDF, OSF, TWF, PWF)',
  `estimated_savings_usd` DOUBLE COMMENT 'Estimated prevented batch loss or downtime savings in USD',
  `agent_rationale` STRING COMMENT 'Streaming Agent GMP explanation and operational reasoning',
  `decision_time` TIMESTAMP(3) COMMENT 'Decision window timestamp in UTC epoch millis',
  PRIMARY KEY (`line_id`) NOT ENFORCED
)
DISTRIBUTED BY (`line_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.fields-include' = 'all',
  'value.format' = 'avro-registry'
);

-- 4. Full append-only incident & decision audit log (for Tableflow / Iceberg & Stream Lineage)
CREATE TABLE IF NOT EXISTS `cleanroom_guard_audit` (
  `decision_id` STRING COMMENT 'Unique line + window audit decision identifier',
  `line_id` STRING COMMENT 'Cleanroom fill-finish line identifier',
  `batch_id` STRING COMMENT 'Active sterile drug batch identifier',
  `drug_product` STRING COMMENT 'Sterile biologic drug product on the line',
  `latest_process_temp_k` DOUBLE COMMENT 'Windowed average process temperature in Kelvin',
  `latest_thermal_delta_k` DOUBLE COMMENT 'Windowed average thermal differential in Kelvin',
  `latest_torque_nm` DOUBLE COMMENT 'Windowed average spindle torque in Nm',
  `latest_rpm` INT COMMENT 'Windowed average spindle rotational speed in RPM',
  `latest_tool_wear_min` INT COMMENT 'Latest maximum sterile tool wear in minutes',
  `anomaly_detected` BOOLEAN COMMENT 'True when Flink ML_DETECT_ANOMALIES flags an excursion',
  `risk_level` STRING COMMENT 'Assessed cleanroom line risk level (NOMINAL, ELEVATED, CRITICAL)',
  `recommended_action` STRING COMMENT 'Agent directive (CONTINUE, DERATE_RPM_15PCT, HOLD_LINE_QA_INSPECT)',
  `suspected_mode` STRING COMMENT 'Suspected failure mode (NONE, HDF, OSF, TWF, PWF)',
  `estimated_savings_usd` DOUBLE COMMENT 'Estimated prevented batch loss or downtime savings in USD',
  `agent_rationale` STRING COMMENT 'Streaming Agent GMP explanation and operational reasoning',
  `decision_time` TIMESTAMP(3) COMMENT 'Decision window timestamp in UTC epoch millis',
  `agent_status` STRING COMMENT 'AI_RUN_AGENT execution status',
  `raw_response` STRING COMMENT 'Unparsed raw text response from cleanroom_guard_agent',
  WATERMARK FOR `decision_time` AS `decision_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
