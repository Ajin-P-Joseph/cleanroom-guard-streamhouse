"""CleanroomGuard AI streaming producer (AI4I 2020 -> Confluent Kafka + Avro Schema Registry).

Seeds `cleanroom_batch_context` (5 sterile fill-finish lines `FILL-LINE-01`..`FILL-LINE-05`)
and replays real-world AI4I 2020 Predictive Maintenance telemetry into `cleanroom_telemetry`.

Supports:
  - `--mode baseline|hdf-cascade|osf-cascade|twf-cascade|demo-cycle`
  - `--rate <events_per_sec>`
  - `--limit <max_events>`
  - `--dry-run` (prints JSON events locally without Confluent credentials)

Usage:
  uv run python -m producer.stream_telemetry --dry-run --limit 5
  uv run python -m producer.stream_telemetry --mode demo-cycle --rate 2.5
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import sys
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

logger = logging.getLogger("cleanroom_producer")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CSV_PATH = PROJECT_ROOT / "data" / "ai4i2020.csv"
FALLBACK_SAMPLE_CSV_PATH = PROJECT_ROOT / "data" / "sample_ai4i2020.csv"
SCHEMAS_DIR = PROJECT_ROOT / "schemas"

TELEMETRY_TOPIC = "cleanroom_telemetry"
BATCH_CONTEXT_TOPIC = "cleanroom_batch_context"

VALID_MODES = ("baseline", "hdf-cascade", "osf-cascade", "twf-cascade", "demo-cycle")
MODE_ALIASES = {
    "baseline": "baseline",
    "normal": "baseline",
    "hdf": "hdf-cascade",
    "hdf-cascade": "hdf-cascade",
    "hdf_excursion": "hdf-cascade",
    "osf": "osf-cascade",
    "osf-cascade": "osf-cascade",
    "osf_overstrain": "osf-cascade",
    "twf": "twf-cascade",
    "twf-cascade": "twf-cascade",
    "twf_wear": "twf-cascade",
    "demo": "demo-cycle",
    "demo-cycle": "demo-cycle",
    "cycle": "demo-cycle",
}

CLEANROOM_LINES: list[dict[str, Any]] = [
    {
        "line_id": "FILL-LINE-01",
        "facility": "RTP Sterile Biologics Campus - Suite A",
        "drug_product": "mAb-Oncology-402 (Sterile Vial 20mL)",
        "batch_id": "BATCH-2026-F01",
        "batch_value_usd": 2450000.0,
        "sla_downtime_cost_per_hr": 28000.0,
        "spare_spindle_stock": 3,
        "qa_engineer_on_call": "Dr. Elena Rostova",
        "machine_type": "H",
    },
    {
        "line_id": "FILL-LINE-02",
        "facility": "RTP Sterile Biologics Campus - Suite A",
        "drug_product": "mRNA-Vax-118 (Lipid Nanoparticle Fill)",
        "batch_id": "BATCH-2026-F02",
        "batch_value_usd": 3200000.0,
        "sla_downtime_cost_per_hr": 35000.0,
        "spare_spindle_stock": 1,
        "qa_engineer_on_call": "Marcus Vance",
        "machine_type": "M",
    },
    {
        "line_id": "FILL-LINE-03",
        "facility": "RTP Sterile Biologics Campus - Suite B",
        "drug_product": "GLP1-Peptide-905 (Pre-Filled Syringe)",
        "batch_id": "BATCH-2026-F03",
        "batch_value_usd": 1850000.0,
        "sla_downtime_cost_per_hr": 22000.0,
        "spare_spindle_stock": 4,
        "qa_engineer_on_call": "Priya Nair",
        "machine_type": "L",
    },
    {
        "line_id": "FILL-LINE-04",
        "facility": "RTP Sterile Biologics Campus - Suite B",
        "drug_product": "ADC-Bioconjugate-310 (Lyophilized Vial)",
        "batch_id": "BATCH-2026-F04",
        "batch_value_usd": 2900000.0,
        "sla_downtime_cost_per_hr": 31000.0,
        "spare_spindle_stock": 2,
        "qa_engineer_on_call": "David Chen",
        "machine_type": "L",
    },
    {
        "line_id": "FILL-LINE-05",
        "facility": "RTP Sterile Biologics Campus - Suite C",
        "drug_product": "CellTherapy-Cryo-77 (Isolator Bag Fill)",
        "batch_id": "BATCH-2026-F05",
        "batch_value_usd": 1600000.0,
        "sla_downtime_cost_per_hr": 24000.0,
        "spare_spindle_stock": 2,
        "qa_engineer_on_call": "Sofia Lindqvist",
        "machine_type": "M",
    },
]

LINE_BY_ID: dict[str, dict[str, Any]] = {line["line_id"]: line for line in CLEANROOM_LINES}

# Fallback Avro schemas used ONLY if schemas/*.avsc aren't created yet AND Schema Registry
# doesn't already have the subjects registered by Flink SQL.
FALLBACK_TELEMETRY_AVRO: dict[str, Any] = {
    "type": "record",
    "name": "CleanroomTelemetry",
    "namespace": "com.cleanroomguard.avro",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "line_id", "type": "string"},
        {"name": "batch_id", "type": "string"},
        {"name": "machine_type", "type": "string"},
        {"name": "air_temp_k", "type": "double"},
        {"name": "process_temp_k", "type": "double"},
        {"name": "thermal_delta_k", "type": "double"},
        {"name": "rotational_speed_rpm", "type": "int"},
        {"name": "torque_nm", "type": "double"},
        {"name": "tool_wear_min", "type": "int"},
        {"name": "failure_label", "type": "int"},
        {"name": "failure_mode", "type": "string"},
        {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    ],
}

FALLBACK_BATCH_CONTEXT_AVRO: dict[str, Any] = {
    "type": "record",
    "name": "CleanroomBatchContext",
    "namespace": "com.cleanroomguard.avro",
    "fields": [
        {"name": "line_id", "type": "string"},
        {"name": "facility", "type": "string"},
        {"name": "drug_product", "type": "string"},
        {"name": "batch_id", "type": "string"},
        {"name": "batch_value_usd", "type": "double"},
        {"name": "sla_downtime_cost_per_hr", "type": "double"},
        {"name": "spare_spindle_stock", "type": "int"},
        {"name": "qa_engineer_on_call", "type": "string"},
        {"name": "updated_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    ],
}


def now_millis() -> int:
    """Return current UTC epoch timestamp in milliseconds."""
    return int(time.time() * 1000)


def normalize_mode(mode: str | None) -> str:
    """Normalize CLI or UI mode names into canonical producer modes."""
    if not mode:
        return "baseline"
    key = mode.strip().lower()
    if key not in MODE_ALIASES:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of {VALID_MODES}")
    return MODE_ALIASES[key]


def strip_bootstrap_scheme(bootstrap: str) -> str:
    """confluent-kafka expects host:port; strip SASL_SSL:// if present."""
    return bootstrap.split("://", 1)[-1].strip() if "://" in bootstrap else bootstrap.strip()


def has_confluent_kafka_creds(env: Mapping[str, str] | None = None) -> bool:
    """Return True when Kafka and Schema Registry credentials are populated."""
    source = env if env is not None else os.environ
    required = (
        "CONFLUENT_BOOTSTRAP_SERVERS",
        "CONFLUENT_KAFKA_API_KEY",
        "CONFLUENT_KAFKA_API_SECRET",
        "CONFLUENT_SR_URL",
        "CONFLUENT_SR_API_KEY",
        "CONFLUENT_SR_API_SECRET",
    )
    return all(bool(source.get(k, "").strip()) for k in required)


def _derive_failure_mode(raw: dict[str, str]) -> str:
    for mode in ("HDF", "OSF", "TWF", "PWF", "RNF"):
        if int(raw.get(mode, 0) or 0) == 1:
            return mode
    return "NONE"


def load_ai4i_dataset(csv_path: Path | None = None) -> dict[str, list[dict[str, Any]]]:
    """Load AI4I 2020 CSV rows into categorized buckets (`normal`, `HDF`, `OSF`, `TWF`, `PWF`, `RNF`)."""
    target = csv_path
    if target is None:
        target = DEFAULT_CSV_PATH if DEFAULT_CSV_PATH.exists() else FALLBACK_SAMPLE_CSV_PATH

    if not target.exists():
        raise FileNotFoundError(
            f"AI4I 2020 dataset not found at {target}. Run `uv run python data/fetch_dataset.py`."
        )

    buckets: dict[str, list[dict[str, Any]]] = {
        "all": [],
        "normal": [],
        "HDF": [],
        "OSF": [],
        "TWF": [],
        "PWF": [],
        "RNF": [],
    }

    with target.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for raw in reader:
            air_temp = float(raw["Air temperature [K]"])
            proc_temp = float(raw["Process temperature [K]"])
            failure_label = int(raw["Machine failure"])
            failure_mode = _derive_failure_mode(raw)
            parsed = {
                "udi": int(raw["UDI"]),
                "product_id": raw["Product ID"],
                "machine_type": raw["Type"].strip() or "M",
                "air_temp_k": round(air_temp, 2),
                "process_temp_k": round(proc_temp, 2),
                "thermal_delta_k": round(proc_temp - air_temp, 3),
                "rotational_speed_rpm": int(raw["Rotational speed [rpm]"]),
                "torque_nm": round(float(raw["Torque [Nm]"]), 2),
                "tool_wear_min": int(raw["Tool wear [min]"]),
                "failure_label": failure_label,
                "failure_mode": failure_mode,
            }
            buckets["all"].append(parsed)
            if failure_label == 0 and failure_mode == "NONE":
                buckets["normal"].append(parsed)
            elif failure_mode in buckets:
                buckets[failure_mode].append(parsed)

    # Fallback safety if a tiny custom sample CSV lacks a specific failure bucket
    for mode in ("HDF", "OSF", "TWF", "PWF", "RNF"):
        if not buckets[mode]:
            buckets[mode] = buckets["normal"][:5] or buckets["all"][:5]

    if not buckets["normal"]:
        buckets["normal"] = buckets["all"]

    return buckets


def build_batch_context_records(updated_at_ms: int | None = None) -> list[dict[str, Any]]:
    """Build the 5 cleanroom fill-finish line metadata records for `cleanroom_batch_context`."""
    ts = updated_at_ms if updated_at_ms is not None else now_millis()
    return [
        {
            "line_id": line["line_id"],
            "facility": line["facility"],
            "drug_product": line["drug_product"],
            "batch_id": line["batch_id"],
            "batch_value_usd": float(line["batch_value_usd"]),
            "sla_downtime_cost_per_hr": float(line["sla_downtime_cost_per_hr"]),
            "spare_spindle_stock": int(line["spare_spindle_stock"]),
            "qa_engineer_on_call": line["qa_engineer_on_call"],
            "updated_at": int(ts),
        }
        for line in CLEANROOM_LINES
    ]


def build_telemetry_event(
    row: Mapping[str, Any],
    line_cfg: Mapping[str, Any],
    seq: int,
    event_time_ms: int | None = None,
    cascade_step: int | None = None,
    cascade_mode: str | None = None,
) -> dict[str, Any]:
    """Map an AI4I 2020 row onto a cleanroom fill-finish telemetry Avro payload."""
    ts = event_time_ms if event_time_ms is not None else now_millis()
    air_temp = float(row["air_temp_k"])
    proc_temp = float(row["process_temp_k"])
    rpm = int(row["rotational_speed_rpm"])
    torque = float(row["torque_nm"])
    wear = int(row["tool_wear_min"])
    failure_label = int(row["failure_label"])
    failure_mode = str(row["failure_mode"])

    # Amplify subtle cascade progression while remaining faithful to AI4I 2020 physics
    if cascade_mode == "HDF" and cascade_step is not None:
        ramp = min(cascade_step * 0.35, 1.8)
        air_temp = round(max(air_temp, 301.2) + ramp, 2)
        proc_temp = round(max(proc_temp, 309.8) + ramp * 0.25, 2)
        rpm = min(rpm, 1365)
        failure_label = 1
        failure_mode = "HDF"
    elif cascade_mode == "OSF" and cascade_step is not None:
        ramp = min(cascade_step * 1.4, 8.5)
        torque = round(max(torque, 58.0) + ramp, 2)
        wear = max(wear, 205 + min(cascade_step * 4, 30))
        rpm = min(rpm, 1340)
        failure_label = 1
        failure_mode = "OSF"
    elif cascade_mode == "TWF" and cascade_step is not None:
        wear = max(wear, 212 + min(cascade_step * 5, 35))
        failure_label = 1
        failure_mode = "TWF"

    thermal_delta = round(proc_temp - air_temp, 3)

    return {
        "event_id": f"EVT-{seq:06d}-{line_cfg['line_id']}",
        "line_id": str(line_cfg["line_id"]),
        "batch_id": str(line_cfg["batch_id"]),
        "machine_type": str(line_cfg.get("machine_type") or row["machine_type"]),
        "air_temp_k": float(air_temp),
        "process_temp_k": float(proc_temp),
        "thermal_delta_k": float(thermal_delta),
        "rotational_speed_rpm": int(rpm),
        "torque_nm": float(torque),
        "tool_wear_min": int(wear),
        "failure_label": int(failure_label),
        "failure_mode": failure_mode,
        "event_time": int(ts),
    }


class TelemetryStreamGenerator:
    """Stateful round-robin AI4I 2020 telemetry generator across FILL-LINE-01..05."""

    def __init__(self, csv_path: Path | None = None, mode: str = "baseline") -> None:
        self.buckets = load_ai4i_dataset(csv_path)
        self.mode = normalize_mode(mode)
        self.seq = 0
        self.mode_step = 0
        self._cursors: dict[str, int] = {k: 0 for k in self.buckets}

    def set_mode(self, mode: str) -> None:
        normalized = normalize_mode(mode)
        if normalized != self.mode:
            self.mode = normalized
            self.mode_step = 0

    def _next_row(self, bucket: str) -> dict[str, Any]:
        rows = self.buckets[bucket]
        idx = self._cursors[bucket] % len(rows)
        self._cursors[bucket] += 1
        return rows[idx]

    def _active_cascade(self) -> tuple[str | None, str | None, int]:
        """Return (target_line_id, failure_bucket, cascade_step) for current step."""
        if self.mode == "hdf-cascade":
            return "FILL-LINE-02", "HDF", self.mode_step // len(CLEANROOM_LINES)
        if self.mode == "osf-cascade":
            return "FILL-LINE-04", "OSF", self.mode_step // len(CLEANROOM_LINES)
        if self.mode == "twf-cascade":
            return "FILL-LINE-03", "TWF", self.mode_step // len(CLEANROOM_LINES)
        if self.mode == "demo-cycle":
            # 180-event cycle: 75 baseline -> 40 HDF on line 02 -> 40 OSF on line 04 -> 25 recovery
            pos = self.mode_step % 180
            if 75 <= pos < 115:
                return "FILL-LINE-02", "HDF", (pos - 75) // len(CLEANROOM_LINES)
            if 115 <= pos < 155:
                return "FILL-LINE-04", "OSF", (pos - 115) // len(CLEANROOM_LINES)
        return None, None, 0

    def next_event(self, event_time_ms: int | None = None) -> dict[str, Any]:
        self.seq += 1
        line_cfg = CLEANROOM_LINES[(self.seq - 1) % len(CLEANROOM_LINES)]
        target_line, cascade_mode, cascade_step = self._active_cascade()

        if target_line == line_cfg["line_id"] and cascade_mode is not None:
            row = self._next_row(cascade_mode)
            event = build_telemetry_event(
                row=row,
                line_cfg=line_cfg,
                seq=self.seq,
                event_time_ms=event_time_ms,
                cascade_step=cascade_step,
                cascade_mode=cascade_mode,
            )
        else:
            row = self._next_row("normal")
            event = build_telemetry_event(
                row=row,
                line_cfg=line_cfg,
                seq=self.seq,
                event_time_ms=event_time_ms,
            )

        self.mode_step += 1
        return event

    def iter_events(self, limit: int = 0) -> Iterator[dict[str, Any]]:
        count = 0
        while limit <= 0 or count < limit:
            yield self.next_event()
            count += 1


def _load_schema_str(filename: str, fallback: dict[str, Any]) -> str:
    path = SCHEMAS_DIR / filename
    if path.exists():
        return path.read_text(encoding="utf-8")
    return json.dumps(fallback)


def _ensure_topics_exist(conf: dict[str, str], topics: list[str]) -> None:
    """Create Kafka topics if they do not exist yet (no-op if already created by Flink)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(conf)
    existing = admin.list_topics(timeout=10).topics
    missing = [t for t in topics if t not in existing]
    if not missing:
        return
    new_topics = [NewTopic(t, num_partitions=1, replication_factor=3) for t in missing]
    futures = admin.create_topics(new_topics)
    for topic, future in futures.items():
        try:
            future.result(timeout=15)
            logger.info("Created Kafka topic %s", topic)
        except Exception as exc:
            # Topic may already exist due to race or cluster defaults; log and continue.
            logger.debug("Topic creation notice for %s: %s", topic, exc)


class ConfluentCleanroomProducer:
    """Publishes Avro-encoded cleanroom batch context and telemetry to Confluent Cloud."""

    def __init__(self, env: Mapping[str, str] | None = None) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        source = env if env is not None else os.environ
        if not has_confluent_kafka_creds(source):
            raise RuntimeError(
                "Missing Confluent Kafka or Schema Registry credentials. "
                "Populate .env (or run `uv run python -m producer.import_workshop_env`) or pass --dry-run."
            )

        self._MessageField = MessageField
        self._SerializationContext = SerializationContext

        kafka_conf = {
            "bootstrap.servers": strip_bootstrap_scheme(source["CONFLUENT_BOOTSTRAP_SERVERS"]),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": source["CONFLUENT_KAFKA_API_KEY"].strip(),
            "sasl.password": source["CONFLUENT_KAFKA_API_SECRET"].strip(),
        }
        _ensure_topics_exist(kafka_conf, [TELEMETRY_TOPIC, BATCH_CONTEXT_TOPIC])

        self.producer = Producer(kafka_conf)
        self.sr_client = SchemaRegistryClient(
            {
                "url": source["CONFLUENT_SR_URL"].strip(),
                "basic.auth.user.info": (
                    f"{source['CONFLUENT_SR_API_KEY'].strip()}:"
                    f"{source['CONFLUENT_SR_API_SECRET'].strip()}"
                ),
            }
        )

        # Prefer Flink-registered schemas (`use.latest.version=True`), falling back to local .avsc.
        self._latest_serializer = AvroSerializer(
            self.sr_client,
            schema_str=None,
            conf={"auto.register.schemas": False, "use.latest.version": True},
        )

        self._telemetry_value_serializer = self._resolve_value_serializer(
            AvroSerializer,
            SchemaRegistryError,
            f"{TELEMETRY_TOPIC}-value",
            "cleanroom_telemetry.avsc",
            FALLBACK_TELEMETRY_AVRO,
        )
        self._context_value_serializer = self._resolve_value_serializer(
            AvroSerializer,
            SchemaRegistryError,
            f"{BATCH_CONTEXT_TOPIC}-value",
            "cleanroom_batch_context.avsc",
            FALLBACK_BATCH_CONTEXT_AVRO,
        )
        self._context_key_fn = self._build_context_key_fn(AvroSerializer, SchemaRegistryError)

    def _resolve_value_serializer(
        self,
        avro_serializer_cls: Any,
        sr_error_cls: Any,
        subject: str,
        schema_filename: str,
        fallback_schema: dict[str, Any],
    ) -> Any:
        try:
            self.sr_client.get_latest_version(subject)
            return self._latest_serializer
        except sr_error_cls:
            schema_str = _load_schema_str(schema_filename, fallback_schema)
            logger.info("Subject %s not in Schema Registry yet; auto-registering from %s", subject, schema_filename)
            return avro_serializer_cls(
                self.sr_client,
                schema_str=schema_str,
                conf={"auto.register.schemas": True},
            )

    def _build_context_key_fn(self, avro_serializer_cls: Any, sr_error_cls: Any):
        """Adapt to Flink's registered `<topic>-key` schema (primitive string vs record)."""
        ctx = self._SerializationContext(BATCH_CONTEXT_TOPIC, self._MessageField.KEY)
        try:
            latest = self.sr_client.get_latest_version(f"{BATCH_CONTEXT_TOPIC}-key")
            parsed = json.loads(latest.schema.schema_str)
            is_record = isinstance(parsed, dict) and parsed.get("type") == "record"
            field_name = parsed["fields"][0]["name"] if is_record else None

            def key_fn(line_id: str) -> bytes:
                payload = {field_name: line_id} if is_record else line_id
                return self._latest_serializer(payload, ctx)

            return key_fn
        except sr_error_cls:
            # If Flink hasn't created the upsert table yet, register a primitive string key schema
            # or fall back to UTF-8 string bytes.
            logger.info("Subject %s-key not registered yet; using UTF-8 line_id key.", BATCH_CONTEXT_TOPIC)
            return lambda line_id: line_id.encode("utf-8")

    @staticmethod
    def _delivery_cb(err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed for %s: %s", msg.topic(), err)

    def seed_batch_context(self, records: list[dict[str, Any]] | None = None) -> int:
        rows = records if records is not None else build_batch_context_records()
        value_ctx = self._SerializationContext(BATCH_CONTEXT_TOPIC, self._MessageField.VALUE)
        for record in rows:
            self.producer.produce(
                BATCH_CONTEXT_TOPIC,
                key=self._context_key_fn(record["line_id"]),
                value=self._context_value_serializer(record, value_ctx),
                on_delivery=self._delivery_cb,
            )
        self.producer.flush(timeout=15)
        return len(rows)

    def produce_telemetry(self, event: dict[str, Any]) -> None:
        value_ctx = self._SerializationContext(TELEMETRY_TOPIC, self._MessageField.VALUE)
        self.producer.produce(
            TELEMETRY_TOPIC,
            key=event["line_id"].encode("utf-8"),
            value=self._telemetry_value_serializer(event, value_ctx),
            on_delivery=self._delivery_cb,
        )
        self.producer.poll(0)

    def flush(self, timeout: float = 10.0) -> None:
        self.producer.flush(timeout=timeout)


def run_dry_run(generator: TelemetryStreamGenerator, limit: int, skip_seed: bool) -> None:
    """Print seeded batch context and sample telemetry events as JSON without Confluent creds."""
    if not skip_seed:
        context_records = build_batch_context_records()
        print(f"[DRY-RUN] Topic={BATCH_CONTEXT_TOPIC} (seed count={len(context_records)}):")
        for rec in context_records:
            print(json.dumps(rec))

    target_limit = limit if limit > 0 else 10
    print(f"\n[DRY-RUN] Topic={TELEMETRY_TOPIC} (mode={generator.mode}, limit={target_limit}):")
    for event in generator.iter_events(limit=target_limit):
        print(json.dumps(event))


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    parser = argparse.ArgumentParser(
        description="Stream AI4I 2020 cleanroom fill-finish telemetry into Confluent Streamhouse."
    )
    parser.add_argument(
        "--mode",
        default="baseline",
        choices=list(VALID_MODES),
        help="Replay mode (default: baseline).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=2.0,
        help="Events per second when streaming to Confluent Kafka (default: 2.0).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Stop after N telemetry events (0 = stream continuously; dry-run defaults to 10 if 0).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print sample JSON events locally without requiring Confluent Cloud credentials.",
    )
    parser.add_argument(
        "--seed-only",
        action="store_true",
        help="Only seed cleanroom_batch_context (5 fill-finish lines) and exit.",
    )
    parser.add_argument(
        "--skip-seed",
        action="store_true",
        help="Skip seeding cleanroom_batch_context on startup.",
    )
    parser.add_argument(
        "--csv-path",
        type=Path,
        default=None,
        help=f"Path to AI4I 2020 CSV (default: {DEFAULT_CSV_PATH}).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=PROJECT_ROOT / ".env",
        help="Path to .env credentials file (default: <repo>/.env).",
    )
    args = parser.parse_args()

    if args.env_file.exists():
        load_dotenv(args.env_file, override=False)

    generator = TelemetryStreamGenerator(csv_path=args.csv_path, mode=args.mode)

    if args.dry_run:
        run_dry_run(generator, limit=args.limit, skip_seed=args.skip_seed)
        return

    try:
        client = ConfluentCleanroomProducer()
    except RuntimeError as exc:
        logger.error("%s", exc)
        sys.exit(1)

    if not args.skip_seed:
        seeded = client.seed_batch_context()
        logger.info("Seeded %d fill-finish lines into %s", seeded, BATCH_CONTEXT_TOPIC)
        if args.seed_only:
            return

    interval = 1.0 / max(args.rate, 0.1)
    sent = 0
    try:
        for event in generator.iter_events(limit=args.limit):
            client.produce_telemetry(event)
            sent += 1
            if sent % 10 == 0 or event["failure_label"] == 1:
                logger.info(
                    "Produced #%d -> %s | batch=%s | proc=%.2fK delta=%.2fK rpm=%d torque=%.2fNm wear=%d mode=%s",
                    sent,
                    event["line_id"],
                    event["batch_id"],
                    event["process_temp_k"],
                    event["thermal_delta_k"],
                    event["rotational_speed_rpm"],
                    event["torque_nm"],
                    event["tool_wear_min"],
                    event["failure_mode"],
                )
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("Stopping telemetry producer after %d events...", sent)
    finally:
        client.flush()
        logger.info("Flushed producer (%d telemetry events sent).", sent)


if __name__ == "__main__":
    main()
