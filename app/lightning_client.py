"""Confluent Cloud Lightning Tables HTTP SQL client for CleanroomGuard AI.

Queries Confluent Cloud Lightning Tables via:
  POST https://sql.{CONFLUENT_REGION}.aws.confluent.cloud/query/v1
using HTTP Basic Auth (CONFLUENT_RTCE_API_KEY:CONFLUENT_RTCE_API_SECRET),
measuring exact round-trip latency in milliseconds and gracefully reporting
configuration, initialization, or unenabled-table states without crashing.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv

# Ensure .env is loaded safely if present, without failing when absent.
_REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(_REPO_ROOT / ".env", override=False)

LIGHTNING_MAX_ROWS = 200
_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_-]*$")

TELEMETRY_TOPIC = "cleanroom_telemetry"
BATCH_CONTEXT_TOPIC = "cleanroom_batch_context"
DECISIONS_TOPIC = "cleanroom_guard_decisions"

_INT_FIELDS = {
    "rotational_speed_rpm",
    "latest_rpm",
    "tool_wear_min",
    "latest_tool_wear_min",
    "failure_label",
    "spare_spindle_stock",
}
_FLOAT_FIELDS = {
    "air_temp_k",
    "process_temp_k",
    "latest_process_temp_k",
    "thermal_delta_k",
    "latest_thermal_delta_k",
    "torque_nm",
    "latest_torque_nm",
    "batch_value_usd",
    "sla_downtime_cost_per_hr",
    "estimated_savings_usd",
}
_BOOL_FIELDS = {"anomaly_detected"}
_TS_FIELDS = {"event_time", "updated_at", "decision_time"}


def _env(primary: str, *fallbacks: str, default: str = "") -> str:
    for name in (primary, *fallbacks):
        val = os.getenv(name, "").strip()
        if val:
            return val
    return default


def coerce_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        return val.strip().lower() in {"true", "1", "yes", "y", "t"}
    return False


def coerce_int(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(float(str(val).strip()))
    except (ValueError, TypeError):
        return default


def coerce_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(str(val).strip())
    except (ValueError, TypeError):
        return default


def parse_timestamp_ms(val: Any) -> int:
    """Parse Lightning timestamp (epoch ms, seconds, or ISO-8601 string) to epoch ms."""
    if val is None or val == "":
        return 0
    if isinstance(val, (int, float)):
        num = float(val)
        return int(num * 1000) if num < 1e11 else int(num)
    s = str(val).strip()
    if s.isdigit():
        num = int(s)
        return num * 1000 if num < 10**11 else num
    try:
        # Handle '2026-12-01 15:47:00.123' or ISO with Z
        normalized = s.replace("Z", "+00:00").replace(" ", "T", 1) if "T" not in s and " " in s else s.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return 0


def format_iso_utc(ms: int) -> str:
    if ms <= 0:
        return datetime.now(timezone.utc).isoformat()
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat()


def extract_line_id(row: Mapping[str, Any]) -> str:
    """Extract canonical line_id from top-level field or Avro/JSON struct `key`."""
    direct = row.get("line_id")
    if isinstance(direct, str) and direct.strip():
        return direct.strip()
    key_val = row.get("key")
    if isinstance(key_val, Mapping):
        inner = key_val.get("line_id")
        if inner:
            return str(inner).strip()
        if len(key_val) == 1:
            return str(next(iter(key_val.values()))).strip()
        return ""
    if isinstance(key_val, str):
        s = key_val.strip()
        if s.startswith("{"):
            try:
                parsed = json.loads(s)
                if isinstance(parsed, Mapping):
                    inner = parsed.get("line_id")
                    if inner:
                        return str(inner).strip()
                    if len(parsed) == 1:
                        return str(next(iter(parsed.values()))).strip()
            except ValueError:
                pass
        return s
    return str(key_val).strip() if key_val is not None else ""


def normalize_lightning_row(raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize Lightning JSON row values from string-encoded cells to typed Python values."""
    row: dict[str, Any] = {}
    for k, v in raw.items():
        key = str(k).lower()
        if isinstance(v, str) and v.strip().lower() == "null":
            v = None
        if key in _BOOL_FIELDS:
            row[key] = coerce_bool(v)
        elif key in _INT_FIELDS:
            row[key] = coerce_int(v)
        elif key in _FLOAT_FIELDS:
            row[key] = round(coerce_float(v), 4)
        elif key in _TS_FIELDS:
            ms = parse_timestamp_ms(v)
            row[key] = ms
            row[f"{key}_iso"] = format_iso_utc(ms) if ms else (str(v) if v else "")
        else:
            row[key] = "" if v is None else v
    if not str(row.get("line_id") or "").strip():
        inferred = extract_line_id(row)
        if inferred:
            row["line_id"] = inferred
    return row


def parse_lightning_response(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract typed row dicts from a Confluent Lightning Tables JSON response."""
    result = payload.get("result") if isinstance(payload, dict) else None
    if not isinstance(result, dict):
        result = payload if isinstance(payload, dict) else {}

    schema = result.get("schema") or {}
    columns_raw = schema.get("columns") or []
    columns = [str(c.get("name", f"col_{idx}")).lower() for idx, c in enumerate(columns_raw)]
    data = result.get("data")

    if isinstance(data, list) and columns:
        rows: list[dict[str, Any]] = []
        for item in data:
            if isinstance(item, dict):
                rows.append(normalize_lightning_row(item))
            elif isinstance(item, list):
                mapped = dict(zip(columns, item, strict=False))
                rows.append(normalize_lightning_row(mapped))
        return rows

    # Fallback if rows returned as list of dicts under "rows" or "data"
    alt_rows = result.get("rows") or (data if isinstance(data, list) else [])
    if isinstance(alt_rows, list):
        return [normalize_lightning_row(r) for r in alt_rows if isinstance(r, dict)]
    return []


@dataclass
class LightningConfig:
    region: str
    env_id: str
    cluster_id: str
    api_key: str
    api_secret: str
    endpoint_override: str = ""

    @classmethod
    def from_env(cls) -> "LightningConfig":
        # Reload .env on demand if env wasn't exported at process start
        env_path = _REPO_ROOT / ".env"
        if env_path.exists():
            load_dotenv(env_path, override=False)
        return cls(
            region=_env("CONFLUENT_REGION", "F1_REGION", default="us-east-1"),
            env_id=_env("CONFLUENT_ENV_ID", "F1_ENVIRONMENT_ID"),
            cluster_id=_env("CONFLUENT_KAFKA_CLUSTER_ID", "F1_CLUSTER_ID"),
            api_key=_env("CONFLUENT_RTCE_API_KEY", "F1_RTCE_API_KEY"),
            api_secret=_env("CONFLUENT_RTCE_API_SECRET", "F1_RTCE_API_SECRET"),
            endpoint_override=_env("CONFLUENT_LIGHTNING_ENDPOINT"),
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.region and self.env_id and self.cluster_id and self.api_key and self.api_secret)

    @property
    def query_url(self) -> str:
        if self.endpoint_override:
            return self.endpoint_override.rstrip("/")
        return f"https://sql.{self.region}.aws.confluent.cloud/query/v1"

    @property
    def fallback_query_url(self) -> str:
        base = self.query_url
        if base.endswith("/query/v1"):
            return base[:-3] + "/v1alpha1"
        return f"https://sql.{self.region}.aws.confluent.cloud/query/v1alpha1"

    def summary(self) -> dict[str, Any]:
        return {
            "configured": self.is_configured,
            "region": self.region,
            "env_id": self.env_id or None,
            "cluster_id": self.cluster_id or None,
            "endpoint": self.query_url,
            "has_rtce_key": bool(self.api_key and self.api_secret),
        }


@dataclass
class LightningQueryResult:
    topic: str
    rows: list[dict[str, Any]] = field(default_factory=list)
    latency_ms: float = 0.0
    endpoint: str = ""
    status: str = "unknown"  # ok | empty | not_enabled | not_configured | auth_error | error
    error: str | None = None
    query: str = ""

    def to_meta(self) -> dict[str, Any]:
        return {
            "topic": self.topic,
            "status": self.status,
            "row_count": len(self.rows),
            "latency_ms": round(self.latency_ms, 1),
            "endpoint": self.endpoint,
            "error": self.error,
        }


def _classify_http_error(topic: str, status_code: int, body_text: str) -> tuple[str, str]:
    upper = body_text.upper()
    if "DP_TABLE_NOT_AVAILABLE" in upper:
        return (
            "empty",
            f"Lightning Table '{topic}' is enabled and provisioning or awaiting initial Kafka records.",
        )
    if (
        "FE_TABLE_NOT_FOUND" in upper
        or "FE_CUSTOMER_NOT_FOUND" in upper
        or "TABLE NOT FOUND" in upper
        or "NOT ENABLED" in upper
        or status_code == 404
    ):
        return (
            "not_enabled",
            f"Topic '{topic}' does not have a Lightning Table enabled yet. "
            f"Enable 1-click Lightning Table in Confluent Cloud Console (Topics → {topic} → Lightning Table).",
        )
    if status_code in (401, 403):
        return (
            "auth_error",
            f"HTTP {status_code} authenticating to Lightning Tables for '{topic}'. "
            "Verify CONFLUENT_RTCE_API_KEY/SECRET is a Global API key with DeveloperRead + SchemaRegistryRead.",
        )
    snippet = body_text.strip().replace("\n", " ")[:240]
    return ("error", f"Lightning query for '{topic}' returned HTTP {status_code}: {snippet}")


class LightningClient:
    """Async client for Confluent Cloud Lightning Tables (`/query/v1`)."""

    def __init__(self, config: LightningConfig | None = None, timeout: float = 10.0) -> None:
        self._explicit_config = config
        self.timeout = timeout

    @property
    def config(self) -> LightningConfig:
        return self._explicit_config or LightningConfig.from_env()

    def build_select(
        self,
        topic: str,
        *,
        limit: int = 100,
        order_by: tuple[str, str] | None = None,
        where_clause: str | None = None,
    ) -> str:
        if not _IDENTIFIER_RE.match(topic):
            raise ValueError(f"Invalid topic identifier: {topic!r}")
        bounded_limit = max(1, min(int(limit), LIGHTNING_MAX_ROWS))
        sql = f"SELECT * FROM `{topic}`"
        if where_clause:
            sql += f" WHERE {where_clause}"
        if order_by:
            col, direction = order_by
            if not _IDENTIFIER_RE.match(col):
                raise ValueError(f"Invalid column identifier: {col!r}")
            dir_norm = "DESC" if direction.upper() == "DESC" else "ASC"
            col_expr = '"key"' if col == "key" else col
            sql += f" ORDER BY {col_expr} {dir_norm}"
        return f"{sql} LIMIT {bounded_limit}"

    async def execute_sql(
        self,
        topic: str,
        sql: str,
        *,
        max_rows: int = 100,
        client: httpx.AsyncClient | None = None,
    ) -> LightningQueryResult:
        cfg = self.config
        if not cfg.is_configured:
            return LightningQueryResult(
                topic=topic,
                status="not_configured",
                error="Missing CONFLUENT_RTCE_API_KEY, CONFLUENT_RTCE_API_SECRET, CONFLUENT_ENV_ID, or CONFLUENT_KAFKA_CLUSTER_ID.",
                endpoint=cfg.query_url,
                query=sql,
            )

        body_v1 = {
            "catalog_name": cfg.env_id,
            "database_name": cfg.cluster_id,
            "query": sql,
            "options": {
                "max_result_rows": max(1, min(int(max_rows), LIGHTNING_MAX_ROWS)),
                "result_format": "JSON",
            },
        }
        body_minimal = {
            "catalog_name": cfg.env_id,
            "database_name": cfg.cluster_id,
            "query": sql,
        }

        async def _post(http: httpx.AsyncClient, url: str, payload: dict[str, Any]) -> tuple[httpx.Response, float]:
            t0 = time.perf_counter()
            resp = await http.post(
                url,
                auth=(cfg.api_key, cfg.api_secret),
                json=payload,
                headers={"Content-Type": "application/json", "Accept": "application/json"},
            )
            elapsed = (time.perf_counter() - t0) * 1000.0
            return resp, elapsed

        close_client = client is None
        http = client or httpx.AsyncClient(timeout=self.timeout)
        used_url = cfg.query_url
        try:
            resp, latency_ms = await _post(http, used_url, body_v1)

            # Fallback to /query/v1alpha1 only if /query/v1 endpoint itself returns 404 path-not-found
            if resp.status_code == 404 and "FE_TABLE_NOT_FOUND" not in resp.text and used_url != cfg.fallback_query_url:
                alt_url = cfg.fallback_query_url
                alt_resp, alt_ms = await _post(http, alt_url, body_minimal)
                if alt_resp.status_code != 404 or "FE_TABLE_NOT_FOUND" in alt_resp.text:
                    resp, latency_ms, used_url = alt_resp, alt_ms, alt_url

            # Some clusters on v1alpha1 reject options; retry minimal payload if options caused 400
            if resp.status_code == 400 and "options" in resp.text.lower():
                resp, latency_ms = await _post(http, used_url, body_minimal)

            if resp.status_code != 200:
                status, err_msg = _classify_http_error(topic, resp.status_code, resp.text)
                return LightningQueryResult(
                    topic=topic,
                    rows=[],
                    latency_ms=round(latency_ms, 1),
                    endpoint=used_url,
                    status=status,
                    error=err_msg,
                    query=sql,
                )

            payload = resp.json()
            rows = parse_lightning_response(payload)
            return LightningQueryResult(
                topic=topic,
                rows=rows,
                latency_ms=round(latency_ms, 1),
                endpoint=used_url,
                status="ok" if rows else "empty",
                error=None if rows else f"Lightning Table '{topic}' returned 0 rows (awaiting stream events).",
                query=sql,
            )
        except httpx.TimeoutException as exc:
            return LightningQueryResult(
                topic=topic,
                status="error",
                endpoint=used_url,
                error=f"Lightning Table request timed out for '{topic}': {exc}",
                query=sql,
            )
        except httpx.HTTPError as exc:
            return LightningQueryResult(
                topic=topic,
                status="error",
                endpoint=used_url,
                error=f"Lightning Table connection failed for '{topic}': {exc}",
                query=sql,
            )
        except ValueError as exc:
            return LightningQueryResult(
                topic=topic,
                status="error",
                endpoint=used_url,
                error=f"Invalid JSON from Lightning Table '{topic}': {exc}",
                query=sql,
            )
        finally:
            if close_client:
                await http.aclose()

    async def query_topic(
        self,
        topic: str,
        *,
        limit: int = 100,
        order_by: tuple[str, str] | None = None,
        where_clause: str | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> LightningQueryResult:
        sql = self.build_select(topic, limit=limit, order_by=order_by, where_clause=where_clause)
        result = await self.execute_sql(topic, sql, max_rows=limit, client=client)
        # If ORDER BY fails because column isn't present yet or Lightning rejects sorting, retry unsorted
        if result.status == "error" and order_by is not None:
            fallback_sql = self.build_select(topic, limit=limit, order_by=None, where_clause=where_clause)
            result = await self.execute_sql(topic, fallback_sql, max_rows=limit, client=client)
        return result

    @staticmethod
    def deduplicate_latest_by_line(rows: list[dict[str, Any]], ts_field: str) -> list[dict[str, Any]]:
        """Keep the newest version of each line_id since Lightning returns historical upsert versions."""
        latest: dict[str, dict[str, Any]] = {}
        for row in rows:
            line_id = extract_line_id(row)
            if not line_id:
                continue
            prev = latest.get(line_id)
            if prev is None:
                latest[line_id] = row
                continue
            cur_ts = coerce_int(row.get(ts_field))
            prev_ts = coerce_int(prev.get(ts_field))
            if cur_ts >= prev_ts:
                latest[line_id] = row
        return sorted(latest.values(), key=extract_line_id)

    async def fetch_decisions(self, limit: int = 100, client: httpx.AsyncClient | None = None) -> LightningQueryResult:
        res = await self.query_topic(
            DECISIONS_TOPIC,
            limit=limit,
            order_by=("decision_time", "DESC"),
            client=client,
        )
        if res.rows:
            res.rows = self.deduplicate_latest_by_line(res.rows, "decision_time")
        return res

    async def fetch_batch_context(self, limit: int = 50, client: httpx.AsyncClient | None = None) -> LightningQueryResult:
        res = await self.query_topic(
            BATCH_CONTEXT_TOPIC,
            limit=limit,
            order_by=("updated_at", "DESC"),
            client=client,
        )
        if res.rows:
            res.rows = self.deduplicate_latest_by_line(res.rows, "updated_at")
        return res

    async def fetch_telemetry(self, limit: int = 100, client: httpx.AsyncClient | None = None) -> LightningQueryResult:
        res = await self.query_topic(
            TELEMETRY_TOPIC,
            limit=limit,
            order_by=("event_time", "DESC"),
            client=client,
        )
        if res.rows:
            res.rows.sort(key=lambda r: coerce_int(r.get("event_time")), reverse=True)
        return res

    async def fetch_all_state(self) -> dict[str, Any]:
        """Query decisions, batch context, and recent telemetry concurrently."""
        cfg = self.config
        if not cfg.is_configured:
            msg = "Missing CONFLUENT_RTCE_API_KEY, CONFLUENT_RTCE_API_SECRET, CONFLUENT_ENV_ID, or CONFLUENT_KAFKA_CLUSTER_ID."
            decisions_res = LightningQueryResult(topic=DECISIONS_TOPIC, status="not_configured", error=msg, endpoint=cfg.query_url)
            context_res = LightningQueryResult(topic=BATCH_CONTEXT_TOPIC, status="not_configured", error=msg, endpoint=cfg.query_url)
            telemetry_res = LightningQueryResult(topic=TELEMETRY_TOPIC, status="not_configured", error=msg, endpoint=cfg.query_url)
            return {
                "configured": False,
                "decisions": decisions_res,
                "batch_context": context_res,
                "telemetry": telemetry_res,
                "latency_ms": 0.0,
                "avg_latency_ms": 0.0,
                "tables": {
                    DECISIONS_TOPIC: decisions_res.to_meta(),
                    BATCH_CONTEXT_TOPIC: context_res.to_meta(),
                    TELEMETRY_TOPIC: telemetry_res.to_meta(),
                },
            }

        async with httpx.AsyncClient(timeout=self.timeout) as http:
            decisions_res, context_res, telemetry_res = await asyncio.gather(
                self.fetch_decisions(client=http),
                self.fetch_batch_context(client=http),
                self.fetch_telemetry(limit=80, client=http),
            )

        latencies = [r.latency_ms for r in (decisions_res, context_res, telemetry_res) if r.latency_ms > 0]
        avg_latency = round(sum(latencies) / len(latencies), 1) if latencies else 0.0
        primary_latency = decisions_res.latency_ms or context_res.latency_ms or telemetry_res.latency_ms or avg_latency

        return {
            "configured": self.config.is_configured,
            "decisions": decisions_res,
            "batch_context": context_res,
            "telemetry": telemetry_res,
            "latency_ms": round(primary_latency, 1),
            "avg_latency_ms": avg_latency,
            "tables": {
                DECISIONS_TOPIC: decisions_res.to_meta(),
                BATCH_CONTEXT_TOPIC: context_res.to_meta(),
                TELEMETRY_TOPIC: telemetry_res.to_meta(),
            },
        }

    async def check_health(self) -> dict[str, Any]:
        """Probe Lightning Tables reachability across the three CleanroomGuard topics."""
        cfg = self.config
        info = cfg.summary()
        if not cfg.is_configured:
            return {
                **info,
                "reachable": False,
                "live_ready": False,
                "latency_ms": 0.0,
                "message": "Confluent RTCE credentials or env/cluster IDs are not configured; running Local Stream Preview.",
                "tables": {},
            }

        async with httpx.AsyncClient(timeout=self.timeout) as http:
            d_res, b_res, t_res = await asyncio.gather(
                self.query_topic(DECISIONS_TOPIC, limit=5, client=http),
                self.query_topic(BATCH_CONTEXT_TOPIC, limit=5, client=http),
                self.query_topic(TELEMETRY_TOPIC, limit=5, client=http),
            )

        results = [d_res, b_res, t_res]
        reachable = any(r.status in {"ok", "empty", "not_enabled"} for r in results)
        live_ready = d_res.status == "ok" or (b_res.status == "ok" and t_res.status == "ok")
        latencies = [r.latency_ms for r in results if r.latency_ms > 0]
        latency_ms = round(min(latencies), 1) if latencies else 0.0

        return {
            **info,
            "reachable": reachable,
            "live_ready": live_ready,
            "latency_ms": latency_ms,
            "tables": {r.topic: r.to_meta() for r in results},
        }
