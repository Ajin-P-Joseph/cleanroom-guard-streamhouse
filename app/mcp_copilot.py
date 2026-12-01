"""Confluent Real-Time Context Engine (RTCE) MCP Ops/QA Copilot for CleanroomGuard AI.

Implements the Streamable HTTP MCP JSON-RPC 2.0 flow against Confluent RTCE:
  1. initialize -> notifications/initialized (capturing Mcp-Session-Id & MCP-Protocol-Version)
  2. tools/call: listTopics
  3. tools/call: getMetadata (topic_name)
  4. tools/call: queryData (topic_name, query, max_result_rows)

Translates natural-language Reliability / QA Engineer questions into targeted RTCE
queries, and gracefully falls back to live Lightning Table rows or Local Stream Preview
state when MCP is unconfigured or unreachable.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv

from app.lightning_client import (
    BATCH_CONTEXT_TOPIC,
    DECISIONS_TOPIC,
    TELEMETRY_TOPIC,
    LightningClient,
    coerce_bool,
    coerce_float,
    coerce_int,
    extract_line_id,
    normalize_lightning_row,
)

_REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(_REPO_ROOT / ".env", override=False)


def _env(primary: str, *fallbacks: str, default: str = "") -> str:
    for name in (primary, *fallbacks):
        val = os.getenv(name, "").strip()
        if val:
            return val
    return default


@dataclass
class MCPConfig:
    endpoint: str
    api_key: str
    api_secret: str

    @classmethod
    def from_env(cls) -> "MCPConfig":
        env_path = _REPO_ROOT / ".env"
        if env_path.exists():
            load_dotenv(env_path, override=False)

        endpoint = _env("CONFLUENT_MCP_ENDPOINT", "F1_RTCE_MCP_ENDPOINT")
        if not endpoint:
            region = _env("CONFLUENT_REGION", "F1_REGION", default="us-east-1")
            org_id = _env("CONFLUENT_ORG_ID", "F1_ORGANIZATION_ID")
            env_id = _env("CONFLUENT_ENV_ID", "F1_ENVIRONMENT_ID")
            cluster_id = _env("CONFLUENT_KAFKA_CLUSTER_ID", "F1_CLUSTER_ID")
            if region and org_id and env_id and cluster_id:
                endpoint = (
                    f"https://mcp.{region}.aws.confluent.cloud/mcp/v1/context-engine"
                    f"/organizations/{org_id}/environments/{env_id}/kafka-clusters/{cluster_id}"
                )

        return cls(
            endpoint=endpoint.rstrip("/"),
            api_key=_env("CONFLUENT_RTCE_API_KEY", "F1_RTCE_API_KEY"),
            api_secret=_env("CONFLUENT_RTCE_API_SECRET", "F1_RTCE_API_SECRET"),
        )

    @property
    def is_configured(self) -> bool:
        return bool(self.endpoint and self.api_key and self.api_secret)


@dataclass
class MCPToolTrace:
    tool: str
    arguments: dict[str, Any]
    status: str
    latency_ms: float
    summary: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "tool": self.tool,
            "arguments": self.arguments,
            "status": self.status,
            "latency_ms": round(self.latency_ms, 1),
            "summary": self.summary,
        }


class RTCEClient:
    """Minimal Streamable HTTP JSON-RPC 2.0 client for Confluent RTCE MCP."""

    def __init__(self, config: MCPConfig | None = None, timeout: float = 12.0) -> None:
        self._explicit_config = config
        self.timeout = timeout

    @property
    def config(self) -> MCPConfig:
        return self._explicit_config or MCPConfig.from_env()

    @staticmethod
    def _extract_rpc_from_sse(raw_text: str, msg_id: int) -> dict[str, Any]:
        last_json: dict[str, Any] | None = None
        for line in raw_text.splitlines():
            if not line.startswith("data:"):
                continue
            payload_str = line[5:].strip()
            if not payload_str:
                continue
            try:
                parsed = json.loads(payload_str)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                last_json = parsed
                if parsed.get("id") == msg_id:
                    return parsed
        if last_json is not None:
            return last_json
        raise ValueError("Missing JSON-RPC reply in MCP SSE stream")

    @staticmethod
    def _parse_tool_content(rpc_reply: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        if "error" in rpc_reply:
            return False, {"error": rpc_reply["error"]}
        result = rpc_reply.get("result") or {}
        is_error = bool(result.get("isError"))
        content = result.get("content") or []
        if content and isinstance(content[0], dict) and "text" in content[0]:
            text = content[0]["text"]
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                parsed = {"text": text}
            if isinstance(parsed, dict):
                status = parsed.get("status", "success" if not is_error else "error")
                return (not is_error and status == "success"), parsed
        return (not is_error), (result if isinstance(result, dict) else {"result": result})

    async def _rpc_post(
        self,
        http: httpx.AsyncClient,
        headers: dict[str, str],
        message: dict[str, Any],
    ) -> dict[str, Any] | None:
        cfg = self.config
        body = {"jsonrpc": "2.0", **message}
        resp = await http.post(
            cfg.endpoint,
            auth=(cfg.api_key, cfg.api_secret),
            headers=headers,
            json=body,
        )
        session_id = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
        if session_id:
            headers["Mcp-Session-Id"] = session_id

        if resp.status_code >= 400:
            raise httpx.HTTPStatusError(
                f"MCP HTTP {resp.status_code}: {resp.text[:240]}",
                request=resp.request,
                response=resp,
            )

        if "id" not in message:
            return None

        content_type = resp.headers.get("Content-Type", "").lower()
        if "text/event-stream" in content_type:
            return self._extract_rpc_from_sse(resp.text, int(message["id"]))
        return resp.json()

    async def run_session_queries(
        self,
        queries: list[tuple[str, str, int]],
        metadata_topics: list[str] | None = None,
    ) -> dict[str, Any]:
        """Connect to RTCE MCP, discover topics, optionally inspect metadata, and execute queryData calls."""
        cfg = self.config
        if not cfg.is_configured:
            return {
                "ok": False,
                "reason": "not_configured",
                "error": "CONFLUENT_MCP_ENDPOINT or CONFLUENT_RTCE_API_KEY/SECRET not configured.",
                "topics": [],
                "metadata": {},
                "query_results": {},
                "traces": [],
                "latency_ms": 0.0,
            }

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        traces: list[MCPToolTrace] = []
        t_session_start = time.perf_counter()
        next_id = 1

        async with httpx.AsyncClient(timeout=self.timeout) as http:
            try:
                # 1. Initialize MCP session
                t0 = time.perf_counter()
                init_reply = await self._rpc_post(
                    http,
                    headers,
                    {
                        "id": next_id,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {},
                            "clientInfo": {"name": "cleanroom-guard-copilot", "version": "1.0.0"},
                        },
                    },
                )
                next_id += 1
                protocol_ver = ((init_reply or {}).get("result") or {}).get("protocolVersion")
                if protocol_ver:
                    headers["MCP-Protocol-Version"] = str(protocol_ver)
                await self._rpc_post(http, headers, {"method": "notifications/initialized"})
                traces.append(
                    MCPToolTrace(
                        tool="initialize",
                        arguments={"protocolVersion": protocol_ver or "2024-11-05"},
                        status="ok",
                        latency_ms=(time.perf_counter() - t0) * 1000.0,
                        summary="MCP session initialized",
                    )
                )

                # 2. listTopics
                t0 = time.perf_counter()
                list_reply = await self._rpc_post(
                    http,
                    headers,
                    {"id": next_id, "method": "tools/call", "params": {"name": "listTopics", "arguments": {}}},
                )
                next_id += 1
                ok, list_payload = self._parse_tool_content(list_reply or {})
                topics_raw = ((list_payload.get("rows") or {}).get("topics")) or list_payload.get("topics") or []
                topic_names = [
                    t.get("topic_name") or t.get("name") or str(t) if isinstance(t, dict) else str(t)
                    for t in topics_raw
                ]
                traces.append(
                    MCPToolTrace(
                        tool="listTopics",
                        arguments={},
                        status="ok" if ok else "error",
                        latency_ms=(time.perf_counter() - t0) * 1000.0,
                        summary=f"{len(topic_names)} RTCE topic(s) discovered",
                    )
                )
                if not ok:
                    return {
                        "ok": False,
                        "reason": "list_topics_failed",
                        "error": str(list_payload.get("error") or list_payload),
                        "topics": [],
                        "metadata": {},
                        "query_results": {},
                        "traces": [tr.to_dict() for tr in traces],
                        "latency_ms": round((time.perf_counter() - t_session_start) * 1000.0, 1),
                    }

                # 3. getMetadata on requested topics that are present in RTCE
                metadata: dict[str, Any] = {}
                for topic in metadata_topics or []:
                    if topic_names and topic not in topic_names:
                        continue
                    t0 = time.perf_counter()
                    meta_reply = await self._rpc_post(
                        http,
                        headers,
                        {
                            "id": next_id,
                            "method": "tools/call",
                            "params": {"name": "getMetadata", "arguments": {"topic_name": topic}},
                        },
                    )
                    next_id += 1
                    meta_ok, meta_payload = self._parse_tool_content(meta_reply or {})
                    if meta_ok:
                        metadata[topic] = meta_payload
                    traces.append(
                        MCPToolTrace(
                            tool="getMetadata",
                            arguments={"topic_name": topic},
                            status="ok" if meta_ok else "error",
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            summary=f"Schema metadata for {topic}" if meta_ok else str(meta_payload.get("error", ""))[:120],
                        )
                    )

                # 4. queryData for each target query
                query_results: dict[str, list[dict[str, Any]]] = {}
                for topic, sql, max_rows in queries:
                    if topic_names and topic not in topic_names:
                        traces.append(
                            MCPToolTrace(
                                tool="queryData",
                                arguments={"topic_name": topic, "query": sql, "max_result_rows": max_rows},
                                status="skipped",
                                latency_ms=0.0,
                                summary=f"Topic '{topic}' not yet enabled in RTCE",
                            )
                        )
                        continue

                    t0 = time.perf_counter()
                    q_reply = await self._rpc_post(
                        http,
                        headers,
                        {
                            "id": next_id,
                            "method": "tools/call",
                            "params": {
                                "name": "queryData",
                                "arguments": {
                                    "topic_name": topic,
                                    "query": sql,
                                    "max_result_rows": max_rows,
                                },
                            },
                        },
                    )
                    next_id += 1
                    q_ok, q_payload = self._parse_tool_content(q_reply or {})
                    rows = _extract_mcp_rows(q_payload) if q_ok else []
                    if rows:
                        query_results[topic] = rows
                    traces.append(
                        MCPToolTrace(
                            tool="queryData",
                            arguments={"topic_name": topic, "query": sql, "max_result_rows": max_rows},
                            status="ok" if q_ok else "error",
                            latency_ms=(time.perf_counter() - t0) * 1000.0,
                            summary=f"{len(rows)} row(s) returned" if q_ok else str(q_payload.get("error", ""))[:120],
                        )
                    )

                total_ms = round((time.perf_counter() - t_session_start) * 1000.0, 1)
                return {
                    "ok": bool(query_results or metadata),
                    "reason": "ok" if query_results else "no_matching_rows",
                    "error": None if query_results else "Connected to RTCE MCP, but target CleanroomGuard topics had no rows.",
                    "topics": topic_names,
                    "metadata": metadata,
                    "query_results": query_results,
                    "traces": [tr.to_dict() for tr in traces],
                    "latency_ms": total_ms,
                }
            except Exception as exc:
                return {
                    "ok": False,
                    "reason": "connection_error",
                    "error": str(exc),
                    "topics": [],
                    "metadata": {},
                    "query_results": {},
                    "traces": [tr.to_dict() for tr in traces],
                    "latency_ms": round((time.perf_counter() - t_session_start) * 1000.0, 1),
                }


def _extract_mcp_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize rows returned by RTCE queryData (supports rows dict/list or schema+data)."""
    rows_obj = payload.get("rows")
    if isinstance(rows_obj, list):
        return [normalize_lightning_row(r) for r in rows_obj if isinstance(r, dict)]
    if isinstance(rows_obj, dict):
        if isinstance(rows_obj.get("data"), list) and isinstance((rows_obj.get("schema") or {}).get("columns"), list):
            cols = [str(c.get("name", f"col_{i}")).lower() for i, c in enumerate(rows_obj["schema"]["columns"])]
            return [
                normalize_lightning_row(dict(zip(cols, r, strict=False)))
                for r in rows_obj["data"]
                if isinstance(r, list)
            ]
        for key in ("items", "records", "results", "rows"):
            if isinstance(rows_obj.get(key), list):
                return [normalize_lightning_row(r) for r in rows_obj[key] if isinstance(r, dict)]
    if isinstance(payload.get("data"), list) and isinstance((payload.get("schema") or {}).get("columns"), list):
        cols = [str(c.get("name", f"col_{i}")).lower() for i, c in enumerate(payload["schema"]["columns"])]
        return [
            normalize_lightning_row(dict(zip(cols, r, strict=False)))
            for r in payload["data"]
            if isinstance(r, list)
        ]
    return []


def classify_question(question: str) -> str:
    q = question.lower()
    if any(k in q for k in ("topic", "schema", "metadata", "table", "column", "rtce")):
        return "metadata"
    if any(k in q for k in ("thermal", "temp", "heat", "hdf", "excursion", "delta", "cool")):
        return "thermal"
    if any(k in q for k in ("value", "risk", "cost", "dollar", "$", "savings", "financial", "batch", "roi", "downtime")):
        return "financial_risk"
    if any(k in q for k in ("torque", "overstrain", "osf", "wear", "spindle", "tool", "twf", "rpm")):
        return "mechanical"
    if any(k in q for k in ("hold", "alert", "anomal", "critical", "qa", "inspect", "action", "stop", "derate")):
        return "alerts"
    return "overview"


def build_mcp_plan(intent: str) -> tuple[list[tuple[str, str, int]], list[str]]:
    """Translate user question intent into exact RTCE MCP queryData + getMetadata calls."""
    if intent == "metadata":
        return (
            [
                (DECISIONS_TOPIC, f"SELECT * FROM `{DECISIONS_TOPIC}` ORDER BY decision_time DESC LIMIT 10", 10),
                (BATCH_CONTEXT_TOPIC, f"SELECT * FROM `{BATCH_CONTEXT_TOPIC}` LIMIT 10", 10),
            ],
            [DECISIONS_TOPIC, BATCH_CONTEXT_TOPIC, TELEMETRY_TOPIC],
        )
    if intent == "mechanical":
        return (
            [
                (DECISIONS_TOPIC, f"SELECT * FROM `{DECISIONS_TOPIC}` ORDER BY decision_time DESC LIMIT 50", 50),
                (BATCH_CONTEXT_TOPIC, f"SELECT * FROM `{BATCH_CONTEXT_TOPIC}` LIMIT 20", 20),
                (TELEMETRY_TOPIC, f"SELECT * FROM `{TELEMETRY_TOPIC}` ORDER BY event_time DESC LIMIT 30", 30),
            ],
            [DECISIONS_TOPIC],
        )
    return (
        [
            (DECISIONS_TOPIC, f"SELECT * FROM `{DECISIONS_TOPIC}` ORDER BY decision_time DESC LIMIT 50", 50),
            (BATCH_CONTEXT_TOPIC, f"SELECT * FROM `{BATCH_CONTEXT_TOPIC}` LIMIT 20", 20),
        ],
        [DECISIONS_TOPIC, BATCH_CONTEXT_TOPIC],
    )


def _merge_line_records(
    decisions: list[dict[str, Any]],
    contexts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    ctx_by_line = {lid: c for c in contexts if (lid := extract_line_id(c))}
    dec_by_line = {lid: d for d in decisions if (lid := extract_line_id(d))}
    line_ids = sorted(set(ctx_by_line.keys()) | set(dec_by_line.keys()))
    merged: list[dict[str, Any]] = []
    for lid in line_ids:
        if not lid:
            continue
        c = ctx_by_line.get(lid, {})
        d = dec_by_line.get(lid, {})
        merged.append({**c, **d, "line_id": lid})
    return merged


def synthesize_copilot_answer(
    question: str,
    intent: str,
    decisions: list[dict[str, Any]],
    contexts: list[dict[str, Any]],
    telemetry: list[dict[str, Any]],
    *,
    mcp_topics: list[str] | None = None,
    mcp_metadata: dict[str, Any] | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    """Generate a factual, cited Pharma QA & Reliability Engineer response from real rows."""
    lines = _merge_line_records(decisions, contexts)
    if not lines:
        return (
            "No fill-finish line telemetry or decision records are available yet. "
            "Click **Start AI4I Replay** or run `uv run python -m producer.stream_telemetry` to stream live cleanroom telemetry.",
            [],
        )

    citations: list[dict[str, Any]] = []

    def _risk_rank(row: dict[str, Any]) -> tuple[int, float]:
        risk = str(row.get("risk_level", "NOMINAL")).upper()
        rank = {"CRITICAL": 3, "HIGH": 2, "ELEVATED": 1, "WARNING": 1}.get(risk, 0)
        if coerce_bool(row.get("anomaly_detected")):
            rank = max(rank, 2)
        return (rank, coerce_float(row.get("batch_value_usd")))

    if intent == "metadata":
        topics_str = ", ".join(mcp_topics) if mcp_topics else f"{DECISIONS_TOPIC}, {BATCH_CONTEXT_TOPIC}, {TELEMETRY_TOPIC}"
        meta_keys = list((mcp_metadata or {}).keys())
        answer = (
            f"**RTCE Streamhouse Context Summary**\n"
            f"- Discovered topics: `{topics_str}`\n"
            f"- Inspected schemas: `{', '.join(meta_keys) if meta_keys else 'cleanroom_guard_decisions, cleanroom_batch_context'}`\n"
            f"- Active monitored lines: **{len(lines)}** (`{lines[0]['line_id']}` .. `{lines[-1]['line_id']}`), "
            f"covering `{len(telemetry)}` recent telemetry ticks."
        )
        for row in lines[:3]:
            citations.append(
                {
                    "topic": DECISIONS_TOPIC,
                    "line_id": row["line_id"],
                    "metric": f"{row.get('recommended_action', 'CONTINUE')} | {row.get('batch_id', '')}",
                }
            )
        return answer, citations

    if intent == "thermal":
        # AI4I Heat Dissipation Failure (HDF) triggers when thermal_delta_k < 8.6 K and RPM < 1380 (or high process_temp_k >= 311.5 K)
        ranked = sorted(
            lines,
            key=lambda r: (
                coerce_float(r.get("latest_thermal_delta_k"), 12.0),
                -coerce_float(r.get("latest_process_temp_k"), 309.0),
            ),
        )
        closest = ranked[0]
        delta = coerce_float(closest.get("latest_thermal_delta_k"), 0.0)
        proc_temp = coerce_float(closest.get("latest_process_temp_k"), 0.0)
        rpm = coerce_int(closest.get("latest_rpm"), 0)
        margin = round(delta - 8.6, 2)
        margin_text = (
            f"**BREACHED AI4I HDF threshold by {abs(margin):.2f} K**"
            if margin <= 0
            else f"**{margin:.2f} K** above the 8.6 K HDF excursion floor"
        )
        answer = (
            f"**Closest Line to Thermal Excursion (HDF): `{closest['line_id']}`** "
            f"({closest.get('drug_product', 'Biologic Fill')}, Batch `{closest.get('batch_id', 'N/A')}`)\n\n"
            f"- **Thermal Delta:** `{delta:.2f} K` ({margin_text}) | **Process Temp:** `{proc_temp:.2f} K` | **Speed:** `{rpm} RPM`\n"
            f"- **Agent Directive:** `{closest.get('recommended_action', 'CONTINUE')}` "
            f"(Risk: `{closest.get('risk_level', 'NOMINAL')}`, Mode: `{closest.get('suspected_mode', 'NONE')}`)\n"
            f"- **Batch Exposure:** `${coerce_float(closest.get('batch_value_usd')):,.0f}` | "
            f"**QA On-Call:** {closest.get('qa_engineer_on_call', 'QA Duty Officer')}\n"
            f"- **Rationale:** {closest.get('agent_rationale', 'Monitoring HVAC condenser cooling differential.')}"
        )
        for row in ranked[:3]:
            citations.append(
                {
                    "topic": DECISIONS_TOPIC,
                    "line_id": row["line_id"],
                    "metric": f"ΔT={coerce_float(row.get('latest_thermal_delta_k')):.2f}K, Temp={coerce_float(row.get('latest_process_temp_k')):.1f}K",
                }
            )
        return answer, citations

    if intent == "financial_risk":
        at_risk = [
            r
            for r in lines
            if coerce_bool(r.get("anomaly_detected"))
            or str(r.get("risk_level", "NOMINAL")).upper() in {"CRITICAL", "HIGH", "ELEVATED", "WARNING"}
            or str(r.get("recommended_action", "CONTINUE")) != "CONTINUE"
        ]
        total_protected = sum(coerce_float(r.get("batch_value_usd")) for r in lines)
        total_at_risk = sum(coerce_float(r.get("batch_value_usd")) for r in at_risk)
        total_savings = sum(coerce_float(r.get("estimated_savings_usd")) for r in lines)
        downtime_rate = sum(coerce_float(r.get("sla_downtime_cost_per_hr")) for r in at_risk)

        if at_risk:
            breakdown = "\n".join(
                f"- **`{r['line_id']}`** ({r.get('drug_product', '')}, `{r.get('batch_id', '')}`): "
                f"**${coerce_float(r.get('batch_value_usd')):,.0f}** at risk — `{r.get('recommended_action')}` "
                f"({r.get('suspected_mode', 'ANOMALY')}, SLA `${coerce_float(r.get('sla_downtime_cost_per_hr')):,.0f}/hr`)"
                for r in sorted(at_risk, key=_risk_rank, reverse=True)
            )
            answer = (
                f"**Total Cleanroom Batch Value at Risk: `${total_at_risk:,.0f}`** "
                f"(out of `${total_protected:,.0f}` active across all {len(lines)} lines)\n\n"
                f"{breakdown}\n\n"
                f"- **Estimated Prevented Scrap & Downtime Savings:** `${total_savings:,.0f}` "
                f"(Exposure burn rate if unmitigated: `${downtime_rate:,.0f}/hr`)"
            )
        else:
            answer = (
                f"**Batch Value Currently at Risk: `$0` (All {len(lines)} Cleanroom Lines Nominal)**\n\n"
                f"- **Total Protected Batch Value Under Live Guard:** `${total_protected:,.0f}`\n"
                f"- **Cumulative Prevented Downtime/Scrap Savings:** `${total_savings:,.0f}`\n"
                f"- All sterile fill-finish lines are currently cleared for `CONTINUE`."
            )
        for r in (at_risk or lines)[:4]:
            citations.append(
                {
                    "topic": BATCH_CONTEXT_TOPIC,
                    "line_id": r["line_id"],
                    "metric": f"${coerce_float(r.get('batch_value_usd')):,.0f} ({r.get('recommended_action', 'CONTINUE')})",
                }
            )
        return answer, citations

    if intent == "mechanical":
        ranked = sorted(
            lines,
            key=lambda r: (
                coerce_float(r.get("latest_torque_nm")) * max(coerce_int(r.get("latest_tool_wear_min"), 1), 1),
            ),
            reverse=True,
        )
        top = ranked[0]
        torque = coerce_float(top.get("latest_torque_nm"))
        wear = coerce_int(top.get("latest_tool_wear_min"))
        rpm = coerce_int(top.get("latest_rpm"))
        spares = coerce_int(top.get("spare_spindle_stock"), 0)
        osf_product = round(torque * wear, 0)
        bullets = "\n".join(
            f"- **`{r['line_id']}`**: Torque `{coerce_float(r.get('latest_torque_nm')):.1f} Nm`, "
            f"Wear `{coerce_int(r.get('latest_tool_wear_min'))} min`, "
            f"Speed `{coerce_int(r.get('latest_rpm'))} RPM`, "
            f"Spares `{coerce_int(r.get('spare_spindle_stock'))}` → `{r.get('recommended_action', 'CONTINUE')}`"
            for r in ranked
        )
        answer = (
            f"**Highest Mechanical Stress / Overstrain Watch: `{top['line_id']}`** "
            f"(Torque×Wear index: `{osf_product:,.0f} Nm·min`, AI4I OSF risk above `11,000`)\n\n"
            f"- Current reading: `{torque:.1f} Nm` @ `{rpm} RPM`, Spindle Wear `{wear} min`, Spare Spindles: `{spares}`\n"
            f"- Action: `{top.get('recommended_action', 'CONTINUE')}` ({top.get('agent_rationale', '')})\n\n"
            f"**Fleet Mechanical Summary:**\n{bullets}"
        )
        for r in ranked[:3]:
            citations.append(
                {
                    "topic": DECISIONS_TOPIC,
                    "line_id": r["line_id"],
                    "metric": f"{coerce_float(r.get('latest_torque_nm')):.1f} Nm / {coerce_int(r.get('latest_tool_wear_min'))} min",
                }
            )
        return answer, citations

    # alerts or overview
    flagged = [
        r
        for r in lines
        if coerce_bool(r.get("anomaly_detected")) or str(r.get("recommended_action", "CONTINUE")) != "CONTINUE"
    ]
    total_val = sum(coerce_float(r.get("batch_value_usd")) for r in lines)
    total_sav = sum(coerce_float(r.get("estimated_savings_usd")) for r in lines)
    lines_sorted = sorted(lines, key=_risk_rank, reverse=True)
    summary_rows = "\n".join(
        f"- **`{r['line_id']}`** ({r.get('drug_product', '')}): `{r.get('risk_level', 'NOMINAL')}` | "
        f"`{r.get('recommended_action', 'CONTINUE')}` | "
        f"Temp `{coerce_float(r.get('latest_process_temp_k')):.1f} K` (Δ `{coerce_float(r.get('latest_thermal_delta_k')):.2f} K`), "
        f"Torque `{coerce_float(r.get('latest_torque_nm')):.1f} Nm`, Wear `{coerce_int(r.get('latest_tool_wear_min'))} min`"
        for r in lines_sorted
    )
    answer = (
        f"**CleanroomGuard Operational Snapshot — {len(flagged)}/{len(lines)} Lines Flagged**\n"
        f"- **Protected Value:** `${total_val:,.0f}` | **Prevented Downtime/Scrap Savings:** `${total_sav:,.0f}`\n\n"
        f"{summary_rows}"
    )
    for r in lines_sorted[:4]:
        citations.append(
            {
                "topic": DECISIONS_TOPIC,
                "line_id": r["line_id"],
                "metric": f"{r.get('risk_level', 'NOMINAL')} → {r.get('recommended_action', 'CONTINUE')}",
            }
        )
    return answer, citations


class MCPCopilot:
    """High-level Ops/QA Copilot combining Confluent RTCE MCP with Lightning/local fallback."""

    def __init__(
        self,
        rtce_client: RTCEClient | None = None,
        lightning_client: LightningClient | None = None,
    ) -> None:
        self.rtce = rtce_client or RTCEClient()
        self.lightning = lightning_client or LightningClient()

    async def ask(
        self,
        question: str,
        local_snapshot: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        q = (question or "").strip() or "Give me an operational summary of all cleanroom fill-finish lines."
        intent = classify_question(q)
        queries, meta_topics = build_mcp_plan(intent)
        t0 = time.perf_counter()

        # 1. Try Confluent RTCE MCP first if configured
        mcp_res = await self.rtce.run_session_queries(queries, metadata_topics=meta_topics)
        if mcp_res.get("ok") and mcp_res.get("query_results"):
            qres = mcp_res["query_results"]
            decisions = LightningClient.deduplicate_latest_by_line(qres.get(DECISIONS_TOPIC, []), "decision_time")
            contexts = LightningClient.deduplicate_latest_by_line(qres.get(BATCH_CONTEXT_TOPIC, []), "updated_at")
            telemetry = qres.get(TELEMETRY_TOPIC, [])

            # Supplement missing tables from Lightning or local snapshot if only partial topics were enabled
            if not contexts and local_snapshot:
                contexts = local_snapshot.get("batch_context", [])
            if not decisions and local_snapshot:
                decisions = local_snapshot.get("decisions", [])

            answer, citations = synthesize_copilot_answer(
                q,
                intent,
                decisions,
                contexts,
                telemetry,
                mcp_topics=mcp_res.get("topics"),
                mcp_metadata=mcp_res.get("metadata"),
            )
            return {
                "question": q,
                "intent": intent,
                "source": "mcp_rtce",
                "source_label": "LIVE: Confluent RTCE MCP",
                "answer": answer,
                "citations": citations,
                "mcp_trace": mcp_res.get("traces", []),
                "rtce_topics": mcp_res.get("topics", []),
                "latency_ms": mcp_res.get("latency_ms", round((time.perf_counter() - t0) * 1000.0, 1)),
                "fallback_reason": None,
            }

        # 2. Fall back to live Lightning Tables if configured & active
        lt_state = await self.lightning.fetch_all_state()
        lt_dec = lt_state["decisions"].rows
        lt_ctx = lt_state["batch_context"].rows
        lt_tel = lt_state["telemetry"].rows
        if lt_dec or lt_ctx:
            if not lt_ctx and local_snapshot:
                lt_ctx = local_snapshot.get("batch_context", [])
            if not lt_dec and local_snapshot:
                lt_dec = local_snapshot.get("decisions", [])
            answer, citations = synthesize_copilot_answer(q, intent, lt_dec, lt_ctx, lt_tel)
            return {
                "question": q,
                "intent": intent,
                "source": "lightning_fallback",
                "source_label": "LIVE: Lightning Tables Context",
                "answer": answer,
                "citations": citations,
                "mcp_trace": mcp_res.get("traces", []),
                "rtce_topics": mcp_res.get("topics", []),
                "latency_ms": lt_state["latency_ms"] or round((time.perf_counter() - t0) * 1000.0, 1),
                "fallback_reason": mcp_res.get("error"),
            }

        # 3. Clean offline fallback using current local preview state
        snap = local_snapshot or {}
        decisions = snap.get("decisions", [])
        contexts = snap.get("batch_context", [])
        telemetry = snap.get("telemetry", [])
        answer, citations = synthesize_copilot_answer(q, intent, decisions, contexts, telemetry)
        return {
            "question": q,
            "intent": intent,
            "source": "local_preview",
            "source_label": "LOCAL PREVIEW Context",
            "answer": answer,
            "citations": citations,
            "mcp_trace": mcp_res.get("traces", []),
            "rtce_topics": mcp_res.get("topics", []),
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "fallback_reason": mcp_res.get("error") or "Using Local Stream Preview state (Confluent RTCE MCP not active yet).",
        }
