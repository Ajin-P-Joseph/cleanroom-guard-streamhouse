"""CleanroomGuard AI FastAPI Operational Command Center.

Serves the zero-build Tailwind/Chart.js war-room UI at `/` and exposes:
  - GET  /api/health   -> Confluent Streamhouse config & Lightning Table reachability
  - GET  /api/state    -> Live Lightning Table rows (with latency_ms) or Local Stream Preview
  - POST /api/simulate -> Trigger baseline replay or HDF/OSF/TWF fault cascades (Kafka or Local)
  - POST /api/copilot  -> Confluent RTCE MCP Ops/QA Copilot with Lightning/local fallback

Starts cleanly even when `.env` is absent.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app.lightning_client import (
    BATCH_CONTEXT_TOPIC,
    DECISIONS_TOPIC,
    TELEMETRY_TOPIC,
    LightningClient,
    coerce_bool,
    coerce_float,
    coerce_int,
    extract_line_id,
    format_iso_utc,
)
from app.mcp_copilot import MCPConfig, MCPCopilot
from producer.stream_telemetry import (
    CLEANROOM_LINES,
    TelemetryStreamGenerator,
    build_batch_context_records,
    has_confluent_kafka_creds,
    normalize_mode,
)

logger = logging.getLogger("cleanroom_guard.app")

APP_DIR = Path(__file__).resolve().parent
STATIC_DIR = APP_DIR / "static"
REPO_ROOT = APP_DIR.parent

# Load .env safely if present; never raise if missing.
load_dotenv(REPO_ROOT / ".env", override=False)

NO_CACHE_HEADERS = {"Cache-Control": "no-cache, no-store, must-revalidate"}


class SimulateRequest(BaseModel):
    action: str = Field(..., description="baseline | hdf_excursion | osf_overstrain | twf_wear | stop")
    rate: float = Field(default=1.5, ge=0.2, le=20.0)


class CopilotRequest(BaseModel):
    question: str = Field(..., min_length=1, max_length=1000)


def _evaluate_ai4i_decision(event: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
    """Local stream-preview mirror of Flink ML_DETECT_ANOMALIES + cleanroom_guard_agent."""
    line_id = str(event["line_id"])
    batch_id = str(event.get("batch_id") or ctx.get("batch_id", ""))
    drug_product = str(ctx.get("drug_product", "Sterile Biologic"))
    batch_val = coerce_float(ctx.get("batch_value_usd"), 2_000_000.0)
    sla_hr = coerce_float(ctx.get("sla_downtime_cost_per_hr"), 25_000.0)
    spares = coerce_int(ctx.get("spare_spindle_stock"), 2)
    qa_owner = str(ctx.get("qa_engineer_on_call", "QA Duty Officer"))

    air_temp = coerce_float(event.get("air_temp_k"), 298.2)
    proc_temp = coerce_float(event.get("process_temp_k"), 308.6)
    delta_k = coerce_float(event.get("thermal_delta_k"), round(proc_temp - air_temp, 3))
    rpm = coerce_int(event.get("rotational_speed_rpm"), 1500)
    torque = coerce_float(event.get("torque_nm"), 42.0)
    wear = coerce_int(event.get("tool_wear_min"), 20)
    failure_label = coerce_int(event.get("failure_label"), 0)
    failure_mode = str(event.get("failure_mode") or "NONE").upper()
    ts_ms = coerce_int(event.get("event_time"), int(time.time() * 1000))

    power_w = round(torque * rpm * 0.10472, 1)
    osf_index = round(torque * wear, 0)

    is_hdf = failure_mode == "HDF" or (delta_k < 8.6 and rpm < 1380)
    is_osf = failure_mode == "OSF" or osf_index > 11_000 or torque >= 58.0
    is_twf = failure_mode == "TWF" or wear >= 200
    is_pwf = failure_mode == "PWF" or (power_w < 3500 or power_w > 9000)

    if is_hdf:
        savings = round(batch_val * 0.35 + sla_hr * 4.0, 2)
        return {
            "line_id": line_id,
            "batch_id": batch_id,
            "drug_product": drug_product,
            "latest_process_temp_k": round(proc_temp, 2),
            "latest_thermal_delta_k": round(delta_k, 3),
            "latest_torque_nm": round(torque, 2),
            "latest_rpm": rpm,
            "latest_tool_wear_min": wear,
            "anomaly_detected": True,
            "risk_level": "CRITICAL",
            "recommended_action": "HOLD_LINE_QA_INSPECT",
            "suspected_mode": "HDF",
            "estimated_savings_usd": savings,
            "agent_rationale": (
                f"Thermal delta collapsed to {delta_k:.2f} K (<8.6 K AI4I HDF limit) at {rpm} RPM "
                f"(Process {proc_temp:.1f} K). Hold sterile fill to prevent FDA 21 CFR batch excursion; "
                f"alert {qa_owner} for isolator condenser inspection."
            ),
            "decision_time": ts_ms,
            "decision_time_iso": format_iso_utc(ts_ms),
        }

    if is_osf:
        action = "HOLD_LINE_QA_INSPECT" if torque >= 62.0 else "DERATE_RPM_15PCT"
        savings = round(batch_val * 0.25 + sla_hr * 3.0, 2)
        return {
            "line_id": line_id,
            "batch_id": batch_id,
            "drug_product": drug_product,
            "latest_process_temp_k": round(proc_temp, 2),
            "latest_thermal_delta_k": round(delta_k, 3),
            "latest_torque_nm": round(torque, 2),
            "latest_rpm": rpm,
            "latest_tool_wear_min": wear,
            "anomaly_detected": True,
            "risk_level": "CRITICAL",
            "recommended_action": action,
            "suspected_mode": "OSF",
            "estimated_savings_usd": savings,
            "agent_rationale": (
                f"Capping spindle torque {torque:.1f} Nm with {wear} min wear (OSF index {osf_index:,.0f} > 11,000). "
                f"{action} and stage spare spindle ({spares} in cleanroom crib) via {qa_owner}."
            ),
            "decision_time": ts_ms,
            "decision_time_iso": format_iso_utc(ts_ms),
        }

    if is_twf:
        savings = round(sla_hr * 2.5, 2)
        return {
            "line_id": line_id,
            "batch_id": batch_id,
            "drug_product": drug_product,
            "latest_process_temp_k": round(proc_temp, 2),
            "latest_thermal_delta_k": round(delta_k, 3),
            "latest_torque_nm": round(torque, 2),
            "latest_rpm": rpm,
            "latest_tool_wear_min": wear,
            "anomaly_detected": True,
            "risk_level": "HIGH",
            "recommended_action": "DERATE_RPM_15PCT",
            "suspected_mode": "TWF",
            "estimated_savings_usd": savings,
            "agent_rationale": (
                f"Tool wear reached {wear} min (>=200 min sterile seal threshold). Derate speed 15% and schedule "
                f"preventive spindle changeover ({spares} spares ready)."
            ),
            "decision_time": ts_ms,
            "decision_time_iso": format_iso_utc(ts_ms),
        }

    if is_pwf or failure_label == 1:
        mode = failure_mode if failure_mode != "NONE" else "PWF"
        savings = round(sla_hr * 2.0, 2)
        return {
            "line_id": line_id,
            "batch_id": batch_id,
            "drug_product": drug_product,
            "latest_process_temp_k": round(proc_temp, 2),
            "latest_thermal_delta_k": round(delta_k, 3),
            "latest_torque_nm": round(torque, 2),
            "latest_rpm": rpm,
            "latest_tool_wear_min": wear,
            "anomaly_detected": True,
            "risk_level": "HIGH",
            "recommended_action": "HOLD_LINE_QA_INSPECT",
            "suspected_mode": mode,
            "estimated_savings_usd": savings,
            "agent_rationale": (
                f"Power envelope deviation ({power_w:.0f} W) detected on {line_id}. "
                f"Hold line for QA servo verification ({qa_owner})."
            ),
            "decision_time": ts_ms,
            "decision_time_iso": format_iso_utc(ts_ms),
        }

    return {
        "line_id": line_id,
        "batch_id": batch_id,
        "drug_product": drug_product,
        "latest_process_temp_k": round(proc_temp, 2),
        "latest_thermal_delta_k": round(delta_k, 3),
        "latest_torque_nm": round(torque, 2),
        "latest_rpm": rpm,
        "latest_tool_wear_min": wear,
        "anomaly_detected": False,
        "risk_level": "NOMINAL",
        "recommended_action": "CONTINUE",
        "suspected_mode": "NONE",
        "estimated_savings_usd": 0.0,
        "agent_rationale": (
            f"Nominal GMP cleanroom envelope: ΔT={delta_k:.2f} K, Torque={torque:.1f} Nm, Wear={wear} min."
        ),
        "decision_time": ts_ms,
        "decision_time_iso": format_iso_utc(ts_ms),
    }


class CleanroomSimulationManager:
    """Thread-safe local preview state + optional background Confluent Kafka producer."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._generator = TelemetryStreamGenerator(mode="baseline")
        self._batch_contexts: dict[str, dict[str, Any]] = {
            rec["line_id"]: rec for rec in build_batch_context_records()
        }
        self._latest_telemetry: dict[str, dict[str, Any]] = {}
        self._latest_decisions: dict[str, dict[str, Any]] = {}
        self._telemetry_history: deque[dict[str, Any]] = deque(maxlen=120)
        self._cumulative_prevented_hrs: float = 4.0
        self._cumulative_savings_usd: float = 112_000.0
        self._last_saved_lines: set[str] = set()

        self._running = False
        self._action = "baseline"
        self._rate = 1.5
        self._kafka_producing = False
        self._kafka_error: str | None = None
        self._stop_event = threading.Event()
        self._worker_thread: threading.Thread | None = None
        self._kafka_producer: Any = None
        self._kafka_seeded = False

        # Prime initial baseline readings for all 5 fill-finish lines so UI is rich on first load.
        self._emit_round_locked()

    def _emit_one_locked(self) -> dict[str, Any]:
        event = self._generator.next_event()
        lid = event["line_id"]
        ctx = self._batch_contexts.get(lid, {})
        decision = _evaluate_ai4i_decision(event, ctx)

        self._latest_telemetry[lid] = event
        self._latest_decisions[lid] = decision
        self._telemetry_history.append(
            {
                "line_id": lid,
                "process_temp_k": event["process_temp_k"],
                "air_temp_k": event["air_temp_k"],
                "thermal_delta_k": event["thermal_delta_k"],
                "torque_nm": event["torque_nm"],
                "rotational_speed_rpm": event["rotational_speed_rpm"],
                "tool_wear_min": event["tool_wear_min"],
                "failure_mode": event["failure_mode"],
                "event_time": event["event_time"],
                "event_time_iso": format_iso_utc(event["event_time"]),
            }
        )

        if decision["anomaly_detected"] and lid not in self._last_saved_lines:
            self._last_saved_lines.add(lid)
            self._cumulative_prevented_hrs = round(self._cumulative_prevented_hrs + 3.5, 1)
            self._cumulative_savings_usd = round(
                self._cumulative_savings_usd + coerce_float(decision["estimated_savings_usd"]),
                2,
            )
        elif not decision["anomaly_detected"] and lid in self._last_saved_lines:
            self._last_saved_lines.discard(lid)

        return event

    def _emit_round_locked(self) -> list[dict[str, Any]]:
        return [self._emit_one_locked() for _ in CLEANROOM_LINES]

    def _ensure_kafka_producer(self) -> Any | None:
        if not has_confluent_kafka_creds():
            return None
        if self._kafka_producer is not None:
            return self._kafka_producer
        try:
            from producer.stream_telemetry import ConfluentCleanroomProducer

            prod = ConfluentCleanroomProducer()
            if not self._kafka_seeded:
                prod.seed_batch_context()
                self._kafka_seeded = True
            self._kafka_producer = prod
            self._kafka_error = None
            return prod
        except Exception as exc:
            self._kafka_error = str(exc)
            logger.warning("Kafka producer unavailable, staying in local preview: %s", exc)
            return None

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._lock:
                if not self._running:
                    break
                event = self._emit_one_locked()
                rate = self._rate

            prod = self._ensure_kafka_producer()
            if prod is not None:
                try:
                    prod.produce_telemetry(event)
                    with self._lock:
                        self._kafka_producing = True
                except Exception as exc:
                    with self._lock:
                        self._kafka_producing = False
                        self._kafka_error = str(exc)
            else:
                with self._lock:
                    self._kafka_producing = False

            self._stop_event.wait(timeout=1.0 / max(rate, 0.2))

        if self._kafka_producer is not None:
            try:
                self._kafka_producer.flush(timeout=3.0)
            except Exception:
                pass

    def trigger(self, action: str, rate: float = 1.5) -> dict[str, Any]:
        raw = (action or "baseline").strip().lower()
        if raw == "stop":
            self.stop()
            return {
                "status": "stopped",
                "action": "stop",
                "running": False,
                "kafka_producing": False,
                "message": "Background telemetry stream paused.",
            }

        mapped = "baseline" if raw in {"reset", "start"} else normalize_mode(raw)
        with self._lock:
            self._action = raw
            self._rate = rate
            self._generator.set_mode(mapped)
            if mapped == "baseline":
                self._last_saved_lines.clear()
            # Immediately advance one full fleet round so UI reflects the fault/reset right away
            emitted = self._emit_round_locked()
            was_running = self._running
            self._running = True

        # If Kafka creds exist and producer is already initialized, flush the burst immediately too
        if self._kafka_producer is not None:
            for ev in emitted:
                try:
                    self._kafka_producer.produce_telemetry(ev)
                except Exception:
                    break

        if not was_running or self._worker_thread is None or not self._worker_thread.is_alive():
            self._stop_event.clear()
            self._worker_thread = threading.Thread(target=self._run_loop, name="cleanroom-sim", daemon=True)
            self._worker_thread.start()

        target_map = {
            "hdf-cascade": "FILL-LINE-02",
            "osf-cascade": "FILL-LINE-04",
            "twf-cascade": "FILL-LINE-03",
        }
        return {
            "status": "running",
            "action": raw,
            "mode": mapped,
            "running": True,
            "kafka_configured": has_confluent_kafka_creds(),
            "kafka_producing": self._kafka_producing,
            "kafka_error": self._kafka_error,
            "target_line": target_map.get(mapped),
            "message": f"Streaming AI4I 2020 telemetry in '{mapped}' mode ({rate:.1f} events/s).",
        }

    def stop(self) -> None:
        with self._lock:
            self._running = False
            self._kafka_producing = False
        self._stop_event.set()
        if self._worker_thread and self._worker_thread.is_alive():
            self._worker_thread.join(timeout=1.5)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "running": self._running,
                "action": self._action,
                "mode": self._generator.mode,
                "kafka_producing": self._kafka_producing,
                "kafka_error": self._kafka_error,
                "batch_context": [dict(v) for v in self._batch_contexts.values()],
                "decisions": [dict(v) for v in self._latest_decisions.values()],
                "telemetry": list(self._telemetry_history),
                "cumulative_prevented_hrs": self._cumulative_prevented_hrs,
                "cumulative_savings_usd": self._cumulative_savings_usd,
            }


sim_manager = CleanroomSimulationManager()
lightning_client = LightningClient()
mcp_copilot = MCPCopilot(lightning_client=lightning_client)


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield
    sim_manager.stop()


app = FastAPI(
    title="CleanroomGuard AI — Confluent Streamhouse Command Center",
    version="0.1.0",
    lifespan=lifespan,
)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def _build_line_cards(
    decisions: list[dict[str, Any]],
    contexts: list[dict[str, Any]],
    telemetry: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    ctx_map = {lid: c for c in contexts if (lid := extract_line_id(c))}
    dec_map = {lid: d for d in decisions if (lid := extract_line_id(d))}
    tel_map: dict[str, dict[str, Any]] = {}
    for t in telemetry:
        lid = extract_line_id(t)
        if lid:
            prev = tel_map.get(lid)
            if prev is None or coerce_int(t.get("event_time")) >= coerce_int(prev.get("event_time")):
                tel_map[lid] = t

    default_ctx = {c["line_id"]: c for c in CLEANROOM_LINES}
    all_ids = sorted(set(default_ctx.keys()) | set(ctx_map.keys()) | set(dec_map.keys()))
    cards: list[dict[str, Any]] = []

    for lid in all_ids:
        if not lid:
            continue
        base = default_ctx.get(lid, {})
        c = {**base, **ctx_map.get(lid, {})}
        d = dec_map.get(lid, {})
        t = tel_map.get(lid, {})

        # If live telemetry exists without a Flink decision row yet, evaluate cleanly as preview overlay
        if not d and t:
            d = _evaluate_ai4i_decision(t, c)

        proc_temp = coerce_float(d.get("latest_process_temp_k") or t.get("process_temp_k"), 308.6)
        delta_k = coerce_float(d.get("latest_thermal_delta_k") or t.get("thermal_delta_k"), 10.4)
        torque = coerce_float(d.get("latest_torque_nm") or t.get("torque_nm"), 42.0)
        rpm = coerce_int(d.get("latest_rpm") or t.get("rotational_speed_rpm"), 1500)
        wear = coerce_int(d.get("latest_tool_wear_min") or t.get("tool_wear_min"), 18)
        anomaly = coerce_bool(d.get("anomaly_detected"))
        action = str(d.get("recommended_action") or "CONTINUE")
        risk = str(d.get("risk_level") or ("CRITICAL" if anomaly else "NOMINAL")).upper()

        cards.append(
            {
                "line_id": lid,
                "facility": c.get("facility", "Sterile Biologics Campus"),
                "drug_product": d.get("drug_product") or c.get("drug_product", "Sterile Vial"),
                "batch_id": d.get("batch_id") or c.get("batch_id", f"BATCH-{lid}"),
                "machine_type": c.get("machine_type") or t.get("machine_type", "M"),
                "batch_value_usd": coerce_float(c.get("batch_value_usd"), 2_000_000.0),
                "sla_downtime_cost_per_hr": coerce_float(c.get("sla_downtime_cost_per_hr"), 25_000.0),
                "spare_spindle_stock": coerce_int(c.get("spare_spindle_stock"), 2),
                "qa_engineer_on_call": c.get("qa_engineer_on_call", "QA Duty Officer"),
                "process_temp_k": round(proc_temp, 2),
                "thermal_delta_k": round(delta_k, 2),
                "torque_nm": round(torque, 2),
                "rotational_speed_rpm": rpm,
                "tool_wear_min": wear,
                "anomaly_detected": anomaly,
                "risk_level": risk,
                "recommended_action": action,
                "suspected_mode": str(d.get("suspected_mode") or "NONE"),
                "estimated_savings_usd": coerce_float(d.get("estimated_savings_usd"), 0.0),
                "agent_rationale": str(d.get("agent_rationale") or "Operating within sterile cleanroom thresholds."),
                "decision_time": coerce_int(d.get("decision_time")),
                "decision_time_iso": d.get("decision_time_iso") or format_iso_utc(coerce_int(d.get("decision_time"))),
            }
        )

    return cards


@app.get("/", response_model=None)
async def serve_dashboard() -> Response:
    index_path = STATIC_DIR / "index.html"
    if index_path.exists():
        return FileResponse(index_path, headers=NO_CACHE_HEADERS)
    return HTMLResponse("<h1>CleanroomGuard AI</h1><p>Static UI missing.</p>", status_code=200)


@app.get("/api/health")
async def get_health() -> dict[str, Any]:
    lt_health = await lightning_client.check_health()
    mcp_cfg = MCPConfig.from_env()
    snap = sim_manager.snapshot()
    return {
        "status": "ok",
        "service": "cleanroom-guard-ai",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "confluent": {
            "region": lt_health.get("region"),
            "env_id": lt_health.get("env_id"),
            "cluster_id": lt_health.get("cluster_id"),
            "kafka_configured": has_confluent_kafka_creds(),
            "rtce_configured": lt_health.get("configured", False),
            "mcp_configured": mcp_cfg.is_configured,
            "mcp_endpoint": mcp_cfg.endpoint or None,
        },
        "lightning_tables": {
            "reachable": lt_health.get("reachable", False),
            "live_ready": lt_health.get("live_ready", False),
            "latency_ms": lt_health.get("latency_ms", 0.0),
            "endpoint": lt_health.get("endpoint"),
            "tables": lt_health.get("tables", {}),
            "message": lt_health.get("message"),
        },
        "simulator": {
            "running": snap["running"],
            "mode": snap["mode"],
            "kafka_producing": snap["kafka_producing"],
            "kafka_error": snap["kafka_error"],
        },
    }


@app.get("/api/state")
async def get_state() -> dict[str, Any]:
    lt = await lightning_client.fetch_all_state()
    snap = sim_manager.snapshot()

    decisions_res = lt["decisions"]
    context_res = lt["batch_context"]
    telemetry_res = lt["telemetry"]

    live_decisions = decisions_res.status == "ok" and bool(decisions_res.rows)
    live_telemetry = telemetry_res.status == "ok" and bool(telemetry_res.rows)
    use_live = live_decisions or (live_telemetry and context_res.status == "ok")

    if use_live:
        mode = "live_lightning"
        latency_ms = lt["latency_ms"]
        if live_decisions:
            mode_badge = f"LIVE: Lightning Tables ({latency_ms:.0f} ms)"
        else:
            mode_badge = f"LIVE: Lightning Telemetry ({latency_ms:.0f} ms)"

        decisions = decisions_res.rows
        contexts = context_res.rows if context_res.rows else snap["batch_context"]
        telemetry = telemetry_res.rows if telemetry_res.rows else snap["telemetry"]
        cards = _build_line_cards(decisions, contexts, telemetry)

        # Build chart history oldest->newest from live telemetry (or decision snapshots)
        raw_hist = sorted(telemetry, key=lambda r: coerce_int(r.get("event_time")))[-60:]
        if not raw_hist:
            raw_hist = [
                {
                    "line_id": c["line_id"],
                    "process_temp_k": c["process_temp_k"],
                    "thermal_delta_k": c["thermal_delta_k"],
                    "torque_nm": c["torque_nm"],
                    "rotational_speed_rpm": c["rotational_speed_rpm"],
                    "event_time": c["decision_time"],
                    "event_time_iso": c["decision_time_iso"],
                }
                for c in cards
            ]
        chart_history = raw_hist
        live_savings = sum(coerce_float(c["estimated_savings_usd"]) for c in cards)
        prevented_hrs = round(max(4.0, sum(3.5 for c in cards if c["anomaly_detected"])), 1)
        prevented_savings = round(max(live_savings, snap["cumulative_savings_usd"]), 2)
    else:
        mode = "local_preview"
        latency_ms = lt["latency_ms"] if lt["configured"] else 0.0
        mode_badge = "LOCAL PREVIEW (Kafka Producing)" if snap["kafka_producing"] else "LOCAL PREVIEW"
        cards = _build_line_cards(snap["decisions"], snap["batch_context"], snap["telemetry"])
        chart_history = snap["telemetry"][-60:]
        live_savings = sum(coerce_float(c["estimated_savings_usd"]) for c in cards)
        prevented_hrs = snap["cumulative_prevented_hrs"]
        prevented_savings = round(max(snap["cumulative_savings_usd"], live_savings), 2)

    active_anomalies = sum(
        1 for c in cards if c["anomaly_detected"] or c["recommended_action"] != "CONTINUE"
    )
    protected_value = round(sum(coerce_float(c["batch_value_usd"]) for c in cards), 2)

    return {
        "mode": mode,
        "mode_badge": mode_badge,
        "latency_ms": round(latency_ms, 1),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "simulator": {
            "running": snap["running"],
            "action": snap["action"],
            "stream_mode": snap["mode"],
            "kafka_producing": snap["kafka_producing"],
            "kafka_error": snap["kafka_error"],
        },
        "kpis": {
            "protected_batch_value_usd": protected_value,
            "prevented_downtime_hrs": prevented_hrs,
            "prevented_downtime_savings_usd": prevented_savings,
            "active_anomalies": active_anomalies,
            "query_latency_ms": round(latency_ms, 1),
        },
        "lines": cards,
        "chart_history": chart_history,
        "table_status": lt["tables"],
    }


@app.post("/api/simulate")
async def trigger_simulation(req: SimulateRequest) -> dict[str, Any]:
    try:
        result = sim_manager.trigger(req.action, rate=req.rate)
    except ValueError as exc:
        return {"status": "error", "error": str(exc)}
    return result


@app.post("/api/copilot")
async def ask_copilot(req: CopilotRequest) -> dict[str, Any]:
    snap = sim_manager.snapshot()
    return await mcp_copilot.ask(req.question, local_snapshot=snap)
