"""Automated Confluent Cloud Flink SQL deployment CLI for CleanroomGuard AI.

Submits `flink/01_tables.sql`, `flink/02_anomalies_and_state.sql`, and
`flink/03_streaming_agent.sql` in dependency order using the Confluent Cloud
for Apache Flink Statements REST API:
  https://flink.{region}.aws.confluent.cloud/sql/v1/organizations/{org}/environments/{env}/statements

Usage:
  uv run python flink/deploy_flink_sql.py --dry-run
  uv run python flink/deploy_flink_sql.py
  uv run python flink/deploy_flink_sql.py --status
  uv run python flink/deploy_flink_sql.py --stop-all
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv

FLINK_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = FLINK_DIR.parent

DEFAULT_SQL_FILES = (
    FLINK_DIR / "01_tables.sql",
    FLINK_DIR / "02_anomalies_and_state.sql",
    FLINK_DIR / "03_streaming_agent.sql",
)

TERMINAL_PHASES = {"COMPLETED", "FAILED", "STOPPED"}
STATEMENT_PREFIX = "cleanroom"


def strip_leading_comments(sql: str) -> str:
    """Return ``sql`` with leading ``--`` and ``/* ... */`` comments removed."""
    rest = sql.lstrip()
    while rest:
        if rest.startswith("--"):
            _, _, rest = rest.partition("\n")
            rest = rest.lstrip()
        elif rest.startswith("/*"):
            end_idx = rest.find("*/")
            if end_idx == -1:
                return ""
            rest = rest[end_idx + 2 :].lstrip()
        else:
            break
    return rest


def split_sql_statements(text: str) -> list[str]:
    """Split SQL text on ``;`` outside comments and single-quoted string literals."""
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(text)
    in_single_quote = False
    in_line_comment = False
    in_block_comment = False

    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append("/")
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue

        if in_single_quote:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_single_quote = False
            i += 1
            continue

        if ch == "-" and nxt == "-":
            buf.append("--")
            in_line_comment = True
            i += 2
            continue

        if ch == "/" and nxt == "*":
            buf.append("/*")
            in_block_comment = True
            i += 2
            continue

        if ch == "'":
            buf.append(ch)
            in_single_quote = True
            i += 1
            continue

        if ch == ";":
            stmt = "".join(buf).strip()
            buf = []
            if stmt and strip_leading_comments(stmt):
                statements.append(stmt)
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail and strip_leading_comments(tail):
        statements.append(tail)

    return statements


def is_streaming_statement(sql: str) -> bool:
    """True when the SQL statement runs continuously (INSERT or CTAS)."""
    body = strip_leading_comments(sql).upper()
    if body.startswith("INSERT"):
        return True
    if body.startswith("CREATE") and re.search(r"\bAS\s+(WITH|SELECT)\b", body):
        return True
    return False


def describe_statement(sql: str) -> str:
    """Return a concise one-line label for a SQL statement."""
    body = strip_leading_comments(sql)
    first_line = " ".join(body.splitlines()[0].split()) if body else ""
    return first_line[:90] + ("..." if len(first_line) > 90 else "")


def make_statement_name(file_stem: str, index: int, run_tag: int) -> str:
    """Build a DNS-label-compliant Flink statement name (<= 63 chars, [a-z0-9-])."""
    slug = re.sub(r"[^a-z0-9-]+", "-", file_stem.lower()).strip("-") or "sql"
    name = f"{STATEMENT_PREFIX}-{slug}-{index}-{run_tag}"
    return name[:63].rstrip("-")


@dataclass(frozen=True)
class FlinkConfig:
    org_id: str
    env_id: str
    pool_id: str
    catalog: str
    database: str
    endpoint: str
    api_key: str
    api_secret: str

    @property
    def statements_url(self) -> str:
        base = self.endpoint.rstrip("/")
        return f"{base}/sql/v1/organizations/{self.org_id}/environments/{self.env_id}/statements"

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> "FlinkConfig":
        if env_file is not None and env_file.exists():
            load_dotenv(env_file, override=False)
        else:
            default_env = PROJECT_ROOT / ".env"
            if default_env.exists():
                load_dotenv(default_env, override=False)

        region = os.getenv("CONFLUENT_REGION", "us-east-1").strip() or "us-east-1"
        org_id = os.getenv("CONFLUENT_ORG_ID", "").strip()
        env_id = os.getenv("CONFLUENT_ENV_ID", "").strip()
        pool_id = os.getenv("CONFLUENT_FLINK_POOL_ID", "").strip()
        catalog = (os.getenv("CONFLUENT_ENV_NAME", "") or env_id).strip()
        database = (
            os.getenv("CONFLUENT_KAFKA_CLUSTER_NAME", "")
            or os.getenv("CONFLUENT_KAFKA_CLUSTER_ID", "")
        ).strip()
        endpoint = (
            os.getenv("CONFLUENT_FLINK_ENDPOINT", "").strip()
            or f"https://flink.{region}.aws.confluent.cloud"
        )
        api_key = os.getenv("CONFLUENT_FLINK_API_KEY", "").strip()
        api_secret = os.getenv("CONFLUENT_FLINK_API_SECRET", "").strip()

        missing = [
            key
            for key, val in (
                ("CONFLUENT_ORG_ID", org_id),
                ("CONFLUENT_ENV_ID", env_id),
                ("CONFLUENT_FLINK_POOL_ID", pool_id),
                ("CONFLUENT_FLINK_API_KEY", api_key),
                ("CONFLUENT_FLINK_API_SECRET", api_secret),
            )
            if not val
        ]
        if missing:
            raise RuntimeError(
                "Missing required Confluent Flink configuration in .env: "
                + ", ".join(missing)
                + ". Run `uv run python -m producer.import_workshop_env` or populate .env."
            )
        if not catalog or not database:
            raise RuntimeError(
                "Missing catalog/database name (set CONFLUENT_ENV_NAME and CONFLUENT_KAFKA_CLUSTER_NAME)."
            )

        return cls(
            org_id=org_id,
            env_id=env_id,
            pool_id=pool_id,
            catalog=catalog,
            database=database,
            endpoint=endpoint,
            api_key=api_key,
            api_secret=api_secret,
        )


class FlinkRestClient:
    """Thin synchronous client for Confluent Cloud Flink Statements REST API."""

    def __init__(self, cfg: FlinkConfig, timeout: float = 30.0) -> None:
        self.cfg = cfg
        self.http = httpx.Client(
            auth=(cfg.api_key, cfg.api_secret),
            timeout=timeout,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )

    def close(self) -> None:
        self.http.close()

    def submit_statement(self, name: str, sql: str) -> dict[str, Any]:
        payload = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.cfg.pool_id,
                "properties": {
                    "sql.current-catalog": self.cfg.catalog,
                    "sql.current-database": self.cfg.database,
                },
            },
        }
        resp = self.http.post(self.cfg.statements_url, json=payload)
        if resp.status_code >= 400:
            raise RuntimeError(f"Submit failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def get_statement(self, name: str) -> dict[str, Any]:
        resp = self.http.get(f"{self.cfg.statements_url}/{name}")
        if resp.status_code >= 400:
            raise RuntimeError(f"Status check failed ({resp.status_code}): {resp.text[:400]}")
        return resp.json()

    def list_statements(self, prefix: str = STATEMENT_PREFIX) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        url: str | None = self.cfg.statements_url
        while url:
            resp = self.http.get(url)
            if resp.status_code >= 400:
                raise RuntimeError(f"List statements failed ({resp.status_code}): {resp.text[:400]}")
            payload = resp.json()
            for item in payload.get("data") or []:
                name = str(item.get("name", ""))
                if not prefix or name.startswith(prefix):
                    items.append(item)
            url = (payload.get("metadata") or {}).get("next")
        return items

    def delete_statement(self, name: str) -> None:
        resp = self.http.delete(f"{self.cfg.statements_url}/{name}")
        if resp.status_code >= 400 and resp.status_code != 404:
            raise RuntimeError(f"Delete failed for {name} ({resp.status_code}): {resp.text[:400]}")

    def wait_for_ready(self, name: str, *, streaming: bool, timeout_sec: int = 180) -> dict[str, Any]:
        target_phases = TERMINAL_PHASES | ({"RUNNING"} if streaming else set())
        deadline = time.time() + timeout_sec
        last_status: dict[str, Any] = {}
        while time.time() < deadline:
            last_status = self.get_statement(name)
            phase = str((last_status.get("status") or {}).get("phase", "UNKNOWN")).upper()
            if phase in target_phases:
                return last_status
            time.sleep(2.0)
        return last_status


def load_sql_files(paths: list[Path]) -> list[tuple[Path, int, str]]:
    """Load and split SQL statements across ordered files."""
    plan: list[tuple[Path, int, str]] = []
    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"SQL file not found: {path}")
        text = path.read_text(encoding="utf-8-sig")
        statements = split_sql_statements(text)
        if not statements:
            raise ValueError(f"No SQL statements found in {path}")
        for idx, sql in enumerate(statements, start=1):
            plan.append((path, idx, sql))
    return plan


def print_dry_run(plan: list[tuple[Path, int, str]]) -> None:
    print(f"[DRY-RUN] Parsed {len(plan)} Flink SQL statement(s) across {len({p for p, _, _ in plan})} file(s):")
    for i, (path, idx, sql) in enumerate(plan, start=1):
        mode = "STREAMING" if is_streaming_statement(sql) else "DDL"
        print(f"  {i:02d}. [{mode:9s}] {path.name}#{idx}: {describe_statement(sql)}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Deploy CleanroomGuard AI Flink SQL DDL and streaming pipelines to Confluent Cloud."
    )
    parser.add_argument(
        "--files",
        nargs="+",
        type=Path,
        default=list(DEFAULT_SQL_FILES),
        help="Ordered SQL files to deploy (default: 01_tables.sql, 02_anomalies_and_state.sql, 03_streaming_agent.sql).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=PROJECT_ROOT / ".env",
        help="Path to .env file containing Confluent Cloud Flink credentials.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=180,
        help="Seconds to wait for each DDL/streaming statement to reach COMPLETED/RUNNING (default: 180).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse and validate SQL files locally without calling Confluent Cloud APIs.",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="List deployed cleanroom-* statements and phases in Confluent Cloud.",
    )
    parser.add_argument(
        "--stop-all",
        action="store_true",
        help="Stop/delete all cleanroom-* statements in Confluent Cloud.",
    )
    args = parser.parse_args()

    if args.dry_run:
        plan = load_sql_files(args.files)
        print_dry_run(plan)
        return

    try:
        cfg = FlinkConfig.from_env(args.env_file)
    except RuntimeError as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        sys.exit(1)

    client = FlinkRestClient(cfg)
    try:
        if args.status:
            stmts = client.list_statements()
            if not stmts:
                print("No cleanroom-* Flink statements found.")
                return
            for st in stmts:
                phase = (st.get("status") or {}).get("phase", "UNKNOWN")
                print(f"  {st.get('name')} -> {phase}")
            return

        if args.stop_all:
            stmts = client.list_statements()
            if not stmts:
                print("No cleanroom-* Flink statements to stop.")
                return
            for st in stmts:
                name = str(st.get("name", ""))
                if name:
                    client.delete_statement(name)
                    print(f"  Deleted {name}")
            return

        plan = load_sql_files(args.files)
        run_tag = int(time.time()) % 10**6
        print(f"Deploying {len(plan)} statement(s) to {cfg.catalog} / {cfg.database} (pool={cfg.pool_id})...")

        for path, idx, sql in plan:
            streaming = is_streaming_statement(sql)
            stmt_name = make_statement_name(path.stem, idx, run_tag)
            kind = "STREAMING" if streaming else "DDL"
            print(f"  Submitting [{kind}] {path.name}#{idx} as {stmt_name}: {describe_statement(sql)}")
            client.submit_statement(stmt_name, sql)
            status = client.wait_for_ready(stmt_name, streaming=streaming, timeout_sec=args.timeout)
            state = status.get("status") or {}
            phase = str(state.get("phase", "UNKNOWN")).upper()
            expected_ok = {"COMPLETED", "RUNNING"} if streaming else {"COMPLETED"}
            if phase not in expected_ok:
                detail = str(state.get("detail", "")).strip()[:600]
                print(f"[ERROR] {stmt_name} reached {phase}: {detail or 'no detail returned'}", file=sys.stderr)
                sys.exit(1)
            print(f"    -> {phase} ({stmt_name})")

        print("All CleanroomGuard AI Flink SQL statements deployed cleanly.")
    finally:
        client.close()


if __name__ == "__main__":
    main()
