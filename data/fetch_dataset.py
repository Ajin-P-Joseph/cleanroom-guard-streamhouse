"""Fetch and validate the AI4I 2020 Predictive Maintenance dataset.

Primary source:
  https://raw.githubusercontent.com/SamyamoyRakshit/AI4I-2020-Predictive-Maintenance-Dataset__Linear-Regression/main/ai4i2020.csv
Fallback source:
  https://archive.ics.uci.edu/ml/machine-learning-databases/00601/ai4i2020.csv

Usage:
  uv run python data/fetch_dataset.py
"""

from __future__ import annotations

import argparse
import csv
import io
import urllib.error
import urllib.request
from pathlib import Path

PRIMARY_URL = (
    "https://raw.githubusercontent.com/SamyamoyRakshit/"
    "AI4I-2020-Predictive-Maintenance-Dataset__Linear-Regression/main/ai4i2020.csv"
)
FALLBACK_URL = "https://archive.ics.uci.edu/ml/machine-learning-databases/00601/ai4i2020.csv"

EXPECTED_COLUMNS = [
    "UDI",
    "Product ID",
    "Type",
    "Air temperature [K]",
    "Process temperature [K]",
    "Rotational speed [rpm]",
    "Torque [Nm]",
    "Tool wear [min]",
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
]

DEFAULT_DATA_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_PATH = DEFAULT_DATA_DIR / "ai4i2020.csv"
DEFAULT_SAMPLE_PATH = DEFAULT_DATA_DIR / "sample_ai4i2020.csv"


def download_csv(urls: list[str] | None = None, timeout: float = 30.0) -> str:
    """Download AI4I 2020 CSV content from primary or fallback mirror."""
    candidates = urls or [PRIMARY_URL, FALLBACK_URL]
    errors: list[str] = []
    for url in candidates:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "CleanroomGuard-AI/0.1 (AI4I-2020 dataset fetcher)"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8-sig")
            validate_csv_text(raw)
            return raw
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            errors.append(f"{url}: {exc}")
    raise RuntimeError("Failed to download AI4I 2020 dataset:\n  " + "\n  ".join(errors))


def validate_csv_text(csv_text: str) -> list[dict[str, str]]:
    """Verify expected AI4I 2020 header columns and non-empty rows."""
    reader = csv.DictReader(io.StringIO(csv_text))
    if reader.fieldnames != EXPECTED_COLUMNS:
        raise ValueError(
            f"Unexpected CSV columns: {reader.fieldnames!r} (expected {EXPECTED_COLUMNS!r})"
        )
    rows = list(reader)
    if len(rows) < 1000:
        raise ValueError(f"Expected >= 1000 rows in AI4I 2020 CSV, got {len(rows)}")
    return rows


def write_sample_csv(full_csv_path: Path, sample_csv_path: Path) -> int:
    """Extract a representative 30-row sample covering normal + TWF/HDF/PWF/OSF/RNF modes."""
    with full_csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    selected: list[dict[str, str]] = []
    seen_udi: set[str] = set()

    def add_matching(predicate, limit: int) -> None:
        count = 0
        for row in rows:
            if row["UDI"] in seen_udi:
                continue
            if predicate(row):
                selected.append(row)
                seen_udi.add(row["UDI"])
                count += 1
                if count >= limit:
                    break

    # Baseline normal rows first, then representative failure modes
    add_matching(lambda r: r["Machine failure"] == "0", 15)
    for mode in ("HDF", "OSF", "TWF", "PWF", "RNF"):
        add_matching(lambda r, m=mode: r[m] == "1", 3)

    sample_csv_path.parent.mkdir(parents=True, exist_ok=True)
    with sample_csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=EXPECTED_COLUMNS)
        writer.writeheader()
        writer.writerows(selected)
    return len(selected)


def ensure_dataset(
    output_path: Path = DEFAULT_OUTPUT_PATH,
    sample_path: Path = DEFAULT_SAMPLE_PATH,
    force: bool = False,
) -> tuple[Path, int, int]:
    """Ensure full ai4i2020.csv and curated sample_ai4i2020.csv exist and are valid."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if output_path.exists() and not force:
        rows = validate_csv_text(output_path.read_text(encoding="utf-8"))
    else:
        csv_text = download_csv()
        rows = validate_csv_text(csv_text)
        output_path.write_text(csv_text.replace("\r\n", "\n"), encoding="utf-8")

    sample_count = write_sample_csv(output_path, sample_path)
    return output_path, len(rows), sample_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Download and verify AI4I 2020 dataset.")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH)
    parser.add_argument("--sample-output", type=Path, default=DEFAULT_SAMPLE_PATH)
    parser.add_argument("--force", action="store_true", help="Re-download even if CSV already exists.")
    args = parser.parse_args()

    path, total_rows, sample_rows = ensure_dataset(
        output_path=args.output,
        sample_path=args.sample_output,
        force=args.force,
    )
    print(f"Verified {total_rows} rows at {path} ({path.stat().st_size:,} bytes)")
    print(f"Wrote {sample_rows} sample rows at {args.sample_output}")


if __name__ == "__main__":
    main()
