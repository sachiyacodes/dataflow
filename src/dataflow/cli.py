"""CLI entry point for DataFlow: run 3-month incremental demo or single-month drop."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import export_marts, load_monthly_drop


def run_demo(base_dir: Path, months: tuple[str, ...] = ("2023-01", "2023-02", "2023-03"), seed: int = 42) -> list[dict]:
    db_path = base_dir / "data" / "warehouse" / "dataflow.db"
    reports = []
    for month in months:
        drop = generate_monthly_drop(month, seed=seed)
        drop_dir = write_drop(drop, base_dir / "data" / "landing" / month)
        reports.append(load_monthly_drop(db_path, drop_dir, month))
    export_marts(db_path, base_dir / "exports")
    report_path = base_dir / "data" / "warehouse" / "quality_report.json"
    report_path.write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["demo"], help="Pipeline command to run")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    reports = run_demo(Path("."), seed=args.seed)
    print(json.dumps(reports, indent=2))


if __name__ == "__main__":
    main()
