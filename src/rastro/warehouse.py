"""DuckDB warehouse: data-quality gates and analytical marts over the lake.

DuckDB reads the lake files in place (``read_parquet``/``delta_scan`` views), so
the warehouse holds only the marts - a lakehouse in miniature. SQL lives in
``sql/quality`` and ``sql/marts`` and runs in file-name order.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from rastro.config import Settings
from rastro.domain import E2E_ID_PATTERN
from rastro.serving import sql_dir

LAKE_TABLES = {
    "silver": ["pix_transactions", "med_claims", "accounts", "opening_balances", "quarantine"],
    "bronze": ["pix_transactions"],
    "gold": [
        "account_balances_daily",
        "mule_alerts",
        "trace_edges",
        "trace_graphs",
        "infraction_recommendations",
        "trace_summary",
    ],
}


def connect(settings: Settings, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    settings.warehouse_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.warehouse_path), read_only=read_only)
    if not read_only:
        attach_lake(con, settings)
    return con


def attach_lake(con: duckdb.DuckDBPyConnection, settings: Settings) -> list[str]:
    """Create ``lake.<layer>_<table>`` views over every lake table that exists."""
    con.execute("CREATE SCHEMA IF NOT EXISTS lake")
    if settings.lake_format == "delta":
        con.execute("INSTALL delta; LOAD delta;")
    attached = []
    for layer, tables in LAKE_TABLES.items():
        for table in tables:
            path = Path(settings.table(layer, table))
            if not path.exists():
                continue
            if settings.lake_format == "delta":
                source = f"delta_scan('{path.as_posix()}')"
            else:
                source = f"read_parquet('{path.as_posix()}/**/*.parquet', hive_partitioning = true)"
            con.execute(f"CREATE OR REPLACE VIEW lake.{layer}_{table} AS SELECT * FROM {source}")
            attached.append(f"lake.{layer}_{table}")
    psps = settings.landing_dir / "reference" / "psps.jsonl"
    if psps.exists():
        con.execute(
            "CREATE OR REPLACE VIEW lake.reference_psps AS "
            f"SELECT * FROM read_json('{psps.resolve().as_posix()}', "
            "columns = {ispb: 'VARCHAR', name: 'VARCHAR'})"
        )
        attached.append("lake.reference_psps")
    return attached


def _statements(path: Path) -> list[str]:
    text = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    return [s.strip() for s in text.split(";") if s.strip()]


# ----------------------------------------------------------------------------- quality


@dataclass(frozen=True, slots=True)
class CheckResult:
    name: str
    severity: str  # error | warn
    failing: int
    description: str

    @property
    def passed(self) -> bool:
        return self.failing == 0


_CHECK_HEADER = re.compile(
    r"--\s*check:\s*(?P<name>\w+)\s*\|\s*(?P<sev>error|warn)\s*\|\s*(?P<desc>.+)"
)


def run_quality_checks(settings: Settings) -> list[CheckResult]:
    """Each check is a query returning the number of offending rows."""
    con = connect(settings)
    try:
        results = []
        for path in sorted((sql_dir() / "quality").glob("*.sql")):
            text = path.read_text(encoding="utf-8")
            for block in re.split(r"(?=--\s*check:)", text):
                header = _CHECK_HEADER.search(block)
                if not header:
                    continue
                query = block[header.end() :].strip().rstrip(";")
                query = query.replace("{{E2E_ID_PATTERN}}", E2E_ID_PATTERN)
                failing = con.execute(query).fetchone()
                results.append(
                    CheckResult(
                        header["name"],
                        header["sev"],
                        int(failing[0] if failing else 0),
                        header["desc"].strip(),
                    )
                )
        return results
    finally:
        con.close()


# ----------------------------------------------------------------------------- marts


def build_marts(settings: Settings) -> dict[str, int]:
    con = connect(settings)
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS marts")
        for path in sorted((sql_dir() / "marts").glob("*.sql")):
            for statement in _statements(path):
                con.execute(statement)
        rows: dict[str, int] = {}
        for (name,) in con.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'marts' ORDER BY 1"
        ).fetchall():
            count = con.execute(f"SELECT count(*) FROM marts.{name}").fetchone()
            rows[f"marts.{name}"] = int(count[0]) if count else 0
        return rows
    finally:
        con.close()


def query(settings: Settings, sql: str) -> list[tuple[Any, ...]]:
    con = connect(settings)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()
