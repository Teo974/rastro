"""Read lake tables without Spark (pyarrow for Parquet, delta-rs for Delta).

Used by everything that runs on a single machine: the online tracer, the DuckDB
warehouse, data-quality checks and the evaluation.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

from rastro.config import Settings
from rastro.domain import Claim
from rastro.ledger import Ledger


def read_arrow(settings: Settings, layer: str, name: str) -> pa.Table:
    path = Path(settings.table(layer, name))
    if not path.exists():
        raise FileNotFoundError(f"{layer}.{name} not found at {path} - build the lake first")
    if settings.lake_format == "delta":
        from deltalake import DeltaTable

        # The DataFusion engine: the pyarrow engine is deprecated in delta-rs 1.x and
        # leaves the interpreter hanging at exit after a read.
        table = DeltaTable(str(path)).to_pyarrow_table(engine="datafusion")
        return _plain_strings(table)
    return ds.dataset(str(path), format="parquet", partitioning="hive").to_table()


def _plain_strings(table: pa.Table) -> pa.Table:
    """DataFusion returns ``string_view`` columns; normalise them to ``string``."""
    fields = [
        pa.field(f.name, pa.string(), f.nullable) if f.type == pa.string_view() else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))


def read_pandas(settings: Settings, layer: str, name: str) -> pd.DataFrame:
    frame: pd.DataFrame = read_arrow(settings, layer, name).to_pandas()
    return frame


def load_ledger(settings: Settings) -> Ledger:
    """The online store: silver transfers + opening balances, indexed per account."""
    tx = read_pandas(settings, "silver", "pix_transactions")
    opening = read_pandas(settings, "silver", "opening_balances")
    balances = dict(
        zip(opening["account_id"], opening["balance_cents"].astype("int64"), strict=True)
    )
    return Ledger.from_frame(tx, {str(k): int(v) for k, v in balances.items()})


def load_claims(settings: Settings) -> list[Claim]:
    claims = read_pandas(settings, "silver", "med_claims").sort_values(["reported_us", "claim_id"])
    return [
        Claim(str(c), str(r), int(us), int(cents))
        for c, r, us, cents in claims[
            ["claim_id", "root_e2e_id", "reported_us", "claimed_amount_cents"]
        ].itertuples(index=False, name=None)
    ]


def load_terminal_accounts(
    settings: Settings, segments: tuple[str, ...] = ("VASP",)
) -> frozenset[str]:
    accounts = read_pandas(settings, "silver", "accounts")
    return frozenset(accounts.loc[accounts["segment"].isin(segments), "account_id"].astype(str))
