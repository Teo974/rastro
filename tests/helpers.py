"""Tiny DSL to write ledgers by hand in tests."""

from __future__ import annotations

from rastro.domain import Transfer

MIN = 60_000_000  # one minute in microseconds


def tx(minute: float, payer: str, payee: str, reais: float, suffix: str = "") -> Transfer:
    """A transfer at ``minute`` minutes after an arbitrary epoch, amount in reais."""
    ts = int(minute * MIN)
    e2e = f"E{payer}{payee}{ts}{suffix}"
    return Transfer(ts, e2e, payer, payee, round(reais * 100))
