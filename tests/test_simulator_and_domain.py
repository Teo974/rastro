from __future__ import annotations

import json
from collections import Counter

import pytest

from rastro.domain import (
    cents_from_decimal_string,
    decimal_string_from_cents,
    format_brl,
    format_timestamp,
    is_valid_e2e_id,
    parse_duration,
    parse_timestamp,
)
from rastro.ledger import Ledger
from rastro.simulator import SimulationConfig, landing_records, simulate, write_landing

SMALL = SimulationConfig(
    seed=3, days=1, people=1_500, merchants=40, mules=150, collectors=10, fraud_cases=30
)


@pytest.fixture(scope="module")
def world():
    return simulate(SMALL)


def test_simulation_is_deterministic(world):
    again = simulate(SMALL)
    assert again.transfers == world.transfers
    assert again.claims == world.claims


def test_no_account_ever_overdraws(world):
    ledger = Ledger(world.transfers, world.opening_balances)
    balances = dict(world.opening_balances)
    for t in sorted(world.transfers):
        balances[t.payer] -= t.amount_cents
        balances[t.payee] += t.amount_cents
        assert balances[t.payer] >= 0
    assert all(ledger.balance_at(a, 10**18) == b for a, b in balances.items())


def test_end_to_end_ids_follow_the_pix_format(world):
    assert all(is_valid_e2e_id(t.e2e_id) for t in world.transfers)
    assert len({t.e2e_id for t in world.transfers}) == len(world.transfers)


def test_claims_point_at_fraud_roots(world):
    assert world.claims
    for claim in world.claims:
        assert claim.root_e2e_id in world.fraud_case_of
        assert claim.claimed_amount_cents > 0


def test_landing_zone_contains_duplicates_and_malformed_records(world, tmp_path):
    records = list(landing_records(world))
    topics = Counter(topic for _, topic, _ in records)
    assert topics["med.claims.v1"] == len(world.claims)
    e2e = Counter(
        json.loads(r)["end_to_end_id"] for _, t, r in records if t == "pix.transactions.v1"
    )
    assert any(n > 1 for n in e2e.values())  # at-least-once delivery
    manifest = write_landing(world, tmp_path / "landing")
    assert manifest["stats"]["transfers"] == len(world.transfers)
    assert (tmp_path / "ground_truth" / "account_roles.jsonl").exists()


def test_money_and_time_helpers_are_exact():
    assert cents_from_decimal_string("1500") == 150_000
    assert cents_from_decimal_string("0.1") == 10
    assert cents_from_decimal_string("12.34") == 1_234
    for bad in ("-1.00", "1.234", "abc", ""):
        with pytest.raises(ValueError):
            cents_from_decimal_string(bad)
    assert decimal_string_from_cents(1_234) == "12.34"
    assert format_brl(123_456_789) == "R$ 1.234.567,89"
    ts = "2026-11-02T14:03:22.123456Z"
    assert format_timestamp(parse_timestamp(ts)) == ts
    assert parse_duration("30m") == 1_800
    assert parse_duration("2h") == 7_200
