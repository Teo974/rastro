"""The simulator publishes to Kafka in event-time order, keyed for idempotency."""

from __future__ import annotations

import json
import sys
import types
from typing import ClassVar

import pytest

from rastro.simulator import SimulationConfig, simulate


class FakeProducer:
    instances: ClassVar[list[FakeProducer]] = []

    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.records: list[tuple[str, bytes, bytes, int]] = []
        FakeProducer.instances.append(self)

    def produce(self, topic, value, key, timestamp, on_delivery):  # type: ignore[no-untyped-def]
        self.records.append((topic, key, value, timestamp))
        on_delivery(None, None)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


@pytest.fixture
def fake_kafka(monkeypatch):
    module = types.ModuleType("confluent_kafka")
    module.Producer = FakeProducer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", module)
    FakeProducer.instances.clear()
    return FakeProducer


def test_publish_is_ordered_keyed_and_idempotent(fake_kafka):
    from rastro.kafka_io import publish

    world = simulate(SimulationConfig(seed=2, days=1, people=800, merchants=20, mules=80,
                                      collectors=5, fraud_cases=10))  # fmt: skip
    sent = publish(world, "broker:9092", progress_every=0)

    producer = fake_kafka.instances[0]
    assert producer.config["enable.idempotence"] is True
    assert producer.config["acks"] == "all"
    assert sent["med.claims.v1"] == len(world.claims)
    timestamps = [ts for _, _, _, ts in producer.records]
    assert timestamps == sorted(timestamps)  # event-time order
    for topic, key, value, _ in producer.records:
        record = json.loads(value)
        expected = record["end_to_end_id"] if topic == "pix.transactions.v1" else record["claim_id"]
        assert key.decode() == expected
