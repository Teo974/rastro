"""The simulator publishes to Kafka in landing order, keyed for idempotency."""

from __future__ import annotations

import json
import sys
import types
from typing import Any, ClassVar

import pytest

from rastro.simulator import SimulationConfig, landing_records, simulate


class FakeProducer:
    instances: ClassVar[list[FakeProducer]] = []

    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.records: list[tuple[str, bytes, bytes, dict[str, Any]]] = []
        FakeProducer.instances.append(self)

    def produce(self, topic: str, value: bytes, key: bytes, **kwargs: Any) -> None:
        self.records.append((topic, key, value, kwargs))
        kwargs["on_delivery"](None, None)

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

    world = simulate(
        SimulationConfig(seed=2, days=1, people=800, merchants=20, mules=80, collectors=5,
                         fraud_cases=10)
    )  # fmt: skip
    sent = publish(world, "broker:9092", progress_every=0)

    producer = fake_kafka.instances[0]
    assert producer.config["enable.idempotence"] is True
    assert producer.config["acks"] == "all"
    assert sent["med.claims.v1"] == len(world.claims)
    expected = [(topic, payload) for _, topic, payload in landing_records(world)]
    assert [(topic, value.decode()) for topic, _, value, _ in producer.records] == expected
    for topic, key, value, _ in producer.records:
        record = json.loads(value)
        expected_key = (
            record["end_to_end_id"] if topic == "pix.transactions.v1" else record["claim_id"]
        )
        assert key.decode() == expected_key


def test_records_keep_the_broker_timestamp(fake_kafka):
    """Regression: simulated dates weeks in the past were stamped on the records, and
    the broker's 7-day time-based retention deleted the topic as soon as it was written."""
    from rastro.kafka_io import publish

    world = simulate(
        SimulationConfig(seed=2, days=1, people=300, merchants=10, mules=40, collectors=3,
                         fraud_cases=5)
    )  # fmt: skip
    publish(world, "broker:9092", progress_every=0)
    assert all("timestamp" not in kwargs for *_, kwargs in fake_kafka.instances[0].records)
