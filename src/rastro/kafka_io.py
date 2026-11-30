"""Publish the simulated world to Kafka in event-time order (optionally replayed in
accelerated real time), with an idempotent producer."""

from __future__ import annotations

import json
import time
from collections import Counter

from rastro.simulator import SimulationResult, landing_records


def publish(
    result: SimulationResult,
    bootstrap: str,
    *,
    speedup: float | None = None,
    progress_every: int = 50_000,
) -> Counter[str]:
    """``speedup=360`` replays one simulated hour in ten seconds; ``None`` = as fast as possible."""
    from confluent_kafka import Producer

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "client.id": "rastro-simulator",
            "enable.idempotence": True,  # no duplicates from producer retries
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 20,
        }
    )
    sent: Counter[str] = Counter()
    errors: list[str] = []

    def on_delivery(err: object, _msg: object) -> None:
        if err is not None:
            errors.append(str(err))

    wall_start = time.monotonic()
    first_ts: int | None = None
    for publish_ts, topic, payload in landing_records(result):
        if speedup:
            first_ts = publish_ts if first_ts is None else first_ts
            due = (publish_ts - first_ts) / 1e6 / speedup
            while (lag := due - (time.monotonic() - wall_start)) > 0:
                producer.poll(min(lag, 0.5))
        record = json.loads(payload)
        key = record.get("end_to_end_id") or record.get("claim_id") or ""
        while True:
            try:
                # No explicit record timestamp: Kafka stamps the publish time. Event time
                # lives in the payload (settled_at / reported_at). Stamping records with a
                # simulated date weeks in the past makes the broker delete them at once
                # under time-based retention (retention.ms is checked against it).
                producer.produce(
                    topic,
                    value=payload.encode(),
                    key=str(key).encode(),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:  # local queue full: let the producer drain
                producer.poll(0.5)
        producer.poll(0)
        sent[topic] += 1
        if progress_every and sum(sent.values()) % progress_every == 0:
            print(f"  published {sum(sent.values()):,} records")
    producer.flush(60)
    if errors:
        raise RuntimeError(f"{len(errors)} records were not delivered, e.g. {errors[0]}")
    return sent
