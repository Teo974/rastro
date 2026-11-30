"""Structured Streaming replayed from the landing folder: same answers as batch."""

from __future__ import annotations

import pytest

from rastro.config import Settings
from rastro.domain import AllocationRule
from rastro.lakeio import load_ledger, read_pandas
from rastro.simulator import write_landing

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def streamed(spark, spark_world, tmp_path_factory):
    from rastro.spark.streaming import StreamOptions, run

    settings = Settings(data_dir=tmp_path_factory.mktemp("stream"), shuffle_partitions=4)
    write_landing(spark_world, settings.landing_dir)
    processed = run(spark, settings, StreamOptions(source="files", once=True, files_per_trigger=12))
    return settings, processed


def test_stream_dedups_across_micro_batches(streamed, spark_world):
    settings, processed = streamed
    assert processed["silver_pix_transactions"] > len(spark_world.transfers)  # input had duplicates
    ledger = load_ledger(settings)
    assert len(ledger) == len(spark_world.transfers)
    assert all(ledger.get(t.e2e_id) == t for t in spark_world.transfers)


def test_stream_quarantines_like_batch(streamed, lake):
    stream_settings, _ = streamed
    _, report = lake
    assert (
        len(read_pandas(stream_settings, "silver", "quarantine"))
        == report.silver["silver.quarantine"]
    )


def test_stream_alerts_are_the_closed_batch_windows(streamed, lake):
    stream_settings, _ = streamed
    batch_settings, _ = lake
    key = ["account_id", "window_start"]
    stream = read_pandas(stream_settings, "gold", "mule_alerts").set_index(key).sort_index()
    batch = read_pandas(batch_settings, "gold", "mule_alerts").set_index(key).sort_index()
    assert set(stream.index) <= set(batch.index)  # only windows closed by the watermark
    assert len(stream) >= 0.9 * len(batch)
    common = stream.index
    cols = ["inflow_cents", "outflow_cents", "n_in", "n_out"]
    assert (stream.loc[common, cols].values == batch.loc[common, cols].values).all()


def test_claims_are_traced_as_they_arrive(spark, streamed, lake):
    from rastro.domain import TrackingParams
    from rastro.spark.jobs import run_trace_batch

    stream_settings, _ = streamed
    batch_settings, _ = lake
    run_trace_batch(spark, batch_settings, TrackingParams())
    cols = ["claim_id", "rule", "rank", "account", "amount_cents"]
    stream = read_pandas(stream_settings, "gold", "infraction_recommendations_stream")
    batch = read_pandas(batch_settings, "gold", "infraction_recommendations")
    rules = [AllocationRule.LIBR.value, AllocationRule.FIFO.value]
    batch = batch[batch.rule.isin(rules)]
    assert sorted(map(tuple, stream[cols].values.tolist())) == sorted(
        map(tuple, batch[cols].values.tolist())
    )
