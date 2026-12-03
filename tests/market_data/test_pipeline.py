"""End-to-end: publisher, client, strategies, aggregator and CSV, plus graceful shutdown."""

from __future__ import annotations

import asyncio
import csv
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

from market_data.config import ConsumerConfig, PublisherConfig, ReconnectConfig
from market_data.csv_storage import CANDLE_HEADER
from market_data.market_data_publisher import MarketDataPublisher, TickGenerator
from market_data.pipeline import MarketDataPipeline
from market_data.strategies import LoggingStrategy
from market_data.tick_validator import TickValidator


async def wait_until(predicate, timeout: float = 5.0) -> None:  # type: ignore[no-untyped-def]
    for _ in range(int(timeout / 0.02)):
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not met in time")


async def test_end_to_end_pipeline_persists_candles_and_shuts_down_gracefully(tmp_path: Path) -> None:
    csv_path = tmp_path / "candles" / "ohlc_candles.csv"
    publisher_config = PublisherConfig(port=0, tick_interval_s=0.005, seed=42)  # fault injection left ON
    async with MarketDataPublisher(publisher_config) as publisher:
        consumer_config = ConsumerConfig(
            url=publisher.url,
            reconnect=ReconnectConfig(initial_delay_s=0.05, max_delay_s=0.2),
            candle_interval=timedelta(seconds=1),  # short candles keep the test fast
            allowed_lateness=timedelta(milliseconds=200),
            idle_finalise_grace=None,
            candles_csv_path=csv_path,
        )
        infy = LoggingStrategy("INFY-Strategy", {"INFY"}, log_every=1000)
        tcs = LoggingStrategy("TCS-Strategy", {"TCS"}, log_every=1000)
        pipeline = MarketDataPipeline(consumer_config, [infy, tcs])
        await pipeline.start()
        await wait_until(lambda: pipeline.storage.rows_written >= 4, timeout=10)
        await pipeline.stop()

    # One upstream connection served both strategies.
    assert pipeline.client.stats.connections == 1
    assert {t.instrument for t in infy.received} == {"INFY"}
    assert {t.instrument for t in tcs.received} == {"TCS"}
    assert infy.tick_count > 0 and tcs.tick_count > 0

    with csv_path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert tuple(rows[0].keys()) == CANDLE_HEADER
    keys = [(r["instrument"], r["timestamp"]) for r in rows]
    assert len(keys) == len(set(keys)), "duplicate candle rows"
    for row in rows:
        o, h, lo, c = (float(row[k]) for k in ("open", "high", "low", "close"))
        assert lo <= min(o, c) <= max(o, c) <= h
        assert int(row["volume"]) > 0
    # Graceful shutdown flushed every open candle.
    assert pipeline.aggregator.open_candle_count() == 0
    assert pipeline.storage.pending_count == 0
    assert pipeline.aggregator.stats.candles_finalised == len(rows)


async def test_pipeline_stop_flushes_open_candles(tmp_path: Path) -> None:
    csv_path = tmp_path / "c.csv"
    config = PublisherConfig(port=0, tick_interval_s=0.005, malformed_ratio=0, duplicate_ratio=0, out_of_order_ratio=0)
    async with MarketDataPublisher(config) as publisher:
        pipeline = MarketDataPipeline(ConsumerConfig(url=publisher.url, candles_csv_path=csv_path))
        await pipeline.start()
        await wait_until(lambda: pipeline.client.stats.ticks_accepted >= 20)
        assert pipeline.storage.rows_written == 0  # one-minute candles are still open
        await pipeline.stop()
        await pipeline.stop()  # calling stop twice is safe
    assert pipeline.storage.rows_written >= 1
    assert csv_path.exists()


def test_tick_generator_output_passes_validation() -> None:
    generator = TickGenerator(PublisherConfig(), random.Random(0))
    validator = TickValidator()
    for _ in range(500):
        tick = generator.next_tick(datetime.now(UTC))
        parsed = validator.parse(json.dumps(tick.to_message()))
        assert parsed.instrument == tick.instrument
        assert parsed.ltp == tick.ltp
        assert parsed.ltp % PublisherConfig().tick_size == 0
