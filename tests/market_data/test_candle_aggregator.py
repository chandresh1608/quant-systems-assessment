"""OHLC aggregation: values, boundaries, duplicates, out-of-order and late ticks."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from market_data.candle_aggregator import CandleAggregator, TickDisposition
from market_data.models import Candle, Tick
from tests.market_data.conftest import BASE, make_tick


@pytest.fixture
def agg() -> CandleAggregator:
    return CandleAggregator(interval=timedelta(minutes=1), allowed_lateness=timedelta(seconds=2))


def feed(agg: CandleAggregator, ticks: list[Tick]) -> list[Candle]:
    out: list[Candle] = []
    for tick in ticks:
        out.extend(agg.add(tick).completed)
    return out


def test_ohlc_and_volume_for_single_candle(agg: CandleAggregator) -> None:
    feed(
        agg,
        [
            make_tick(seconds=0.1, ltp="100", ltq=10),
            make_tick(seconds=10, ltp="105", ltq=5),
            make_tick(seconds=20, ltp="98", ltq=7),
            make_tick(seconds=59.9, ltp="101", ltq=3),
        ],
    )
    [candle] = agg.flush()
    assert candle.start == BASE
    assert (candle.open, candle.high, candle.low, candle.close) == (
        Decimal("100"),
        Decimal("105"),
        Decimal("98"),
        Decimal("101"),
    )
    assert candle.volume == 25
    assert candle.tick_count == 4


def test_minute_boundary_is_half_open(agg: CandleAggregator) -> None:
    feed(agg, [make_tick(seconds=59.999, ltp="100"), make_tick(seconds=60.0, ltp="200")])
    candles = agg.flush()
    assert [c.start for c in candles] == [BASE, BASE + timedelta(minutes=1)]
    assert candles[0].close == Decimal("100")
    assert candles[1].open == Decimal("200")


def test_candle_not_finalised_until_lateness_elapsed(agg: CandleAggregator) -> None:
    assert feed(agg, [make_tick(seconds=30), make_tick(seconds=61.0)]) == []  # watermark 59.0
    assert feed(agg, [make_tick(seconds=61.999)]) == []  # watermark 59.999
    completed = feed(agg, [make_tick(seconds=62.0, ltp="7")])  # watermark 60.0, so the 09:15 candle closes
    assert [c.start for c in completed] == [BASE]


def test_buckets_use_exchange_time_and_utc(agg: CandleAggregator) -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    # 20:15:30 IST == 14:45:30 UTC; the candle must be the UTC-aligned 14:45 bucket.
    agg.add(Tick("INFY", datetime(2026, 11, 17, 20, 15, 30, tzinfo=ist), Decimal("1"), 1))
    [candle] = agg.flush()
    assert candle.start == datetime(2026, 11, 17, 14, 45, tzinfo=UTC)
    assert candle.start.utcoffset() == timedelta(0)


def test_multiple_instruments_are_independent(agg: CandleAggregator) -> None:
    feed(
        agg,
        [
            make_tick("INFY", 1, "100", 1),
            make_tick("TCS", 2, "3500", 2),
            make_tick("INFY", 3, "110", 3),
            make_tick("TCS", 4, "3490", 4),
        ],
    )
    # An INFY tick far in the future must not close TCS's candle (each instrument has its own watermark).
    completed = feed(agg, [make_tick("INFY", 200, "120", 1)])
    assert [(c.instrument, c.start) for c in completed] == [("INFY", BASE)]
    assert completed[0].volume == 4
    remaining = {c.instrument: c for c in agg.flush()}
    assert remaining["TCS"].volume == 6
    assert (remaining["TCS"].open, remaining["TCS"].close) == (Decimal("3500"), Decimal("3490"))


def test_duplicate_tick_is_ignored(agg: CandleAggregator) -> None:
    tick = make_tick(seconds=5, ltp="100", ltq=10)
    assert agg.add(tick).disposition is TickDisposition.ACCEPTED
    assert agg.add(tick).disposition is TickDisposition.DUPLICATE
    # Same timestamp but a different trade (different qty) is not a duplicate.
    assert agg.add(make_tick(seconds=5, ltp="100", ltq=11)).disposition is TickDisposition.ACCEPTED
    [candle] = agg.flush()
    assert candle.volume == 21
    assert agg.stats.duplicates == 1


def test_out_of_order_within_lateness_gives_correct_open_and_close(agg: CandleAggregator) -> None:
    # Exchange order: 10s@100, 20s@110, 30s@90, 40s@105. Arrival order is shuffled.
    arrivals = [
        make_tick(seconds=20, ltp="110"),
        make_tick(seconds=40, ltp="105"),
        make_tick(seconds=10, ltp="100"),  # earliest: must become the open
        make_tick(seconds=30, ltp="90"),  # arrives last but is not the latest: must not become the close
    ]
    results = [agg.add(t).disposition for t in arrivals]
    assert results == [TickDisposition.ACCEPTED] * 4
    [candle] = agg.flush()
    assert (candle.open, candle.high, candle.low, candle.close) == (
        Decimal("100"),
        Decimal("110"),
        Decimal("90"),
        Decimal("105"),
    )


def test_late_tick_from_previous_minute_within_lateness_is_accepted(agg: CandleAggregator) -> None:
    feed(agg, [make_tick(seconds=58, ltp="100"), make_tick(seconds=61, ltp="200")])
    # 09:15:59.5 arrives after 09:16:01 but within the 2s lateness window.
    assert agg.add(make_tick(seconds=59.5, ltp="150", ltq=4)).disposition is TickDisposition.ACCEPTED
    first, second = agg.flush()
    assert first.close == Decimal("150")
    assert first.volume == 5
    assert second.open == Decimal("200")


def test_tick_after_finalisation_is_rejected_and_candle_unchanged(agg: CandleAggregator) -> None:
    completed = feed(agg, [make_tick(seconds=30, ltp="100", ltq=1), make_tick(seconds=63, ltp="101")])
    [closed] = completed
    result = agg.add(make_tick(seconds=45, ltp="999", ltq=50))
    assert result.disposition is TickDisposition.LATE
    assert result.completed == []
    assert agg.stats.late == 1
    assert closed.high == Decimal("100") and closed.volume == 1  # the finalised candle is immutable
    # Nothing for 09:15 is ever produced again.
    assert all(c.start != BASE for c in agg.flush())


def test_equal_timestamps_use_arrival_order(agg: CandleAggregator) -> None:
    feed(agg, [make_tick(seconds=0, ltp="1", ltq=1), make_tick(seconds=0, ltp="2", ltq=2)])
    [candle] = agg.flush()
    assert candle.open == Decimal("1")  # first arrival wins on an open tie
    assert candle.close == Decimal("2")  # last arrival wins on a close tie


def test_gap_minutes_produce_no_empty_candles_and_close_in_order(agg: CandleAggregator) -> None:
    completed = feed(
        agg,
        [make_tick(seconds=0), make_tick(seconds=65), make_tick(seconds=125), make_tick(seconds=600)],
    )
    assert [c.start for c in completed] == [BASE, BASE + timedelta(minutes=1), BASE + timedelta(minutes=2)]


def test_finalise_until_closes_idle_instruments_and_blocks_late_ticks(agg: CandleAggregator) -> None:
    feed(agg, [make_tick("WIPRO", 10, "450")])
    assert agg.finalise_until(BASE + timedelta(seconds=59)) == []
    [candle] = agg.finalise_until(BASE + timedelta(seconds=60))
    assert candle.instrument == "WIPRO"
    assert agg.add(make_tick("WIPRO", 20, "451")).disposition is TickDisposition.LATE
    assert agg.add(make_tick("WIPRO", 61, "452")).disposition is TickDisposition.ACCEPTED


def test_flush_empties_state_and_later_ticks_for_flushed_minute_are_late(agg: CandleAggregator) -> None:
    feed(agg, [make_tick(seconds=1), make_tick("TCS", seconds=2)])
    assert len(agg.flush()) == 2
    assert agg.open_candle_count() == 0
    assert agg.flush() == []
    assert agg.add(make_tick(seconds=3)).disposition is TickDisposition.LATE


def test_zero_lateness_finalises_on_first_tick_of_next_minute() -> None:
    agg = CandleAggregator(allowed_lateness=timedelta(0))
    assert feed(agg, [make_tick(seconds=59.999)]) == []
    assert [c.start for c in feed(agg, [make_tick(seconds=60)])] == [BASE]


def test_invalid_configuration_rejected() -> None:
    with pytest.raises(ValueError):
        CandleAggregator(interval=timedelta(0))
    with pytest.raises(ValueError):
        CandleAggregator(allowed_lateness=timedelta(seconds=-1))
