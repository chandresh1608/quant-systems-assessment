"""WebSocket client: streaming, malformed messages, reconnection with backoff and graceful shutdown."""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest
from websockets.asyncio.server import Server, ServerConnection, serve

from market_data.config import ConsumerConfig, PublisherConfig, ReconnectConfig
from market_data.market_data_publisher import MarketDataPublisher
from market_data.models import Tick
from market_data.websocket_client import BackoffPolicy, MarketDataClient

FAST_RECONNECT = ReconnectConfig(initial_delay_s=0.05, max_delay_s=0.2, jitter_ratio=0.0)


def tick_message(instrument: str = "INFY", ltq: int = 1) -> str:
    return json.dumps({"instrument": instrument, "timestamp": "2026-11-17T09:15:00.125Z", "ltp": 1500.5, "ltq": ltq})


class ScriptedServer:
    """Test server: on each connection it sends that connection's scripted messages, then closes."""

    def __init__(self, scripts: list[list[str]]) -> None:
        self.scripts = scripts
        self.connections = 0
        self.server: Server | None = None

    async def handler(self, ws: ServerConnection) -> None:
        index = self.connections
        self.connections += 1
        script = self.scripts[index] if index < len(self.scripts) else []
        for message in script:
            await ws.send(message)
        if index < len(self.scripts) - 1:
            await ws.close()  # drop the client, which must reconnect
        else:
            await ws.wait_closed()  # last script: stay connected

    @property
    def url(self) -> str:
        assert self.server is not None
        port = self.server.sockets[0].getsockname()[1]
        return f"ws://127.0.0.1:{port}"


@pytest.fixture
async def scripted() -> AsyncIterator[ScriptedServer]:
    holder = ScriptedServer([])
    holder.server = await serve(holder.handler, "127.0.0.1", 0)
    yield holder
    holder.server.close()
    await holder.server.wait_closed()


class Collector:
    def __init__(self) -> None:
        self.ticks: list[Tick] = []
        self.arrived = asyncio.Event()
        self.expected = 0

    async def __call__(self, tick: Tick) -> None:
        self.ticks.append(tick)
        if len(self.ticks) >= self.expected:
            self.arrived.set()


def make_client(url: str, collector: Collector, **reconnect: object) -> MarketDataClient:
    # A short open timeout keeps "connection refused" fast on Windows, where a refused
    # localhost connect otherwise takes about 2s because of SYN retries.
    config = ConsumerConfig(url=url, reconnect=replace(FAST_RECONNECT, **reconnect), open_timeout_s=0.5)
    return MarketDataClient(url, collector, config=config)


async def run_until(client: MarketDataClient, collector: Collector, expected: int) -> asyncio.Task[None]:
    collector.expected = expected
    task = asyncio.create_task(client.run())
    await asyncio.wait_for(collector.arrived.wait(), timeout=5)
    return task


async def test_receives_and_parses_ticks_for_multiple_instruments(scripted: ScriptedServer) -> None:
    scripted.scripts = [[tick_message(s) for s in ("INFY", "TCS", "RELIANCE", "WIPRO")]]
    collector = Collector()
    client = make_client(scripted.url, collector)
    task = await run_until(client, collector, 4)
    assert [t.instrument for t in collector.ticks] == ["INFY", "TCS", "RELIANCE", "WIPRO"]
    await client.stop()
    await asyncio.wait_for(task, timeout=5)


async def test_malformed_messages_are_skipped_without_dropping_connection(scripted: ScriptedServer) -> None:
    scripted.scripts = [["garbage", tick_message(ltq=1), '{"instrument": ""}', "[]", tick_message(ltq=2)]]
    collector = Collector()
    client = make_client(scripted.url, collector)
    task = await run_until(client, collector, 2)
    assert [t.ltq for t in collector.ticks] == [1, 2]
    assert client.stats.messages_rejected == 3
    assert client.stats.connections == 1
    await client.stop()
    await asyncio.wait_for(task, timeout=5)


async def test_reconnects_after_server_drops_connection(scripted: ScriptedServer) -> None:
    scripted.scripts = [[tick_message(ltq=1)], [tick_message(ltq=2)], [tick_message(ltq=3)]]
    collector = Collector()
    client = make_client(scripted.url, collector)
    task = await run_until(client, collector, 3)
    assert [t.ltq for t in collector.ticks] == [1, 2, 3]
    assert client.stats.connections == 3
    assert scripted.connections == 3
    await client.stop()
    await asyncio.wait_for(task, timeout=5)


async def test_reconnects_when_server_starts_later() -> None:
    # Reserve a free port, then start the server only after the client has failed a few times.
    probe = await serve(lambda ws: ws.wait_closed(), "127.0.0.1", 0)
    port = probe.sockets[0].getsockname()[1]
    probe.close()
    await probe.wait_closed()

    collector = Collector()
    collector.expected = 1
    client = make_client(f"ws://127.0.0.1:{port}", collector)
    task = asyncio.create_task(client.run())
    await asyncio.sleep(0.3)
    assert client.stats.connections == 0

    async def handler(ws: ServerConnection) -> None:
        await ws.send(tick_message())
        await ws.wait_closed()

    server = await serve(handler, "127.0.0.1", port)
    try:
        await asyncio.wait_for(collector.arrived.wait(), timeout=5)
        assert client.stats.connections == 1
    finally:
        await client.stop()
        await asyncio.wait_for(task, timeout=5)
        server.close()
        await server.wait_closed()


async def test_gives_up_after_max_attempts() -> None:
    collector = Collector()
    client = make_client("ws://127.0.0.1:9", collector, max_attempts=2)  # port 9 (discard): nothing is listening
    await asyncio.wait_for(client.run(), timeout=10)
    assert client.stats.connections == 0


async def test_stop_during_backoff_returns_promptly() -> None:
    collector = Collector()
    client = make_client("ws://127.0.0.1:9", collector, initial_delay_s=30.0, max_delay_s=30.0)
    task = asyncio.create_task(client.run())
    await asyncio.sleep(0.3)  # the first attempt failed; the client is now in a 30s backoff
    await client.stop()
    await asyncio.wait_for(task, timeout=3)


async def test_stop_interrupts_a_hanging_handshake() -> None:
    """A server that accepts TCP but never finishes the WebSocket handshake must not delay shutdown."""
    accepted = asyncio.Event()
    writers: list[asyncio.StreamWriter] = []

    async def silent(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        accepted.set()

    server = await asyncio.start_server(silent, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    collector = Collector()
    url = f"ws://127.0.0.1:{port}"
    client = MarketDataClient(url, collector, config=ConsumerConfig(url=url, open_timeout_s=30.0, reconnect=FAST_RECONNECT))
    task = asyncio.create_task(client.run())
    try:
        await asyncio.wait_for(accepted.wait(), timeout=5)
        loop = asyncio.get_running_loop()
        started = loop.time()
        await client.stop()
        await asyncio.wait_for(task, timeout=2)
        assert loop.time() - started < 1.0
        assert client.stats.connections == 0
    finally:
        for writer in writers:
            writer.close()
        server.close()
        await server.wait_closed()


async def test_graceful_disconnect_from_live_publisher() -> None:
    config = PublisherConfig(port=0, tick_interval_s=0.01, malformed_ratio=0, duplicate_ratio=0, out_of_order_ratio=0, seed=1)
    async with MarketDataPublisher(config) as publisher:
        collector = Collector()
        client = make_client(publisher.url, collector)
        task = await run_until(client, collector, 10)
        assert publisher.client_count == 1
        await client.stop()
        await asyncio.wait_for(task, timeout=5)
        assert client.stats.disconnections == 1
        for _ in range(100):
            if publisher.client_count == 0:
                break
            await asyncio.sleep(0.01)
        assert publisher.client_count == 0


async def test_handler_exception_does_not_drop_connection(scripted: ScriptedServer) -> None:
    scripted.scripts = [[tick_message(ltq=1), tick_message(ltq=2)]]
    seen: list[int] = []
    done = asyncio.Event()

    async def flaky(tick: Tick) -> None:
        seen.append(tick.ltq)
        if tick.ltq == 1:
            raise RuntimeError("downstream bug")
        done.set()

    client = MarketDataClient(scripted.url, flaky, config=ConsumerConfig(url=scripted.url, reconnect=FAST_RECONNECT))
    task = asyncio.create_task(client.run())
    await asyncio.wait_for(done.wait(), timeout=5)
    assert seen == [1, 2]
    assert client.stats.handler_errors == 1
    assert client.stats.connections == 1
    await client.stop()
    await asyncio.wait_for(task, timeout=5)


def test_backoff_grows_exponentially_and_is_capped() -> None:
    policy = BackoffPolicy(ReconnectConfig(initial_delay_s=0.5, max_delay_s=8, multiplier=2, jitter_ratio=0))
    assert [policy.delay(a) for a in range(7)] == [0.5, 1.0, 2.0, 4.0, 8.0, 8.0, 8.0]


def test_backoff_jitter_stays_within_bounds() -> None:
    policy = BackoffPolicy(ReconnectConfig(initial_delay_s=1, max_delay_s=10, jitter_ratio=0.2), random.Random(3))
    delays = [policy.delay(0) for _ in range(500)]
    assert all(0.8 <= d <= 1.2 for d in delays)
    assert len(set(delays)) > 1


@pytest.mark.parametrize(
    "bad",
    [
        ReconnectConfig(initial_delay_s=0),
        ReconnectConfig(initial_delay_s=5, max_delay_s=1),
        ReconnectConfig(multiplier=0.5),
        ReconnectConfig(jitter_ratio=1.0),
    ],
)
def test_backoff_rejects_invalid_config(bad: ReconnectConfig) -> None:
    with pytest.raises(ValueError):
        BackoffPolicy(bad)
