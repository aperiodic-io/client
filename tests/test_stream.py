"""Live streaming client against a local fake of the stream service.

The fake runs ``websockets.sync.server`` in a thread. It refuses handshakes
without the right ``X-API-KEY``, acknowledges the subscribe frame (rejecting
the channels a test lists), then plays a per-connection script: data,
heartbeat or error frames, and a close or a dropped socket to exercise
reconnects.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import warnings
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from itertools import islice
from pathlib import Path

import pytest

import aperiodic
from aperiodic import (
    AperiodicDataError,
    APIError,
    StreamClosedError,
    StreamMessage,
    StreamSubscriptionError,
    StreamWarning,
)
from aperiodic.endpoints import stream as stream_module

websockets_server = pytest.importorskip("websockets.sync.server")
from websockets.exceptions import ConnectionClosed  # noqa: E402

API_KEY = "test-key"
SYMBOL = "perpetual-BTC-USDT:USDT"
OHLCV = "ohlcv.binance-futures.1m"
OPEN_INTEREST = "open_interest.okx-perps.1m"

Script = Callable[..., None]


def _name(channel: str | dict) -> str:
    if isinstance(channel, str):
        return channel
    return f"{channel['dataset']}.{channel['exchange']}.{channel['interval']}"


def _row(channel: str, time: int, *, snapshot: bool = False) -> str:
    frame: dict = {"channel": channel, "data": {"symbol": SYMBOL, "time": time}}
    if snapshot:
        frame["snapshot"] = True
    return json.dumps(frame)


def _hold(ws, granted: list[str]) -> None:
    """Default script: acknowledge, then send nothing."""


class FakeStreamServer:
    def __init__(self) -> None:
        self.url = ""
        self.refuse: tuple[int, str] | None = None
        self.refuse_next: list[tuple[int, str]] = []
        self.reject: dict[str, str] = {}
        self.scripts: list[Script] = []
        self.requests: list = []
        self.subscribes: list[dict] = []
        self.client_close_codes: list[int | None] = []
        self.client_closed = threading.Event()
        # Subscribes refused as busy before one is acknowledged.
        self.busy = 0

    def process_request(self, connection, request):
        self.requests.append(request)
        if request.headers.get("X-API-KEY") != API_KEY:
            return connection.respond(401, json.dumps({"error": "Invalid API key"}))
        if self.refuse is not None:
            status, message = self.refuse
            return connection.respond(status, json.dumps({"error": message}))
        if self.refuse_next:
            status, message = self.refuse_next.pop(0)
            return connection.respond(status, json.dumps({"error": message}))
        return None

    def handler(self, ws) -> None:
        index = len(self.subscribes)
        frame = json.loads(ws.recv())
        self.subscribes.append(frame)
        while self.busy > 0:
            self.busy -= 1
            ws.send(
                json.dumps(
                    {
                        "op": "error",
                        "id": frame["id"],
                        "code": "limit_exceeded",
                        "message": "Too many replays are running at once",
                    }
                )
            )
            frame = json.loads(ws.recv())
            self.subscribes.append(frame)
        names = [_name(channel) for channel in frame["channels"]]
        ws.send(
            json.dumps(
                {
                    "op": "subscribed",
                    "id": frame["id"],
                    "channels": [n for n in names if n not in self.reject],
                    "rejected": [
                        {"channel": n, "code": self.reject[n], "message": "nope"}
                        for n in names
                        if n in self.reject
                    ],
                }
            )
        )
        script = (
            self.scripts[min(index, len(self.scripts) - 1)] if self.scripts else _hold
        )
        script(ws, names)
        try:
            while True:
                ws.recv()
        except ConnectionClosed as exc:
            self.client_close_codes.append(exc.rcvd.code if exc.rcvd else None)
            self.client_closed.set()


@pytest.fixture
def server():
    fake = FakeStreamServer()
    with websockets_server.serve(
        fake.handler, "127.0.0.1", 0, process_request=fake.process_request
    ) as srv:
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        fake.url = f"ws://127.0.0.1:{srv.socket.getsockname()[1]}/v1/stream"
        yield fake


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(stream_module, "_reconnect_delay", lambda attempt: 0.0)


def _stream(server: FakeStreamServer, **kwargs):
    params = {
        "dataset": "ohlcv",
        "exchange": "binance-futures",
        "interval": "1m",
        "symbols": [SYMBOL],
        "stream_url": server.url,
    }
    return aperiodic.stream(kwargs.pop("api_key", API_KEY), **{**params, **kwargs})


def _take(stream, count: int) -> list[StreamMessage]:
    with stream:
        return list(islice(stream, count))


# ---------------------------------------------------------------------------
# Handshake and subscribe
# ---------------------------------------------------------------------------


def test_key_goes_in_the_header_not_the_url(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_stream(server), 1)

    [request] = server.requests
    assert request.headers["X-API-KEY"] == API_KEY
    assert API_KEY not in request.path


def test_cloudflare_access_headers_are_sent_when_set(server, monkeypatch):
    monkeypatch.setenv("CF_ACCESS_CLIENT_ID", "client-id")
    monkeypatch.setenv("CF_ACCESS_CLIENT_SECRET", "client-secret")
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_stream(server), 1)

    headers = server.requests[0].headers
    assert headers["CF-Access-Client-Id"] == "client-id"
    assert headers["CF-Access-Client-Secret"] == "client-secret"


def test_sends_one_subscribe_with_the_channel_object_and_extra_channels(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_stream(server, channels=[OPEN_INTEREST]), 1)

    [frame] = server.subscribes
    assert frame["op"] == "subscribe"
    assert isinstance(frame["id"], str)
    assert frame["channels"] == [
        {
            "dataset": "ohlcv",
            "exchange": "binance-futures",
            "interval": "1m",
            "symbols": [SYMBOL],
        },
        OPEN_INTEREST,
    ]


def test_symbols_are_omitted_when_not_given(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_stream(server, symbols=None), 1)

    assert "symbols" not in server.subscribes[0]["channels"][0]


def test_channels_alone_are_enough(server):
    server.scripts = [lambda ws, names: ws.send(_row(OPEN_INTEREST, 1))]

    stream = aperiodic.stream(API_KEY, channels=[OPEN_INTEREST], stream_url=server.url)
    [message] = _take(stream, 1)

    assert server.subscribes[0]["channels"] == [OPEN_INTEREST]
    assert message.channel == OPEN_INTEREST


def test_no_channel_is_refused_before_connecting(server):
    with pytest.raises(AperiodicDataError):
        aperiodic.stream(API_KEY, stream_url=server.url)
    with pytest.raises(AperiodicDataError):
        aperiodic.stream(API_KEY, dataset="ohlcv", stream_url=server.url)
    assert server.requests == []


# ---------------------------------------------------------------------------
# Messages
# ---------------------------------------------------------------------------


def test_yields_rows_and_skips_heartbeats_and_pongs(server):
    def script(ws, names):
        ws.send(json.dumps({"op": "heartbeat", "time": 1791210600000}))
        ws.send(_row(OHLCV, 1))
        ws.send(json.dumps({"op": "pong", "id": "p1"}))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    messages = _take(_stream(server), 2)

    assert messages == [
        StreamMessage(
            channel=OHLCV, data={"symbol": SYMBOL, "time": 1}, snapshot=False
        ),
        StreamMessage(
            channel=OHLCV, data={"symbol": SYMBOL, "time": 2}, snapshot=False
        ),
    ]


def test_snapshots_are_flagged(server):
    def script(ws, names):
        ws.send(_row(OHLCV, 1, snapshot=True))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    messages = _take(_stream(server), 2)

    assert [m.snapshot for m in messages] == [True, False]


def test_snapshots_are_dropped_when_not_wanted(server):
    def script(ws, names):
        ws.send(_row(OHLCV, 1, snapshot=True))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    [message] = _take(_stream(server, snapshot=False), 1)

    assert message.data["time"] == 2


def test_error_frames_warn_and_the_stream_goes_on(server):
    def script(ws, names):
        ws.send(
            json.dumps(
                {
                    "op": "error",
                    "code": "limit_exceeded",
                    "message": "At most 10 control frames per second",
                }
            )
        )
        ws.send(_row(OHLCV, 1))

    server.scripts = [script]

    with pytest.warns(StreamWarning, match="limit_exceeded"):
        [message] = _take(_stream(server), 1)

    assert message.data["time"] == 1


def test_the_ack_is_exposed(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]
    stream = _stream(server)

    assert stream.subscription is None
    _take(stream, 1)

    assert stream.subscription is not None
    assert stream.subscription.channels == (OHLCV,)
    assert stream.subscription.rejected == ()


# ---------------------------------------------------------------------------
# Rejections
# ---------------------------------------------------------------------------


def test_partial_rejection_warns_and_streams_the_rest(server):
    server.reject = {OPEN_INTEREST: "not_entitled"}
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]
    stream = _stream(server, channels=[OPEN_INTEREST])

    with pytest.warns(
        StreamWarning, match=r"open_interest\.okx-perps\.1m.*not_entitled"
    ):
        [message] = _take(stream, 1)

    assert message.channel == OHLCV
    assert stream.subscription.channels == (OHLCV,)
    [rejection] = stream.subscription.rejected
    assert rejection.channel == OPEN_INTEREST
    assert rejection.code == "not_entitled"
    assert rejection.message == "nope"


def test_total_rejection_raises_with_the_rejections(server):
    server.reject = {OHLCV: "not_live", OPEN_INTEREST: "unknown_channel"}

    with pytest.raises(StreamSubscriptionError) as info:
        _take(_stream(server, channels=[OPEN_INTEREST]), 1)

    assert [(r.channel, r.code) for r in info.value.rejected] == [
        (OHLCV, "not_live"),
        (OPEN_INTEREST, "unknown_channel"),
    ]
    assert "not_live" in str(info.value)


def test_server_unsubscribing_every_channel_ends_the_stream(server):
    def script(ws, names):
        ws.send(_row(OHLCV, 1))
        ws.send(
            json.dumps(
                {
                    "op": "unsubscribed",
                    "channels": [OHLCV],
                    "rejected": [
                        {
                            "channel": OHLCV,
                            "code": "not_entitled",
                            "message": "Plan changed",
                        }
                    ],
                }
            )
        )

    server.scripts = [script]

    with _stream(server) as stream:
        iterator = iter(stream)
        assert next(iterator).data["time"] == 1
        with pytest.raises(StreamSubscriptionError, match="not_entitled"):
            next(iterator)


# ---------------------------------------------------------------------------
# Refused handshakes
# ---------------------------------------------------------------------------


def test_bad_key_raises_api_error_401(server):
    with pytest.raises(APIError) as info:
        _take(_stream(server, api_key="wrong-key"), 1)

    assert info.value.status_code == 401
    assert info.value.message == "Invalid API key"
    assert len(server.requests) == 1


def _save_key(monkeypatch, tmp_path: Path, key: str) -> None:
    monkeypatch.setenv("APERIODIC_CONFIG_DIR", str(tmp_path))
    monkeypatch.delenv("APERIODIC_API_KEY", raising=False)
    (tmp_path / "credentials").write_text(json.dumps({"api_key": key}))


def _keyless_stream(server: FakeStreamServer):
    return aperiodic.stream(
        dataset="ohlcv",
        exchange="binance-futures",
        interval="1m",
        symbols=[SYMBOL],
        stream_url=server.url,
    )


def test_stream_uses_the_saved_key_when_none_is_passed(server, monkeypatch, tmp_path):
    _save_key(monkeypatch, tmp_path, API_KEY)
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_keyless_stream(server), 1)

    [request] = server.requests
    assert request.headers["X-API-KEY"] == API_KEY


def test_a_rejected_saved_key_says_to_log_in_again(server, monkeypatch, tmp_path):
    _save_key(monkeypatch, tmp_path, "revoked-key")

    with pytest.raises(APIError) as info:
        _take(_keyless_stream(server), 1)

    assert info.value.status_code == 401
    assert str(tmp_path / "credentials") in info.value.message
    assert "was rejected (revoked?)" in info.value.message
    assert "aperiodic.login()" in info.value.message


@pytest.mark.parametrize(
    ("status", "message"),
    [
        (403, "Your plan does not include live data"),
        (429, "maxConnections reached"),
        (426, "Upgrade required"),
    ],
)
def test_refused_first_handshake_is_final(server, status, message):
    server.refuse = (status, message)

    with pytest.raises(APIError) as info:
        _take(_stream(server, reconnect=True), 1)

    assert info.value.status_code == status
    assert info.value.message == message
    assert len(server.requests) == 1


# ---------------------------------------------------------------------------
# Reconnects and closes
# ---------------------------------------------------------------------------


def _drop_socket(ws, names):
    ws.send(_row(OHLCV, 1))
    ws.socket.shutdown(socket.SHUT_RDWR)


def _restart(ws, names):
    ws.send(_row(OHLCV, 1))
    ws.close(1012, "service restart")


def _drain(ws, names):
    ws.send(_row(OHLCV, 1))
    ws.close(1000, "draining")


@pytest.mark.parametrize(
    "script", [_drop_socket, _restart, _drain], ids=["dropped", "1012", "1000"]
)
def test_reconnects_and_resubscribes(server, script):
    server.scripts = [script, lambda ws, names: ws.send(_row(OHLCV, 2))]

    with pytest.warns(StreamWarning, match="reconnecting"):
        messages = _take(_stream(server, channels=[OPEN_INTEREST]), 2)

    assert [m.data["time"] for m in messages] == [1, 2]
    assert len(server.subscribes) == 2
    first, again = server.subscribes[0]["channels"], server.subscribes[1]["channels"]
    assert [_name(c) for c in again] == [_name(c) for c in first]
    assert again[0]["symbols"] == [SYMBOL]
    # The reconnect replays from the newest bar received, and from just before
    # the last subscribe on a channel that delivered none.
    assert again[0]["since"] == 1_000
    assert isinstance(again[1]["since"], int)


def test_rejected_resubscribe_after_reconnect_raises(server):
    def downgrade(ws, names):
        ws.send(_row(OHLCV, 1))
        server.reject = {OHLCV: "not_entitled"}
        ws.close(1012)

    server.scripts = [downgrade, _hold]

    with pytest.raises(StreamSubscriptionError), pytest.warns(StreamWarning):
        _take(_stream(server), 2)


def test_no_reconnect_when_disabled(server):
    server.scripts = [_restart]

    with pytest.raises(StreamClosedError) as info:
        _take(_stream(server, reconnect=False), 2)

    assert info.value.code == 1012
    assert len(server.subscribes) == 1


@pytest.mark.parametrize("code", [4001, 4003, 1008])
def test_terminal_close_codes_are_not_reconnected(server, code):
    def close(ws, names):
        ws.send(_row(OHLCV, 1))
        ws.close(code, "Plan lapsed")

    server.scripts = [close]

    with pytest.raises(StreamClosedError) as info:
        _take(_stream(server, reconnect=True), 2)

    assert info.value.code == code
    assert info.value.reason == "Plan lapsed"
    assert len(server.subscribes) == 1


def test_breaking_out_closes_the_socket(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    for _message in _stream(server):
        break

    assert server.client_closed.wait(5)
    assert server.client_close_codes == [1000]


def test_closing_the_stream_closes_the_socket(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    with _stream(server) as stream:
        next(iter(stream))

    assert server.client_closed.wait(5)
    assert server.client_close_codes == [1000]


# ---------------------------------------------------------------------------
# Environment
# ---------------------------------------------------------------------------


def test_pyodide_is_not_supported(monkeypatch):
    monkeypatch.setattr(sys, "platform", "emscripten")

    with pytest.raises(AperiodicDataError, match="Pyodide"):
        aperiodic.stream(API_KEY, channels=[OHLCV])


def test_missing_extra_points_at_the_install(monkeypatch):
    monkeypatch.setattr(stream_module, "_HAS_WEBSOCKETS", False)

    with pytest.raises(ImportError, match=r"pip install aperiodic\[stream\]"):
        aperiodic.stream(API_KEY, channels=[OHLCV])


def test_stream_url_can_be_overridden_from_the_environment():
    def default_url(env: dict[str, str]) -> str:
        return subprocess.run(
            [
                sys.executable,
                "-c",
                "from aperiodic.config import DEFAULT_STREAM_URL; print(DEFAULT_STREAM_URL)",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    env = {k: v for k, v in os.environ.items() if k != "APERIODIC_STREAM_URL"}
    env["PYTHONPATH"] = str(Path(stream_module.__file__).parents[2])

    assert default_url(env) == "wss://stream.aperiodic.io/v1/stream"
    assert default_url(
        {**env, "APERIODIC_STREAM_URL": "wss://staging.example/v1/stream"}
    ) == ("wss://staging.example/v1/stream")


def test_closing_from_another_thread_ends_the_loop(server):
    stream = _stream(server)
    timer = threading.Timer(0.2, stream.close)
    timer.start()

    assert list(stream) == []
    assert server.client_closed.wait(5)
    assert server.client_close_codes == [1000]


# ---------------------------------------------------------------------------
# Review findings: reconnect rules, gaps, idle detection, close races, frames
# ---------------------------------------------------------------------------


def test_429_after_a_drop_is_retried_until_accepted(server):
    def drop_then_busy(ws, names):
        server.refuse_next = [(429, "maxConnections reached")] * 3
        _drop_socket(ws, names)

    server.scripts = [drop_then_busy, lambda ws, names: ws.send(_row(OHLCV, 2))]

    with pytest.warns(StreamWarning, match="reconnecting"):
        messages = _take(_stream(server), 2)

    assert [m.data["time"] for m in messages] == [1, 2]
    assert len(server.requests) == 5
    assert len(server.subscribes) == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404, 426])
def test_auth_refusal_after_a_drop_is_final(server, status):
    def drop_then_refuse(ws, names):
        server.refuse_next = [(status, "refused")]
        _drop_socket(ws, names)

    server.scripts = [drop_then_refuse]

    with pytest.raises(APIError) as info, pytest.warns(StreamWarning):
        _take(_stream(server), 2)

    assert info.value.status_code == status
    assert len(server.requests) == 2


def test_silent_connection_is_dropped_and_reconnected(server, monkeypatch):
    monkeypatch.setattr(stream_module, "IDLE_TIMEOUT", 0.3)
    server.scripts = [
        lambda ws, names: ws.send(_row(OHLCV, 1)),
        lambda ws, names: ws.send(_row(OHLCV, 2)),
    ]

    with pytest.warns(StreamWarning, match="No frame"):
        messages = _take(_stream(server), 2)

    assert [m.data["time"] for m in messages] == [1, 2]
    assert len(server.subscribes) == 2


def test_backoff_resets_only_after_a_row(server, monkeypatch):
    attempts: list[int] = []

    def record(attempt: int) -> float:
        attempts.append(attempt)
        return 0.0

    monkeypatch.setattr(stream_module, "_reconnect_delay", record)
    server.scripts = [
        _drop_socket,
        lambda ws, names: ws.socket.shutdown(socket.SHUT_RDWR),
        lambda ws, names: ws.socket.shutdown(socket.SHUT_RDWR),
        lambda ws, names: ws.send(_row(OHLCV, 2)),
    ]

    with pytest.warns(StreamWarning):
        _take(_stream(server), 2)

    assert attempts == [0, 1, 2]


def test_backoff_does_not_overflow_on_a_long_outage(monkeypatch):
    monkeypatch.undo()

    assert stream_module._reconnect_delay(5000) <= stream_module.MAX_RECONNECT_DELAY


def test_every_gap_warns_and_is_recorded(server):
    server.scripts = [
        _drop_socket,
        lambda ws, names: (ws.send(_row(OHLCV, 2)), ws.close(1012)),
        lambda ws, names: ws.send(_row(OHLCV, 3)),
    ]
    stream = _stream(server)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        messages = _take(stream, 3)

    assert [m.data["time"] for m in messages] == [1, 2, 3]
    lost = [str(w.message) for w in caught if "reconnecting" in str(w.message)]
    assert len(lost) == 2
    assert len(stream.gaps) == 2
    for disconnected_at, reconnected_at in stream.gaps:
        assert disconnected_at.tzinfo is not None
        assert disconnected_at <= reconnected_at


def test_partial_rejection_warns_again_on_each_reconnect(server):
    server.reject = {OPEN_INTEREST: "not_entitled"}
    server.scripts = [_drop_socket, lambda ws, names: ws.send(_row(OHLCV, 2))]

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        _take(_stream(server, channels=[OPEN_INTEREST]), 2)

    rejected = [str(w.message) for w in caught if "rejected" in str(w.message)]
    assert len(rejected) == 2


def test_close_during_connect_does_not_subscribe(server, monkeypatch):
    stream = _stream(server)
    connect = stream._connect

    def close_while_connecting():
        ws = connect()
        stream.close()
        return ws

    monkeypatch.setattr(stream, "_connect", close_while_connecting)

    assert list(stream) == []
    assert server.subscribes == []


def test_close_during_subscribe_yields_nothing(server, monkeypatch):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]
    stream = _stream(server)
    subscribe = stream._subscribe

    def close_while_subscribing(ws):
        pending = subscribe(ws)
        stream.close()
        return pending

    monkeypatch.setattr(stream, "_subscribe", close_while_subscribing)

    assert list(stream) == []


def test_close_interrupts_the_backoff(server, monkeypatch):
    monkeypatch.setattr(stream_module, "_reconnect_delay", lambda attempt: 30.0)
    server.scripts = [_drop_socket]
    stream = _stream(server)
    iterator = iter(stream)
    assert next(iterator).data["time"] == 1

    threading.Timer(0.3, stream.close).start()
    started = time.monotonic()
    with pytest.warns(StreamWarning):
        assert next(iterator, None) is None

    assert time.monotonic() - started < 5


def test_malformed_frames_warn_and_are_skipped(server):
    def script(ws, names):
        ws.send("not json")
        ws.send("[1, 2]")
        ws.send(json.dumps({"channel": OHLCV}))
        ws.send(_row(OHLCV, 1))

    server.scripts = [script]

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        [message] = _take(_stream(server), 1)

    assert message.data["time"] == 1
    malformed = [w for w in caught if issubclass(w.category, StreamWarning)]
    assert len(malformed) == 3


def test_unsubscribed_listing_a_channel_only_as_rejected_removes_it(server):
    def script(ws, names):
        ws.send(_row(OHLCV, 1))
        ws.send(
            json.dumps(
                {
                    "op": "unsubscribed",
                    "channels": [],
                    "rejected": [
                        {
                            "channel": OHLCV,
                            "code": "not_entitled",
                            "message": "Plan changed",
                        }
                    ],
                }
            )
        )

    server.scripts = [script]

    with _stream(server) as stream:
        iterator = iter(stream)
        assert next(iterator).data["time"] == 1
        with pytest.raises(StreamSubscriptionError) as info:
            next(iterator)

    assert [r.code for r in info.value.rejected] == ["not_entitled"]
    assert stream.subscription.channels == ()


# ---------------------------------------------------------------------------
# Replay
# ---------------------------------------------------------------------------

BAR_MS = 1_791_307_200_000


def _replay(channel: str, time_ms: int, *rows: dict) -> str:
    return json.dumps(
        {"channel": channel, "replay": True, "time": time_ms, "data": list(rows)}
    )


def _replayed(
    channel: str, start: int, end: int, *, bars: int = 1, rows: int = 1, **extra
) -> str:
    return json.dumps(
        {
            "op": "replayed",
            "channel": channel,
            "from": start,
            "to": end,
            "bars": bars,
            "rows": rows,
            "missing": extra.pop("missing", []),
            "truncated": extra.pop("truncated", False),
            **extra,
        }
    )


@pytest.fixture
def no_busy_pause(monkeypatch):
    monkeypatch.setattr(stream_module, "BUSY_PAUSE", 0.0)


def test_since_replays_the_history_before_the_live_rows(server):
    # A replay frame holds a whole bar, over a megabyte on an all-symbols
    # channel: the default 1 MiB frame limit would close the socket on it.
    padding = "x" * (2 * 2**20)

    def script(ws, names):
        ws.send(
            _replay(
                OHLCV,
                BAR_MS,
                {"symbol": SYMBOL, "time": BAR_MS * 1000},
                {
                    "symbol": "perpetual-ETH-USDT:USDT",
                    "time": BAR_MS * 1000,
                    "pad": padding,
                },
            )
        )
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS, rows=2))
        ws.send(_row(OHLCV, (BAR_MS + 60_000) * 1000))

    server.scripts = [script]
    since = datetime(2026, 10, 6, 9, 20, tzinfo=UTC)
    stream = _stream(server, since=since)

    messages = _take(stream, 3)

    assert server.subscribes[0]["channels"][0]["since"] == int(since.timestamp() * 1000)
    assert [m.replay for m in messages] == [True, True, False]
    [replay] = stream.replays
    assert (replay.channel, replay.bars, replay.rows, replay.truncated) == (
        OHLCV,
        1,
        2,
        False,
    )
    assert replay.start == datetime.fromtimestamp(BAR_MS / 1000, UTC)


def test_since_can_be_a_duration_back_from_now(server):
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    _take(_stream(server, since=timedelta(minutes=30)), 1)

    since = server.subscribes[0]["channels"][0]["since"]
    assert abs(since - (time.time() - 1800) * 1000) < 60_000


def test_reconnect_replays_from_the_newest_bar(server):
    def first(ws, names):
        ws.send(_row(OHLCV, BAR_MS * 1000))
        ws.socket.shutdown(socket.SHUT_RDWR)

    def second(ws, names):
        ws.send(
            _replay(
                OHLCV,
                BAR_MS + 60_000,
                {"symbol": SYMBOL, "time": (BAR_MS + 60_000) * 1000},
            )
        )
        ws.send(_replayed(OHLCV, BAR_MS + 60_000, BAR_MS + 60_000))

    server.scripts = [first, second]

    with pytest.warns(StreamWarning, match="replayed"):
        messages = _take(_stream(server), 2)

    assert "since" not in server.subscribes[0]["channels"][0]
    assert server.subscribes[1]["channels"][0]["since"] == BAR_MS
    assert [m.replay for m in messages] == [False, True]


def test_no_replay_after_a_reconnect_when_turned_off(server):
    server.scripts = [_drop_socket, lambda ws, names: ws.send(_row(OHLCV, 2))]

    with pytest.warns(StreamWarning, match="not replayed"):
        _take(_stream(server, replay=False), 2)

    assert "since" not in server.subscribes[1]["channels"][0]


def test_no_since_below_a_minute(server):
    seconds = "ohlcv.binance-futures.15s"
    server.scripts = [
        lambda ws, names: (
            ws.send(_row(seconds, 1)),
            ws.socket.shutdown(socket.SHUT_RDWR),
        ),
        lambda ws, names: ws.send(_row(seconds, 2)),
    ]

    with pytest.warns(StreamWarning):
        _take(aperiodic.stream(API_KEY, channels=[seconds], stream_url=server.url), 2)

    assert server.subscribes[1]["channels"] == [seconds]


def test_since_is_refused_without_a_minute_channel_or_a_timezone(server):
    with pytest.raises(AperiodicDataError, match="1m or longer"):
        aperiodic.stream(
            API_KEY,
            channels=["ohlcv.binance-futures.15s"],
            since=timedelta(minutes=5),
            stream_url=server.url,
        )
    with pytest.raises(AperiodicDataError, match="timezone"):
        _stream(server, since=datetime(2026, 10, 6, 9, 20))  # noqa: DTZ001


# After a deploy every client reconnects with since at once; the server
# refuses past its cap and expects a retry after a pause.
def test_busy_refusal_is_sent_again(server, no_busy_pause):
    server.busy = 2
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    [message] = _take(_stream(server, since=timedelta(minutes=5)), 1)

    assert message.data["time"] == 1
    assert len(server.subscribes) == 3
    assert all("since" in frame["channels"][0] for frame in server.subscribes)


def test_busy_refusal_falls_back_to_no_replay(server, no_busy_pause):
    server.busy = stream_module.BUSY_RETRIES + 1
    server.scripts = [lambda ws, names: ws.send(_row(OHLCV, 1))]

    with pytest.warns(StreamWarning, match="too busy to replay"):
        _take(_stream(server, since=timedelta(minutes=5)), 1)

    assert "since" not in server.subscribes[-1]["channels"][0]


# The server caps one replay; the rest comes from asking again after it.
def test_truncated_replay_is_followed_up_from_the_next_bar(server):
    follow_ups: list[dict] = []

    def script(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS, truncated=True))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    _take(_stream(server, since=timedelta(hours=1)), 2)

    [follow_up] = follow_ups
    assert follow_up["op"] == "subscribe"
    assert follow_up["channels"][0]["since"] == BAR_MS + 60_000
    assert follow_up["channels"][0]["symbols"] == [SYMBOL]


# The server holds a channel from its oldest bar on: right after its retention
# is raised, a replay asked for 10 h back starts an hour ago, and `missing`
# lists only the gaps after that.
def test_a_replay_starting_after_since_warns_of_the_bars_before_it(server):
    since = BAR_MS - 10 * 3_600_000

    def script(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]
    stream = _stream(server, since=datetime.fromtimestamp(since / 1000, UTC))

    with pytest.warns(StreamWarning, match="does not hold the bars in between"):
        _take(stream, 2)


def test_a_replay_from_the_bar_asked_for_does_not_warn(server, recwarn):
    # 30 s into a bar: the replay starts at the next bar boundary.
    since = BAR_MS - 30_000

    def script(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    _take(_stream(server, since=datetime.fromtimestamp(since / 1000, UTC)), 2)

    assert not [w for w in recwarn if issubclass(w.category, StreamWarning)]


def test_an_unavailable_replay_is_asked_once_more_then_warns(server, no_busy_pause):
    follow_ups: list[dict] = []

    def script(ws, names):
        ws.send(json.dumps({"op": "replayed", "channel": OHLCV, "unavailable": True}))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(json.dumps({"op": "replayed", "channel": OHLCV, "unavailable": True}))
        ws.send(_row(OHLCV, 1))

    server.scripts = [script]
    stream = _stream(server, since=timedelta(minutes=5))

    with pytest.warns(StreamWarning, match="unavailable"):
        _take(stream, 1)

    [follow_up] = follow_ups
    assert (
        follow_up["channels"][0]["since"]
        == server.subscribes[0]["channels"][0]["since"]
    )
    assert [r.unavailable for r in stream.replays] == [True, True]


# The size cap is shared by a subscribe's channels: one can use it all and
# leave the next with no bars and no `to`. That one must be asked for again.
def test_a_channel_left_empty_by_the_shared_cap_is_asked_for_again_first(server):
    follow_ups: list[dict] = []
    since = BAR_MS - 600_000

    def script(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS, truncated=True))
        ws.send(_replayed(OPEN_INTEREST, since, None, bars=0, rows=0, truncated=True))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(_replayed(OPEN_INTEREST, since, since))
        ws.send(_replayed(OHLCV, BAR_MS + 60_000, BAR_MS + 60_000))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]
    stream = aperiodic.stream(
        API_KEY,
        channels=[OHLCV, OPEN_INTEREST],
        since=datetime.fromtimestamp(since / 1000, UTC),
        stream_url=server.url,
    )

    _take(stream, 2)

    # One follow-up for both, the empty channel first so it has the cap to itself.
    [follow_up] = follow_ups
    assert [(_name(c), c["since"]) for c in follow_up["channels"]] == [
        (OPEN_INTEREST, since),
        (OHLCV, BAR_MS + 60_000),
    ]


def test_a_bar_larger_than_the_cap_stops_the_follow_ups_with_a_warning(server):
    follow_ups: list[dict] = []

    def script(ws, names):
        ws.send(_replayed(OHLCV, BAR_MS, None, bars=0, rows=0, truncated=True))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(_replayed(OHLCV, BAR_MS, None, bars=0, rows=0, truncated=True))
        ws.send(_row(OHLCV, 1))
        ws.send(_row(OHLCV, 2))

    server.scripts = [script]

    with pytest.warns(StreamWarning, match="larger than the server's replay cap"):
        _take(_stream(server, since=timedelta(minutes=5)), 2)

    [follow_up] = follow_ups
    assert follow_up["channels"][0]["since"] == BAR_MS


# Held live rows come before `replayed`, so the newest bar received runs ahead
# of a replay that is still catching up; a drop then must not skip the rest.
def test_a_drop_during_a_catch_up_resumes_where_the_replay_got_to(server):
    def first(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_row(OHLCV, (BAR_MS + 600_000) * 1000))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS, truncated=True))
        ws.recv()
        ws.socket.shutdown(socket.SHUT_RDWR)

    server.scripts = [first, lambda ws, names: ws.send(_row(OHLCV, 3))]

    with pytest.warns(StreamWarning, match="replayed"):
        _take(_stream(server, since=timedelta(hours=1)), 3)

    assert server.subscribes[1]["channels"][0]["since"] == BAR_MS + 60_000


def test_a_refused_follow_up_is_sent_again(server, no_busy_pause):
    follow_ups: list[dict] = []

    def script(ws, names):
        ws.send(_replay(OHLCV, BAR_MS, {"symbol": SYMBOL, "time": BAR_MS * 1000}))
        ws.send(_replayed(OHLCV, BAR_MS, BAR_MS, truncated=True))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(
            json.dumps(
                {
                    "op": "error",
                    "id": follow_ups[0]["id"],
                    "code": "limit_exceeded",
                    "message": "At most 4 replays can be queued on a connection",
                }
            )
        )
        ws.send(_row(OHLCV, 2))
        follow_ups.append(json.loads(ws.recv()))
        ws.send(_row(OHLCV, 3))

    server.scripts = [script]

    _take(_stream(server, since=timedelta(hours=1)), 3)

    first, second = follow_ups
    assert first["id"] != second["id"]
    assert first["channels"] == second["channels"]
    assert second["channels"][0]["since"] == BAR_MS + 60_000
