"""connect_gateway translates only its dial — not the caller's own session traffic.

The try/except around the dial used to wrap the whole yielded client, so any TimeoutError or
OSError raised while the caller used the socket (a 30 s ``cron.status`` wait expiring, a local
OSError in the caller's work) came back as "Gateway connection failed; no local fallback". That
relabel made a slow owner loop look like a lost dial and turned a poll timeout into an unverified
admission. Only the connect() call is translated now; what the caller raises is its own.
"""
import pytest
from websockets.asyncio.server import serve

from hermes_cli import gateway_client


@pytest.mark.asyncio
async def test_an_rpc_timeout_from_the_caller_is_not_relabelled_as_a_failed_dial(monkeypatch):
    async def handler(ws):
        async for _ in ws:  # accepts the socket and answers nothing
            pass

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        monkeypatch.setenv("HERMES_TUI_GATEWAY_URL", f"ws://127.0.0.1:{port}/api/ws")
        with pytest.raises(TimeoutError):
            async with gateway_client.connect_gateway() as client:
                await client.rpc("session.list", _timeout=0.05)


@pytest.mark.asyncio
async def test_an_oserror_in_the_caller_body_is_not_relabelled_as_a_failed_dial(monkeypatch):
    async def handler(ws):
        async for _ in ws:
            pass

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        monkeypatch.setenv("HERMES_TUI_GATEWAY_URL", f"ws://127.0.0.1:{port}/api/ws")
        with pytest.raises(OSError, match="local copy failed"):
            async with gateway_client.connect_gateway():
                raise OSError("local copy failed")
