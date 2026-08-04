"""An ephemeral HTTP server for fetcher tests.

Tests run against a real server on a real socket, never a mocked client.
Mocking ``aiohttp`` would verify that the fetcher calls the methods the test
author expected, which is not the same as verifying it can retrieve a URL —
redirect following, transparent decompression, chunked transfer, and timeout
behaviour all live inside the client and would be mocked away.

The server binds port 0, so every test session gets a free port and runs can
overlap without collisions.
"""

import asyncio
import gzip
import json
import zlib
from typing import Final

from aiohttp import web

#: Body served by ``/ok``, small enough to assert on directly.
OK_BODY: Final = b"<html><body>hello</body></html>"

#: Marker used by the compressed routes, so a test can prove the body was
#: actually decompressed rather than passed through.
COMPRESSED_BODY: Final = b"compressed payload " * 100


async def _ok(request: web.Request) -> web.Response:
    return web.Response(body=OK_BODY, content_type="text/html", charset="utf-8")


async def _not_found(request: web.Request) -> web.Response:
    return web.Response(body=b"missing", status=404, content_type="text/plain")


async def _too_many_requests(request: web.Request) -> web.Response:
    return web.Response(
        body=b"slow down",
        status=429,
        headers={"Retry-After": "120"},
        content_type="text/plain",
    )


async def _server_error(request: web.Request) -> web.Response:
    return web.Response(body=b"boom", status=500, content_type="text/plain")


async def _moved_permanently(request: web.Request) -> web.Response:
    raise web.HTTPMovedPermanently(location="/ok")


async def _found(request: web.Request) -> web.Response:
    raise web.HTTPFound(location="/ok")


async def _redirect_chain(request: web.Request) -> web.Response:
    """Redirect ``/chain/{n}`` to ``/chain/{n-1}``, ending at ``/ok``."""
    remaining = int(request.match_info["remaining"])
    if remaining <= 0:
        raise web.HTTPFound(location="/ok")
    raise web.HTTPFound(location=f"/chain/{remaining - 1}")


async def _redirect_loop(request: web.Request) -> web.Response:
    raise web.HTTPFound(location="/loop")


#: Long enough to blow any timeout under test, short enough that server
#: shutdown does not have to wait out a stalled handler.
STALL_SECONDS: Final = 5.0


async def _slow(request: web.Request) -> web.Response:
    """Stall well past any test timeout before answering."""
    await asyncio.sleep(STALL_SECONDS)
    return web.Response(body=b"too late")


async def _slow_body(request: web.Request) -> web.StreamResponse:
    """Send headers immediately, then stall mid-body.

    Exercises the read timeout specifically: the connection succeeds and the
    response starts, so only a per-read budget can cut it off.
    """
    response = web.StreamResponse(status=200)
    response.content_type = "text/plain"
    await response.prepare(request)
    await response.write(b"start")
    await asyncio.sleep(STALL_SECONDS)
    return response


async def _large(request: web.Request) -> web.Response:
    """Return a body of the requested size in bytes."""
    size = int(request.query.get("size", "1048576"))
    return web.Response(body=b"x" * size, content_type="application/octet-stream")


async def _gzipped(request: web.Request) -> web.Response:
    return web.Response(
        body=gzip.compress(COMPRESSED_BODY),
        headers={"Content-Encoding": "gzip"},
        content_type="text/plain",
    )


async def _deflated(request: web.Request) -> web.Response:
    return web.Response(
        body=zlib.compress(COMPRESSED_BODY),
        headers={"Content-Encoding": "deflate"},
        content_type="text/plain",
    )


async def _echo_headers(request: web.Request) -> web.Response:
    """Return the request headers as JSON, for propagation assertions."""
    payload = {name.lower(): value for name, value in request.headers.items()}
    return web.Response(body=json.dumps(payload).encode(), content_type="application/json")


def build_app() -> web.Application:
    """Return the application serving every fetcher test scenario."""
    app = web.Application()
    app.router.add_get("/ok", _ok)
    app.router.add_get("/notfound", _not_found)
    app.router.add_get("/toomany", _too_many_requests)
    app.router.add_get("/error", _server_error)
    app.router.add_get("/moved", _moved_permanently)
    app.router.add_get("/found", _found)
    app.router.add_get("/chain/{remaining}", _redirect_chain)
    app.router.add_get("/loop", _redirect_loop)
    app.router.add_get("/slow", _slow)
    app.router.add_get("/slow-body", _slow_body)
    app.router.add_get("/large", _large)
    app.router.add_get("/gzip", _gzipped)
    app.router.add_get("/deflate", _deflated)
    app.router.add_get("/echo-headers", _echo_headers)
    return app
