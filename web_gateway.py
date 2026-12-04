#!/usr/bin/env python3
"""Web gateway: serves the mobile web UI and bridges WebSocket <-> the TCP chat server.

    phone browser --WebSocket (TCP :8080)--> web_gateway.py --plain TCP (:5000)--> server.py

A WebSocket is NOT a separate transport: it starts as an ordinary HTTP request
over a TCP connection, the server answers "101 Switching Protocols", and the
same TCP connection then carries WebSocket frames. The chat server itself is
unchanged: for every browser the gateway opens one ordinary TCP connection to it
and relays one JSON message per WebSocket text frame (the chat protocol's own
newline framing is added/removed here).

Standard library only (RFC 6455 implemented directly, text frames + ping/pong/close).

Config (environment variables):
    WEB_HOST (0.0.0.0)  WEB_PORT (8080)  CHAT_TARGET_HOST (127.0.0.1)
    CHAT_TARGET_PORT (5000)  WEB_LOG (gateway.log)
"""
import asyncio
import base64
import hashlib
import json
import logging
import os
import struct
import time

from protocol import FrameBuffer, FrameTooLarge, encode

WEB_HOST = os.environ.get("WEB_HOST", "0.0.0.0")
WEB_PORT = int(os.environ.get("WEB_PORT", "8080"))
TARGET_HOST = os.environ.get("CHAT_TARGET_HOST", "127.0.0.1")
TARGET_PORT = int(os.environ.get("CHAT_TARGET_PORT", "5000"))
LOG_FILE = os.environ.get("WEB_LOG", "gateway.log")

MAX_CONNECTIONS = 200      # simultaneous browsers
MAX_MESSAGE = 8192         # bytes in one WebSocket message from a browser
PING_INTERVAL = 25         # s between pings (keeps mobile NAT entries alive)
IDLE_TIMEOUT = 75          # s without ANY frame (pong included) -> connection treated as dead
HANDSHAKE_TIMEOUT = 10
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"   # constant from RFC 6455

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE)])
log = logging.getLogger("web")

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, "web", "index.html"), "rb") as _f:
    INDEX_HTML = _f.read()

active = 0


class WSError(Exception):
    def __init__(self, code: int, reason: str):
        super().__init__(reason)
        self.code, self.reason = code, reason


# ---------------------------------------------------------------- HTTP helpers
def http_response(status: str, body: bytes, ctype: str = "text/plain; charset=utf-8") -> bytes:
    head = (f"HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {len(body)}\r\n"
            "Connection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\r\n")
    return head.encode() + body


# ---------------------------------------------------------------- WebSocket framing (RFC 6455)
def ws_frame(opcode: int, payload: bytes = b"") -> bytes:
    """Server -> browser frame: FIN=1, never masked."""
    n = len(payload)
    if n < 126:
        head = struct.pack("!BB", 0x80 | opcode, n)
    elif n < 65536:
        head = struct.pack("!BBH", 0x80 | opcode, 126, n)
    else:
        head = struct.pack("!BBQ", 0x80 | opcode, 127, n)
    return head + payload


async def read_frame(reader: asyncio.StreamReader):
    """Browser -> server frame. Browsers always mask; unmask and return (fin, opcode, payload)."""
    b1, b2 = await reader.readexactly(2)
    fin, opcode, masked, n = bool(b1 & 0x80), b1 & 0x0F, bool(b2 & 0x80), b2 & 0x7F
    if b1 & 0x70:
        raise WSError(1002, "reserved bits set")
    if not masked:
        raise WSError(1002, "client frames must be masked")
    if n == 126:
        n = struct.unpack("!H", await reader.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack("!Q", await reader.readexactly(8))[0]
    if opcode >= 0x8 and (n > 125 or not fin):
        raise WSError(1002, "invalid control frame")
    if n > MAX_MESSAGE:
        raise WSError(1009, "message too big")
    mask = await reader.readexactly(4)
    data = await reader.readexactly(n)
    if n:
        key = (mask * (n // 4 + 1))[:n]
        data = (int.from_bytes(data, "big") ^ int.from_bytes(key, "big")).to_bytes(n, "big")
    return fin, opcode, data


# ---------------------------------------------------------------- one browser session
async def ws_session(reader, writer, ip: str):
    global active
    started = time.time()
    try:
        t_reader, t_writer = await asyncio.wait_for(asyncio.open_connection(TARGET_HOST, TARGET_PORT), 5)
    except (OSError, asyncio.TimeoutError):
        writer.write(ws_frame(0x8, struct.pack("!H", 1011) + b"chat server unavailable"))
        log.error("WS %s: chat server unreachable", ip)
        return
    log.info("WS CONNECT ip=%s (active=%d) -> TCP %s:%s", ip, active, TARGET_HOST, TARGET_PORT)
    reason = "closed"

    async def send_json_error(text: str):
        writer.write(ws_frame(0x1, encode({"type": "error", "reason": text})[:-1]))
        await writer.drain()

    async def browser_to_chat():
        nonlocal reason
        buf, buf_op = bytearray(), None
        while True:
            try:
                fin, op, data = await asyncio.wait_for(read_frame(reader), IDLE_TIMEOUT)
            except asyncio.TimeoutError:
                reason = "idle timeout"
                return
            if op == 0x8:                                   # close
                code = data[:2] if len(data) >= 2 else struct.pack("!H", 1000)
                writer.write(ws_frame(0x8, code))
                await writer.drain()
                reason = "browser closed"
                return
            if op == 0x9:                                   # ping -> pong
                writer.write(ws_frame(0xA, data))
                await writer.drain()
                continue
            if op == 0xA:                                   # pong (heartbeat reply)
                continue
            if op in (0x1, 0x2):                            # start of a message
                buf, buf_op = bytearray(data), op
            elif op == 0x0 and buf_op is not None:          # continuation
                buf.extend(data)
            else:
                raise WSError(1002, "unexpected frame")
            if len(buf) > MAX_MESSAGE:
                raise WSError(1009, "message too big")
            if not fin:
                continue
            msg_op, payload, buf, buf_op = buf_op, bytes(buf), bytearray(), None
            if msg_op == 0x2:
                await send_json_error("binary frames are not supported")
                continue
            try:
                text = payload.decode("utf-8")
            except UnicodeDecodeError:
                raise WSError(1007, "invalid UTF-8")
            try:
                obj = json.loads(text)
                if not isinstance(obj, dict):
                    raise ValueError
                line = encode(obj)                          # re-serialise: guarantees exactly one line
            except Exception:
                await send_json_error("malformed message")
                continue
            t_writer.write(line)
            await t_writer.drain()

    async def chat_to_browser():
        nonlocal reason
        fb = FrameBuffer(max_frame=65536)
        while True:
            data = await t_reader.read(4096)
            if not data:
                reason = "chat server closed the connection"
                writer.write(ws_frame(0x8, struct.pack("!H", 1001) + b"server closed"))
                await writer.drain()
                return
            for raw in fb.feed(data):
                writer.write(ws_frame(0x1, raw))
            await writer.drain()

    async def pinger():
        while True:
            await asyncio.sleep(PING_INTERVAL)
            writer.write(ws_frame(0x9, b"hb"))
            await writer.drain()

    tasks = [asyncio.ensure_future(c()) for c in (browser_to_chat, chat_to_browser, pinger)]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        for t in done:
            exc = t.exception()
            if isinstance(exc, WSError):
                reason = f"protocol error {exc.code}: {exc.reason}"
                try:
                    writer.write(ws_frame(0x8, struct.pack("!H", exc.code) + exc.reason.encode()[:100]))
                except Exception:
                    pass
            elif exc and not isinstance(exc, (ConnectionError, asyncio.IncompleteReadError, OSError)):
                log.exception("WS %s: unexpected error", ip, exc_info=exc)
                reason = "internal error"
            elif exc:
                reason = f"connection lost ({exc.__class__.__name__})"
    finally:
        try:                                                # tell the chat server we are leaving
            t_writer.write(encode({"type": "quit"}))
            await t_writer.drain()
        except Exception:
            pass
        t_writer.close()
        log.info("WS CLOSE ip=%s reason=%s duration=%.0fs", ip, reason, time.time() - started)


# ---------------------------------------------------------------- HTTP entry point
async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    global active
    peer = writer.get_extra_info("peername")
    ip = peer[0] if peer else "?"
    counted = False
    try:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), HANDSHAKE_TIMEOUT)
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
            return
        if len(head) > 8192:
            writer.write(http_response("431 Request Header Fields Too Large", b"headers too large"))
            return
        try:
            lines = head.decode("latin-1").split("\r\n")
            method, target, _ = lines[0].split(" ", 2)
            headers = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
        except ValueError:
            writer.write(http_response("400 Bad Request", b"bad request"))
            return
        path = target.split("?", 1)[0]

        if path == "/ws":
            key = headers.get("sec-websocket-key", "")
            if (method != "GET" or headers.get("upgrade", "").lower() != "websocket"
                    or "upgrade" not in headers.get("connection", "").lower()
                    or headers.get("sec-websocket-version") != "13" or not key):
                writer.write(http_response("400 Bad Request", b"WebSocket upgrade required"))
                return
            if active >= MAX_CONNECTIONS:
                writer.write(http_response("503 Service Unavailable", b"server full"))
                return
            accept = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
            writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                          f"Connection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n").encode())
            await writer.drain()
            active += 1
            counted = True
            await ws_session(reader, writer, ip)
        elif method == "GET" and path in ("/", "/index.html"):
            writer.write(http_response("200 OK", INDEX_HTML, "text/html; charset=utf-8"))
        elif method == "GET" and path == "/healthz":
            writer.write(http_response("200 OK", b"ok"))
        else:
            writer.write(http_response("404 Not Found", b"not found"))
        await writer.drain()
    except (ConnectionError, OSError):
        pass
    except Exception:
        log.exception("handler error for %s", ip)
    finally:
        if counted:
            active -= 1
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    server = await asyncio.start_server(handle, WEB_HOST, WEB_PORT)
    log.info("Web gateway on http://%s:%s  ->  chat server %s:%s",
             WEB_HOST, WEB_PORT, TARGET_HOST, TARGET_PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Web gateway stopped")
