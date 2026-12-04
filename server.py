#!/usr/bin/env python3
"""Multi-user TCP chat server (asyncio).

Config via environment variables (no secrets in code):
    CHAT_HOST  bind address   (default 0.0.0.0)
    CHAT_PORT  listen port    (default 5000)
    CHAT_LOG   log file path  (default server.log)
    CALL_UDP_PORT  UDP port of the voice-call relay (default 5002)
    TURN_HOST / TURN_PORT / TURN_SECRET   web (browser) calls: public address of the coturn
                   relay on this VM, its UDP port (default 3478) and its shared secret.
                   Without TURN_HOST + TURN_SECRET, browser-to-browser calls are refused.

Voice calls: the call is SET UP over the existing TCP connection (call, call_answer,
call_end messages), but the audio itself travels as RTP over UDP through a small
relay on CALL_UDP_PORT. A relay is needed because both callers are usually behind
NAT and cannot send packets to each other directly; each one sends to this server
and the server forwards to the other side.
"""
import asyncio
import base64
import hashlib
import hmac
import logging
import os
import re
import secrets
import time

import rtp
from protocol import FrameBuffer, FrameTooLarge, MAX_TEXT, decode, encode

HOST = os.environ.get("CHAT_HOST", "0.0.0.0")
PORT = int(os.environ.get("CHAT_PORT", "5000"))
LOG_FILE = os.environ.get("CHAT_LOG", "server.log")
JOIN_TIMEOUT = 30          # seconds a new connection has to send "join"
CALL_UDP_PORT = int(os.environ.get("CALL_UDP_PORT", "5002"))
RING_TIMEOUT = 30          # seconds before an unanswered call is cancelled
TURN_HOST = os.environ.get("TURN_HOST", "")
TURN_PORT = int(os.environ.get("TURN_PORT", "3478"))
TURN_SECRET = os.environ.get("TURN_SECRET", "")
TURN_TTL = 3600            # lifetime of the temporary relay credentials handed to browsers
FORCE_RELAY = os.environ.get("WEB_CALL_RELAY_ONLY", "1") != "0"
MAX_RTC_BYTES = 3500       # one signalling message must fit the 4096-byte chat frame
USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{3,16}$")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE)],
)
log = logging.getLogger("chat")

# username -> StreamWriter. Only touched from the event loop, so no locks needed.
clients: dict[str, asyncio.StreamWriter] = {}
features: dict[str, set[str]] = {}         # username -> {"call"} (desktop UDP) and/or {"webcall"} (browser WebRTC)


# ---------------------------------------------------------------- voice calls
class Leg:
    """One direction of a call: packets FROM `user` (identified by its RTP SSRC)."""

    def __init__(self, user: str, ssrc: int):
        self.user, self.ssrc = user, ssrc
        self.addr = None              # (ip, port) learned from the first UDP packet
        self.peer: "Leg | None" = None
        self.forwarded = 0
        self.stats = rtp.SeqStats()   # what the relay itself received from this user


class Call:
    def __init__(self, call_id: str, caller: str, callee: str):
        self.id, self.caller, self.callee = call_id, caller, callee
        self.state = "ringing"
        self.mode = "udp"                  # "udp" = desktop RTP relay, "webrtc" = browsers via TURN
        self.started = time.time()
        self.legs: dict[str, Leg] = {}

    def other(self, user: str) -> str:
        return self.callee if user == self.caller else self.caller


calls: dict[str, Call] = {}                # call_id -> Call
user_call: dict[str, str] = {}             # username -> call_id (ringing or active)
legs_by_ssrc: dict[int, Leg] = {}


class CallRelay(asyncio.DatagramProtocol):
    """UDP side: forwards each RTP packet unchanged to the other participant.

    No acknowledgements, no retransmission, no reordering: whatever arrives is
    forwarded once, whatever was lost on the way in is simply never seen here.
    """

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data: bytes, addr):
        ssrc = rtp.peek_ssrc(data)
        leg = legs_by_ssrc.get(ssrc) if ssrc is not None else None
        if leg is None:
            return                                    # not part of any active call: ignore
        if leg.addr != addr:
            log.info("CALL_UDP user=%s ssrc=%08x from %s:%s", leg.user, ssrc, *addr[:2])
            leg.addr = addr                           # learn / follow NAT rebinding
        leg.stats.update(int.from_bytes(data[2:4], "big"), int.from_bytes(data[4:8], "big"))
        if leg.peer is not None and leg.peer.addr is not None:
            self.transport.sendto(data, leg.peer.addr)
            leg.forwarded += 1


def new_ssrc() -> int:
    while True:
        v = secrets.randbits(32)
        if v and v not in legs_by_ssrc:
            return v


def turn_credentials(username: str) -> dict:
    """Temporary coturn credentials (TURN REST API scheme, coturn 'use-auth-secret').

    username = "<expiry unix time>:<chat user>", credential = base64(HMAC-SHA1(secret, username)).
    The shared secret never leaves the server; each browser only gets a password that expires.
    """
    user = f"{int(time.time()) + TURN_TTL}:{username}"
    cred = base64.b64encode(hmac.new(TURN_SECRET.encode(), user.encode(), hashlib.sha1).digest()).decode()
    return {"urls": [f"turn:{TURN_HOST}:{TURN_PORT}?transport=udp"], "username": user, "credential": cred}


async def end_call(call_id: str, reason: str) -> None:
    call = calls.pop(call_id, None)
    if call is None:
        return
    relay = {}
    for user in (call.caller, call.callee):
        if user_call.get(user) == call_id:
            del user_call[user]
        leg = call.legs.get(user)
        if leg is not None:
            legs_by_ssrc.pop(leg.ssrc, None)
            relay[user] = {**leg.stats.summary(), "forwarded": leg.forwarded}
    dur = round(time.time() - call.started, 1)
    log.info("CALL_END id=%s %s<->%s state=%s reason=%s duration=%ss relay=%s",
             call.id, call.caller, call.callee, call.state, reason, dur, relay)
    for user in (call.caller, call.callee):
        if user in clients:
            await send(clients[user], {"type": "call_ended", "call_id": call.id, "reason": reason,
                                       "relay": relay})


async def ring_timeout(call_id: str) -> None:
    await asyncio.sleep(RING_TIMEOUT)
    call = calls.get(call_id)
    if call is not None and call.state == "ringing":
        await end_call(call_id, "no answer")


async def handle_call_message(username: str, writer, msg: dict) -> None:
    mtype = msg.get("type")
    if mtype == "call":
        to = msg.get("to")
        if not isinstance(to, str) or to not in clients:
            return await send(writer, {"type": "error", "reason": f"user '{to}' not online"})
        if to == username:
            return await send(writer, {"type": "error", "reason": "you cannot call yourself"})
        fa, fb = features.get(username, set()), features.get(to, set())
        if not fb & {"call", "webcall"}:
            return await send(writer, {"type": "error", "reason": f"{to}'s client does not support calls"})
        if "webcall" in fa and "webcall" in fb:
            mode = "webrtc"
            if not (TURN_HOST and TURN_SECRET):
                return await send(writer, {"type": "error", "reason": "web calls are not set up on this server"})
        elif "call" in fa and "call" in fb:
            mode = "udp"
        else:
            return await send(writer, {"type": "error", "reason":
                                       f"you and {to} use different clients: web-to-web or desktop-to-desktop only"})
        if username in user_call:
            return await send(writer, {"type": "error", "reason": "you are already in a call"})
        if to in user_call:
            return await send(writer, {"type": "error", "reason": f"{to} is busy"})
        call = Call(secrets.token_hex(4), username, to)
        call.mode = mode
        calls[call.id] = call
        user_call[username] = user_call[to] = call.id
        log.info("CALL_RING id=%s from=%s to=%s mode=%s", call.id, username, to, mode)
        await send(clients[to], {"type": "call_invite", "call_id": call.id, "from": username})
        await send(writer, {"type": "call_ringing", "call_id": call.id, "to": to})
        asyncio.get_running_loop().create_task(ring_timeout(call.id))

    elif mtype == "call_answer":
        call = calls.get(msg.get("call_id"))
        if call is None or call.callee != username or call.state != "ringing":
            return await send(writer, {"type": "error", "reason": "no such incoming call"})
        if msg.get("accept") is not True:
            return await end_call(call.id, f"{username} declined")
        call.state = "active"
        call.started = time.time()
        if call.mode == "webrtc":
            # Browsers exchange SDP/ICE through us (type "rtc") and send their audio over UDP
            # to the TURN relay on this VM. We never see the audio itself.
            log.info("CALL_START id=%s %s <-> %s mode=webrtc turn=%s:%d relay_only=%s",
                     call.id, call.caller, call.callee, TURN_HOST, TURN_PORT, FORCE_RELAY)
            for me, role in ((call.caller, "offerer"), (call.callee, "answerer")):
                await send(clients[me], {
                    "type": "call_start", "call_id": call.id, "peer": call.other(me), "mode": "webrtc",
                    "role": role, "ice": turn_credentials(me), "force_relay": FORCE_RELAY})
            return
        a, b = Leg(call.caller, new_ssrc()), Leg(call.callee, new_ssrc())
        a.peer, b.peer = b, a
        call.legs = {a.user: a, b.user: b}
        legs_by_ssrc[a.ssrc] = a
        legs_by_ssrc[b.ssrc] = b
        log.info("CALL_START id=%s %s(ssrc=%08x) <-> %s(ssrc=%08x) udp_port=%d",
                 call.id, a.user, a.ssrc, b.user, b.ssrc, CALL_UDP_PORT)
        for me, peer in ((a, b), (b, a)):
            await send(clients[me.user], {
                "type": "call_start", "call_id": call.id, "peer": peer.user, "mode": "udp",
                "udp_port": CALL_UDP_PORT, "ssrc": me.ssrc, "peer_ssrc": peer.ssrc,
                "codec": "PCMU/8000", "ptime_ms": rtp.FRAME_MS})

    elif mtype == "rtc":
        call = calls.get(msg.get("call_id"))
        data = msg.get("data")
        if (call is None or call.mode != "webrtc" or call.state != "active"
                or username not in (call.caller, call.callee) or not isinstance(data, dict)):
            return await send(writer, {"type": "error", "reason": "no active web call"})
        if len(encode(data)) > MAX_RTC_BYTES:
            return await send(writer, {"type": "error", "reason": "call signalling message too large"})
        kind = "candidate" if "candidate" in data else data.get("type", "?")
        log.info("RTC id=%s %s -> %s %s", call.id, username, call.other(username), kind)
        await send(clients[call.other(username)], {"type": "rtc", "call_id": call.id, "data": data})

    elif mtype == "call_end":
        call = calls.get(msg.get("call_id"))
        if call is None or username not in (call.caller, call.callee):
            return await send(writer, {"type": "error", "reason": "no such call"})
        reason = f"{username} cancelled" if call.state == "ringing" else f"{username} hung up"
        await end_call(call.id, reason)


async def send(writer: asyncio.StreamWriter, obj: dict) -> None:
    try:
        writer.write(encode(obj))
        await writer.drain()
    except (ConnectionError, OSError):
        pass  # peer vanished; its own handler will clean up


async def broadcast(obj: dict, exclude: str | None = None) -> None:
    for name, w in list(clients.items()):
        if name != exclude:
            await send(w, obj)


def validate_username(name) -> str | None:
    """Return an error string, or None if the username is acceptable."""
    if not isinstance(name, str) or not USERNAME_RE.match(name):
        return "username must be 3-16 characters: letters, digits, underscore"
    if name in clients:
        return "username already in use"
    return None


async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    peer = writer.get_extra_info("peername")           # (client_ip, client_port)
    local = writer.get_extra_info("sockname")          # (server_ip, server_port)
    log.info("CONNECT peer=%s:%s -> local=%s:%s", *peer[:2], *local[:2])
    frames = FrameBuffer()
    username: str | None = None
    reason = "client closed connection"

    try:
        while True:
            timeout = None if username else JOIN_TIMEOUT
            try:
                data = await asyncio.wait_for(reader.read(4096), timeout)
            except asyncio.TimeoutError:
                reason = "join timeout"
                await send(writer, {"type": "error", "reason": "join timeout"})
                break
            if not data:                                # EOF: peer sent FIN
                break
            log.debug("RECV %d bytes from %s", len(data), peer)

            try:
                complete = frames.feed(data)
            except FrameTooLarge as exc:
                reason = f"protocol violation: {exc}"
                await send(writer, {"type": "error", "reason": "message too large"})
                break

            for raw in complete:
                if not raw.strip():
                    continue
                try:
                    msg = decode(raw)
                except ValueError as exc:
                    log.warning("MALFORMED from %s: %s", peer, exc)
                    await send(writer, {"type": "error", "reason": "malformed message"})
                    continue

                mtype = msg.get("type")

                # ---- not yet joined: only "join" is allowed ----
                if username is None:
                    if mtype != "join":
                        await send(writer, {"type": "error", "reason": "send join first"})
                        continue
                    err = validate_username(msg.get("username"))
                    if err:
                        await send(writer, {"type": "error", "reason": err})
                        continue
                    username = msg["username"]
                    clients[username] = writer
                    feats = msg.get("features")
                    if isinstance(feats, list):
                        features[username] = {f for f in feats if f in ("call", "webcall")}
                    log.info("JOIN user=%s peer=%s:%s (online=%d)", username, *peer[:2], len(clients))
                    await send(writer, {"type": "welcome", "username": username,
                                        "users": sorted(clients)})
                    await broadcast({"type": "system", "text": f"{username} joined"},
                                    exclude=username)
                    continue

                # ---- joined ----
                if mtype == "msg":
                    text = msg.get("text")
                    if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT:
                        await send(writer, {"type": "error",
                                            "reason": f"text must be 1-{MAX_TEXT} characters"})
                        continue
                    log.info("MSG from=%s len=%d", username, len(text))
                    await broadcast({"type": "msg", "from": username, "text": text,
                                     "ts": time.strftime("%H:%M:%S")})
                elif mtype == "dm":
                    to, text = msg.get("to"), msg.get("text")
                    if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT:
                        await send(writer, {"type": "error",
                                            "reason": f"text must be 1-{MAX_TEXT} characters"})
                    elif to not in clients:
                        await send(writer, {"type": "error", "reason": f"user '{to}' not online"})
                    else:
                        out = {"type": "dm", "from": username, "text": text,
                               "ts": time.strftime("%H:%M:%S")}
                        log.info("DM from=%s to=%s len=%d", username, to, len(text))
                        await send(clients[to], out)
                        await send(writer, {**out, "to": to})   # echo to sender
                elif mtype == "users":
                    await send(writer, {"type": "users", "users": sorted(clients)})
                elif mtype in ("call", "call_answer", "call_end", "rtc"):
                    await handle_call_message(username, writer, msg)
                elif mtype == "quit":
                    reason = "client sent quit"
                    return
                else:
                    await send(writer, {"type": "error", "reason": "unknown message type"})

    except (ConnectionResetError, BrokenPipeError) as exc:   # RST / abrupt termination
        reason = f"connection reset ({exc.__class__.__name__})"
    except Exception:
        log.exception("unexpected error for %s", peer)
        reason = "internal error"
    finally:
        # Cleanup always runs: release the username and close the socket.
        if username is not None and clients.get(username) is writer:
            del clients[username]
            features.pop(username, None)
            if username in user_call:
                await end_call(user_call[username], f"{username} disconnected")
            await broadcast({"type": "system", "text": f"{username} left"})
        log.info("DISCONNECT user=%s peer=%s:%s reason=%s (online=%d)",
                 username, *peer[:2], reason, len(clients))
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def main():
    server = await asyncio.start_server(handle_client, HOST, PORT)
    addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
    log.info("Server listening on %s", addrs)
    await asyncio.get_running_loop().create_datagram_endpoint(
        CallRelay, local_addr=(HOST, CALL_UDP_PORT))
    log.info("Call relay listening on UDP %s:%d", HOST, CALL_UDP_PORT)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Server stopped")
