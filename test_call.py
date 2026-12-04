#!/usr/bin/env python3
"""Automated checks for the UDP voice-call feature (signalling over TCP, RTP over UDP).

Run:  python test_call.py          spawns a local server (TCP 5065, UDP 5066)

Group 1  signalling errors: unknown user, calling yourself, client without call support
Group 2  ring -> decline; ring -> cancel by caller
Group 3  ring -> accept: both sides get call_start with distinct SSRCs and the UDP port
Group 4  media both ways through the relay with no loss: nothing lost, nothing reordered
Group 5  media through a proxy that drops 20% of one side's datagrams: loss is detected
         from sequence numbers, never recovered, and the relay sees the same loss
Group 6  hang-up reaches both sides with relay statistics; disconnect mid-call ends it
Group 7  the ordinary chat still works during a call
Group 8  browser (WebRTC) calls: signalling relay, temporary TURN credentials, client-type mixing
"""
import base64
import hashlib
import hmac
import os
import random
import socket
import subprocess
import sys
import threading
import time

import call_media
import rtp
from protocol import FrameBuffer, decode, encode

HOST, PORT, UDP_PORT = "127.0.0.1", 5065, 5066
passed = failed = 0


def check(group, name, ok):
    global passed, failed
    passed, failed = passed + bool(ok), failed + (not ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {group}  {name}")


class Client:
    def __init__(self, name, call=True, features=None):
        self.name = name
        self.sock = socket.create_connection((HOST, PORT), timeout=5)
        self.fb = FrameBuffer()
        self.pending = []
        join = {"type": "join", "username": name}
        if features is not None:
            join["features"] = features
        elif call:
            join["features"] = ["call"]
        self.send(join)
        self.expect("welcome")

    def send(self, obj):
        self.sock.sendall(encode(obj))

    def expect(self, mtype, timeout=5.0):
        end = time.time() + timeout
        while time.time() < end:
            for i, m in enumerate(self.pending):
                if m.get("type") == mtype:
                    return self.pending.pop(i)
            self.sock.settimeout(max(0.05, end - time.time()))
            try:
                data = self.sock.recv(65536)
            except socket.timeout:
                break
            if not data:
                break
            self.pending += [decode(f) for f in self.fb.feed(data) if f.strip()]
        return None

    def close(self):
        self.sock.close()


class LossyProxy(threading.Thread):
    """Stands in for a lossy network: client -> proxy -> relay. Drops `loss` of upstream datagrams."""

    def __init__(self, loss, seed=7):
        super().__init__(daemon=True)
        self.loss, self.rng = loss, random.Random(seed)
        self.down = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.down.bind((HOST, 0))
        self.up = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.up.connect((HOST, UDP_PORT))
        self.port = self.down.getsockname()[1]
        self.client = None
        self.dropped = 0
        self.stop = False

    def run(self):
        threading.Thread(target=self._back, daemon=True).start()
        self.down.settimeout(0.2)
        while not self.stop:
            try:
                data, addr = self.down.recvfrom(2048)
            except socket.timeout:
                continue
            self.client = addr
            if self.rng.random() < self.loss:
                self.dropped += 1
                continue
            self.up.send(data)

    def _back(self):
        self.up.settimeout(0.2)
        while not self.stop:
            try:
                data = self.up.recv(2048)
            except (socket.timeout, OSError):
                continue
            if self.client:
                self.down.sendto(data, self.client)


def setup_call(a, b):
    a.send({"type": "call", "to": b.name})
    inv = b.expect("call_invite")
    a.expect("call_ringing")
    b.send({"type": "call_answer", "call_id": inv["call_id"], "accept": True})
    return a.expect("call_start"), b.expect("call_start")


def media(sa, sb, a_port=UDP_PORT, b_port=UDP_PORT, seconds=3.0):
    ma = call_media.CallSession(HOST, a_port, sa["ssrc"], sa["peer_ssrc"], use_mic=False, play_audio=False)
    mb = call_media.CallSession(HOST, b_port, sb["ssrc"], sb["peer_ssrc"], use_mic=False, play_audio=False)
    ma.start(); mb.start()
    time.sleep(seconds)
    return ma, mb


def main():
    env = dict(os.environ, CHAT_HOST=HOST, CHAT_PORT=str(PORT), CALL_UDP_PORT=str(UDP_PORT),
               CHAT_LOG="test_call_server.log", TURN_HOST="203.0.113.7", TURN_SECRET="unit-test-secret")
    proc = subprocess.Popen([sys.executable, "server.py"], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1)
    try:
        alice, bob, old = Client("alice"), Client("bob"), Client("oldclient", call=False)

        # 1
        alice.send({"type": "call", "to": "nobody"})
        check(1, "call to unknown user rejected", "not online" in (alice.expect("error") or {}).get("reason", ""))
        alice.send({"type": "call", "to": "alice"})
        check(1, "calling yourself rejected", "yourself" in (alice.expect("error") or {}).get("reason", ""))
        alice.send({"type": "call", "to": "oldclient"})
        check(1, "client without call support rejected",
              "does not support" in (alice.expect("error") or {}).get("reason", ""))

        # 2
        alice.send({"type": "call", "to": "bob"})
        inv = bob.expect("call_invite")
        check(2, "callee receives invite", inv is not None and inv["from"] == "alice")
        check(2, "caller told it is ringing", alice.expect("call_ringing") is not None)
        bob.send({"type": "call_answer", "call_id": inv["call_id"], "accept": False})
        e1, e2 = alice.expect("call_ended"), bob.expect("call_ended")
        check(2, "decline ends call for both", e1 and e2 and "declined" in e1["reason"])
        alice.send({"type": "call", "to": "bob"})
        inv = bob.expect("call_invite"); alice.expect("call_ringing")
        alice.send({"type": "call_end", "call_id": inv["call_id"]})
        check(2, "caller can cancel while ringing", "cancelled" in (bob.expect("call_ended") or {}).get("reason", ""))
        alice.expect("call_ended")

        # 3
        sa, sb = setup_call(alice, bob)
        check(3, "both sides get call_start", sa is not None and sb is not None)
        check(3, "SSRCs distinct and crossed", sa["ssrc"] != sb["ssrc"] and sa["peer_ssrc"] == sb["ssrc"]
              and sb["peer_ssrc"] == sa["ssrc"])
        check(3, "UDP port advertised", sa["udp_port"] == UDP_PORT)
        third = Client("carol")
        third.send({"type": "call", "to": "bob"})
        check(3, "busy user cannot be called", "busy" in (third.expect("error") or {}).get("reason", ""))

        # 4 + 7
        ma, mb = media(sa, sb)
        alice.send({"type": "msg", "text": "chat during call"})
        check(7, "TCP chat still delivered during call", (bob.expect("msg") or {}).get("text") == "chat during call")
        ra, rb = ma.stop(), mb.stop()
        check(4, f"bob received alice's audio ({rb['received']} pkts)", rb["received"] > 100)
        check(4, f"alice received bob's audio ({ra['received']} pkts)", ra["received"] > 100)
        check(4, "no loss on clean path", ra["lost"] == 0 and rb["lost"] == 0)
        check(4, "no reordering on clean path", ra["out_of_order"] == 0 and rb["out_of_order"] == 0)
        alice.send({"type": "call_end", "call_id": sa["call_id"]})
        ea, eb = alice.expect("call_ended"), bob.expect("call_ended")
        check(6, "hang-up reaches both", ea is not None and eb is not None and "hung up" in eb["reason"])
        check(6, "relay stats included", ea is not None and ea["relay"]["alice"]["received"] > 100)

        # 5
        proxy = LossyProxy(0.20)
        proxy.start()
        sa, sb = setup_call(alice, bob)
        ma, mb = media(sa, sb, a_port=proxy.port, seconds=5.0)
        ra, rb = ma.stop(), mb.stop()
        proxy.stop = True
        alice.send({"type": "call_end", "call_id": sa["call_id"]})
        relay = (bob.expect("call_ended") or {}).get("relay", {})
        alice.expect("call_ended")
        print(f"      alice sent {ra['sent']}, proxy dropped {proxy.dropped}; bob: {rb}")
        check(5, "bob detects alice's lost packets from seq numbers", rb["lost"] > 0)
        check(5, "detected loss roughly matches what was dropped",
              abs(rb["lost"] - proxy.dropped) <= 3)
        check(5, "lost packets never recovered (received + lost == expected)",
              rb["received"] + rb["lost"] == rb["expected"])
        check(5, f"relay saw the same inbound loss (relay {relay.get('alice', {}).get('lost')}, bob {rb['lost']})",
              abs(relay.get("alice", {}).get("lost", -99) - rb["lost"]) <= 3)
        check(5, "other direction unaffected", ra["lost"] == 0)

        # 6 disconnect mid-call
        sa, sb = setup_call(alice, bob)
        bob.close()
        e = alice.expect("call_ended")
        check(6, "disconnect mid-call ends call", e is not None and "disconnected" in e["reason"])
        alice.close(); old.close(); third.close()

        # 8  browser calls
        wa, wb = Client("webann", features=["webcall"]), Client("webbob", features=["webcall"])
        desk = Client("deskdan")
        wa.send({"type": "call", "to": "deskdan"})
        check(8, "web user cannot call a desktop user",
              "different clients" in (wa.expect("error") or {}).get("reason", ""))
        wa.send({"type": "rtc", "call_id": "nope", "data": {"type": "offer", "sdp": "x"}})
        check(8, "rtc outside a call rejected", "no active web call" in (wa.expect("error") or {}).get("reason", ""))
        wa.send({"type": "call", "to": "webbob"})
        inv = wb.expect("call_invite"); wa.expect("call_ringing")
        wb.send({"type": "call_answer", "call_id": inv["call_id"], "accept": True})
        ca, cb = wa.expect("call_start"), wb.expect("call_start")
        check(8, "both get webrtc call_start with roles",
              ca and cb and ca["mode"] == cb["mode"] == "webrtc" and (ca["role"], cb["role"]) == ("offerer", "answerer"))
        ice = ca["ice"]
        want = base64.b64encode(hmac.new(b"unit-test-secret", ice["username"].encode(), hashlib.sha1).digest()).decode()
        check(8, "TURN credential is HMAC-SHA1 of username with the secret", ice["credential"] == want)
        check(8, "TURN url points at the configured host", ice["urls"] == ["turn:203.0.113.7:3478?transport=udp"])
        check(8, "username carries a future expiry and the user name",
              int(ice["username"].split(":")[0]) > time.time() and ice["username"].endswith(":webann"))
        check(8, "secret itself never sent", "unit-test-secret" not in repr(ca) + repr(cb))
        check(8, "relay-only policy advertised", ca["force_relay"] is True)
        wa.send({"type": "rtc", "call_id": ca["call_id"], "data": {"type": "offer", "sdp": "v=0..."}})
        got = wb.expect("rtc")
        check(8, "offer relayed to the other side only", got is not None and got["data"]["type"] == "offer")
        wb.send({"type": "rtc", "call_id": cb["call_id"], "data": {"candidate": "candidate:1 1 udp 1 1.2.3.4 5 typ relay"}})
        got = wa.expect("rtc")
        check(8, "ICE candidate relayed back", got is not None and "candidate" in got["data"])
        wa.send({"type": "rtc", "call_id": ca["call_id"], "data": {"type": "offer", "sdp": "x" * 4000}})
        check(8, "oversized signalling rejected, connection survives",
              "too large" in (wa.expect("error") or {}).get("reason", ""))
        eve = Client("eve", features=["webcall"])
        eve.send({"type": "rtc", "call_id": ca["call_id"], "data": {"type": "offer", "sdp": "x"}})
        check(8, "outsider cannot inject signalling", "no active web call" in (eve.expect("error") or {}).get("reason", ""))
        wa.send({"type": "call_end", "call_id": ca["call_id"]})
        ea, eb = wa.expect("call_ended"), wb.expect("call_ended")
        check(8, "hang-up ends web call for both", ea is not None and eb is not None and "hung up" in eb["reason"])
        for c in (wa, wb, desk, eve):
            c.close()
    finally:
        proc.terminate()
        proc.wait()

    # unit: sequence wrap-around and reordering
    st = rtp.SeqStats()
    for seq in [65533, 65534, 65535, 0, 2, 1, 3]:
        st.update(seq, 0)
    s = st.summary()
    check("U", "seq wrap 65535->0 handled", s["expected"] == 7 and s["lost"] == 0)
    check("U", "reordered packet counted", s["out_of_order"] == 1)
    check("U", "mu-law round trip", all(abs(v - x) <= max(16, abs(x) // 16)
                                        for x in (-30000, -1000, 0, 5, 1000, 30000)
                                        for v in rtp.ulaw_decode(rtp.ulaw_encode([x]))))

    print(f"\n{passed}/{passed + failed} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
