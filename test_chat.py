#!/usr/bin/env python3
"""Automated test log: framing, validation, malformed input, 3 simultaneous
clients, reconnect, abrupt termination. Starts its own server on a test port.

Run:  python test_chat.py [host] [port]      (defaults: spawn local server on 5055)
If you pass a host/port it tests an ALREADY RUNNING server (e.g. the GCP VM).
"""
import json
import os
import socket
import subprocess
import sys
import time

from protocol import FrameBuffer, encode

EXTERNAL = len(sys.argv) > 1
HOST = sys.argv[1] if EXTERNAL else "127.0.0.1"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 5055
results = []


def check(name, cond):
    results.append((name, bool(cond)))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}")


class Conn:
    def __init__(self):
        self.s = socket.create_connection((HOST, PORT), timeout=3)
        self.fb = FrameBuffer()
        self.q = []

    def send_raw(self, b):
        self.s.sendall(b)

    def send(self, obj):
        self.s.sendall(encode(obj))

    def recv_until(self, pred, timeout=3):
        end = time.time() + timeout
        while time.time() < end:
            for m in list(self.q):
                if pred(m):
                    self.q.remove(m)
                    return m
            try:
                data = self.s.recv(4096)
            except socket.timeout:
                continue
            if not data:
                return None
            self.q += [json.loads(f) for f in self.fb.feed(data)]
        return None

    def join(self, name):
        self.send({"type": "join", "username": name})
        return self.recv_until(lambda m: m["type"] in ("welcome", "error"))

    def close(self):
        self.s.close()


proc = None
if not EXTERNAL:
    env = dict(os.environ, CHAT_HOST="127.0.0.1", CHAT_PORT=str(PORT), CHAT_LOG="test_server.log",
               CALL_UDP_PORT=str(PORT + 1))
    proc = subprocess.Popen([sys.executable, "server.py"], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1)

try:
    # 1. Basic join + group message between two users
    a, b = Conn(), Conn()
    check("1  join alice", a.join("alice")["type"] == "welcome")
    check("1  join bob", b.join("bob")["type"] == "welcome")
    a.send({"type": "msg", "text": "hello bob"})
    m = b.recv_until(lambda m: m["type"] == "msg")
    check("1  bob receives alice's group message", m and m["from"] == "alice" and m["text"] == "hello bob")
    b.send({"type": "msg", "text": "hi alice"})
    m = a.recv_until(lambda m: m["type"] == "msg" and m["from"] == "bob")
    check("1  alice receives bob's reply (both directions)", m is not None)

    # 2. Framing: one message SPLIT across multiple TCP segments
    full = encode({"type": "msg", "text": "split message"})
    a.send_raw(full[:7]); time.sleep(0.3)
    a.send_raw(full[7:20]); time.sleep(0.3)
    a.send_raw(full[20:])
    m = b.recv_until(lambda m: m["type"] == "msg" and m["text"] == "split message")
    check("2  message split over 3 sends is reassembled", m is not None)

    # 3. Framing: several messages COMBINED in a single send
    blob = b"".join(encode({"type": "msg", "text": f"combo {i}"}) for i in range(3))
    a.send_raw(blob)
    got = [b.recv_until(lambda m, i=i: m["type"] == "msg" and m["text"] == f"combo {i}") for i in range(3)]
    check("3  3 messages in one send are delivered separately & in order", all(got))

    # 4. Malformed / invalid input must not crash server or kill session
    a.send_raw(b"this is not json\n")
    check("4  malformed JSON -> error reply", a.recv_until(lambda m: m["type"] == "error"))
    a.send_raw(b'[1,2,3]\n')
    check("4  JSON non-object -> error reply", a.recv_until(lambda m: m["type"] == "error"))
    a.send({"type": "bogus"})
    check("4  unknown type -> error reply", a.recv_until(lambda m: m["type"] == "error"))
    a.send({"type": "msg", "text": ""})
    check("4  empty text -> error reply", a.recv_until(lambda m: m["type"] == "error"))
    a.send({"type": "msg", "text": "x" * 600})
    check("4  over-long text -> error reply", a.recv_until(lambda m: m["type"] == "error"))
    a.send({"type": "msg", "text": "still alive"})
    check("4  session still works after bad input",
          b.recv_until(lambda m: m["type"] == "msg" and m["text"] == "still alive"))

    # 5. Username validation
    c = Conn()
    check("5  duplicate username rejected", c.join("alice")["type"] == "error")
    check("5  invalid username rejected", c.join("bad name!")["type"] == "error")
    c.send({"type": "msg", "text": "sneaky"})
    check("5  must join before chatting", c.recv_until(lambda m: m["type"] == "error"))

    # 6. Three simultaneous clients + DM
    check("6  third client joins while others connected", c.join("carol")["type"] == "welcome")
    c.send({"type": "msg", "text": "from carol"})
    check("6  all three see carol's message",
          a.recv_until(lambda m: m.get("from") == "carol") and b.recv_until(lambda m: m.get("from") == "carol"))
    a.send({"type": "dm", "to": "bob", "text": "psst"})
    check("6  DM reaches bob", b.recv_until(lambda m: m["type"] == "dm" and m["text"] == "psst"))
    check("6  DM not leaked to carol", c.recv_until(lambda m: m["type"] == "dm", timeout=1) is None)

    # 7. Graceful disconnect + reconnect while others stay connected
    b.send({"type": "quit"}); b.close()
    check("7  others told bob left", a.recv_until(lambda m: m["type"] == "system" and "bob left" in m["text"]))
    b2 = Conn()
    check("7  bob reconnects with same username", b2.join("bob")["type"] == "welcome")
    a.send({"type": "msg", "text": "welcome back"})
    check("7  reconnected bob receives messages", b2.recv_until(lambda m: m.get("text") == "welcome back"))

    # 8. Abrupt termination (RST) -> server cleans up, name freed
    c.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
    c.close()                                   # linger 0 => RST instead of FIN
    check("8  abrupt kill detected, others notified",
          a.recv_until(lambda m: m["type"] == "system" and "carol left" in m["text"]))
    c2 = Conn()
    check("8  username freed after abrupt kill", c2.join("carol")["type"] == "welcome")

    # 9. Oversized frame without newline -> connection dropped, server survives
    d = Conn()
    d.send_raw(b"A" * 10000)
    reply = d.recv_until(lambda m: m["type"] == "error")
    check("9  oversized frame rejected with error", reply is not None)
    a.send({"type": "msg", "text": "server survived"})
    check("9  server still serving others", b2.recv_until(lambda m: m.get("text") == "server survived"))
finally:
    if proc:
        proc.terminate()

passed = sum(ok for _, ok in results)
print(f"\n{passed}/{len(results)} checks passed")
sys.exit(0 if passed == len(results) else 1)
