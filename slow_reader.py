#!/usr/bin/env python3
"""Flow-control demo client: joins the chat, then STOPS reading from its socket.

While it sleeps, the kernel receive buffer fills, the advertised TCP window
shrinks to 0 and the sender (the server) must pause - that is TCP flow control.

Usage: python slow_reader.py <host> <port> [--stall 30] [--rcvbuf 8192]
Run a flooder (python measure.py ...) from another terminal while this sleeps.
"""
import argparse
import random
import socket
import time

from protocol import FrameBuffer, decode, encode

ap = argparse.ArgumentParser()
ap.add_argument("host")
ap.add_argument("port", type=int)
ap.add_argument("--stall", type=int, default=30, help="seconds to stop reading")
ap.add_argument("--rcvbuf", type=int, default=8192, help="receive buffer in bytes (small = window closes sooner)")
args = ap.parse_args()

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, args.rcvbuf)   # must be set BEFORE connect
s.connect((args.host, args.port))
print(f"connected {s.getsockname()} -> {s.getpeername()}, receive buffer = {s.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)} bytes")
name = f"slow{random.randint(100, 999)}"
s.sendall(encode({"type": "join", "username": name}))
print(f"joined as {name}; NOT reading for {args.stall}s ... start the flooder now")
time.sleep(args.stall)

print("resuming reads")
fb, got, t0 = FrameBuffer(), 0, time.time()
s.settimeout(3)
try:
    while True:
        data = s.recv(65536)
        if not data:
            break
        got += len(fb.feed(data))
except socket.timeout:
    pass
print(f"drained {got} messages in {time.time() - t0:.1f}s")
s.close()
