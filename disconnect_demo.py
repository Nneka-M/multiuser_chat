#!/usr/bin/env python3
"""Connect, join, send one message, then end the connection in a chosen way.
Used for Experiment 3 so every capture is reproducible.

Usage: python disconnect_demo.py <host> <port> <username> <mode>
  mode = quit   application-level {"type":"quit"} then normal close  (FIN handshake)
  mode = close  normal close() with no quit message                  (FIN handshake)
  mode = reset  abortive close: SO_LINGER(on, 0) then close()        (RST, no FIN)
"""
import socket
import struct
import sys
import time

from protocol import FrameBuffer, encode

host, port, user, mode = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
if mode not in ("quit", "close", "reset"):
    sys.exit("mode must be quit, close or reset")

s = socket.create_connection((host, port), timeout=5)
print(f"connected: local {s.getsockname()} -> server {s.getpeername()}")
s.sendall(encode({"type": "join", "username": user}))
time.sleep(1)
s.sendall(encode({"type": "msg", "text": f"hello from {user} ({mode} test)"}))
time.sleep(1)


def drain(seconds=0.5):
    """Read and discard everything the server has sent so far.
    Closing a socket that still has UNREAD received data makes the OS send RST
    instead of FIN, so a clean-FIN demo must drain first."""
    s.settimeout(seconds)
    try:
        while s.recv(4096):
            pass
    except (socket.timeout, OSError):
        pass


print(f"ending connection with mode '{mode}' ...")

if mode == "quit":
    s.sendall(encode({"type": "quit"}))
    drain()                          # server closes its side after quit
    s.close()
elif mode == "close":
    drain()
    s.close()                        # sends FIN
else:
    # l_onoff=1, l_linger=0 -> close() discards unsent data and sends RST
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()
print("done")
