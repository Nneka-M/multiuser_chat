#!/usr/bin/env python3
"""Latency + throughput measurement client (Experiments 2 and 4).

Usage: python measure.py <host> <port> [--label baseline] [--pings 100] [--burst 200] [--size 400]

Phase 1 (latency):    send --pings single messages one at a time; the app-level
                      round-trip time is send -> echo of that same message
                      coming back from the server (the server echoes group
                      messages to the sender too).
Phase 2 (throughput): send --burst messages of --size characters back-to-back
                      and time until every echo has returned.
A one-line summary is appended to results.csv so runs can be compared.
"""
import argparse
import csv
import os
import random
import socket
import statistics
import threading
import time

from protocol import FrameBuffer, MAX_TEXT, decode, encode

ap = argparse.ArgumentParser()
ap.add_argument("host")
ap.add_argument("port", type=int)
ap.add_argument("--label", default="run")
ap.add_argument("--pings", type=int, default=100)
ap.add_argument("--burst", type=int, default=200)
ap.add_argument("--size", type=int, default=400)
ap.add_argument("--csv", default="results.csv")
args = ap.parse_args()
if not 20 <= args.size <= MAX_TEXT:
    raise SystemExit(f"--size must be between 20 and {MAX_TEXT}")

username = f"m{random.randint(1000, 9999)}"
cond = threading.Condition()
arrivals: dict[str, float] = {}      # message id -> time its echo arrived
order: list[str] = []                # ids in the order the echoes arrived
welcome = threading.Event()
closed = threading.Event()


def receiver(sock: socket.socket):
    fb = FrameBuffer()
    try:
        while True:
            data = sock.recv(65536)
            if not data:
                break
            now = time.perf_counter()
            for raw in fb.feed(data):
                try:
                    m = decode(raw)
                except ValueError:
                    continue
                if m.get("type") == "welcome":
                    welcome.set()
                elif m.get("type") == "msg" and m.get("from") == username:
                    mid = m["text"].split("|", 1)[0]
                    with cond:
                        arrivals[mid] = now
                        order.append(mid)
                        cond.notify_all()
    except OSError:
        pass
    closed.set()
    with cond:
        cond.notify_all()


def wait_for(ids, timeout):
    """Block until every id has echoed back or the timeout passes."""
    end = time.perf_counter() + timeout
    with cond:
        while not all(i in arrivals for i in ids):
            left = end - time.perf_counter()
            if left <= 0 or closed.is_set():
                return False
            cond.wait(left)
    return True


t0 = time.perf_counter()
sock = socket.create_connection((args.host, args.port), timeout=15)
connect_ms = (time.perf_counter() - t0) * 1000       # ~ handshake time (1 RTT + SYN retries)
sock.settimeout(None)
threading.Thread(target=receiver, args=(sock,), daemon=True).start()
sock.sendall(encode({"type": "join", "username": username}))
if not welcome.wait(15):
    raise SystemExit("server did not accept join")
print(f"[{args.label}] connected to {args.host}:{args.port} as {username} (connect {connect_ms:.0f} ms)")

# ---------- Phase 1: sequential latency ----------
rtts = []
for i in range(args.pings):
    mid = f"p{i}"
    t_send = time.perf_counter()
    sock.sendall(encode({"type": "msg", "text": f"{mid}|ping"}))
    if wait_for([mid], 20):
        rtts.append((arrivals[mid] - t_send) * 1000)
    time.sleep(0.02)
print(f"latency phase done: {len(rtts)}/{args.pings} echoes")

# ---------- Phase 2: burst throughput ----------
ids = [f"b{i}" for i in range(args.burst)]
payloads = []
for mid in ids:
    head = f"{mid}|"
    payloads.append(head + "x" * (args.size - len(head)))
t_start = time.perf_counter()
for text in payloads:
    sock.sendall(encode({"type": "msg", "text": text}))
ok = wait_for(ids, 90)
got = [i for i in ids if i in arrivals]
t_end = max((arrivals[i] for i in got), default=t_start)
dur = max(t_end - t_start, 1e-9)
burst_order = [i for i in order if i.startswith("b")]
in_order = burst_order == [i for i in ids if i in arrivals]

# ---------- report ----------
rtts_sorted = sorted(rtts)
p95 = rtts_sorted[int(0.95 * (len(rtts_sorted) - 1))] if rtts_sorted else float("nan")
med = statistics.median(rtts) if rtts else float("nan")
row = {
    "label": args.label, "host": args.host, "pings_ok": len(rtts),
    "rtt_min_ms": round(min(rtts), 1) if rtts else "", "rtt_avg_ms": round(statistics.mean(rtts), 1) if rtts else "",
    "rtt_median_ms": round(med, 1), "rtt_p95_ms": round(p95, 1), "rtt_max_ms": round(max(rtts), 1) if rtts else "",
    "slow_over_2x_median": sum(r > 2 * med for r in rtts) if rtts else "",
    "burst_msgs": args.burst, "burst_received": len(got), "burst_in_order": in_order,
    "burst_seconds": round(dur, 2), "msgs_per_s": round(len(got) / dur, 1),
    "kb_per_s": round(len(got) * args.size / 1024 / dur, 1), "connect_ms": round(connect_ms),
}
print("\n=== RESULT:", args.label, "===")
for k, v in row.items():
    print(f"  {k:22s} {v}")
new = not os.path.exists(args.csv)
with open(args.csv, "a", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(row))
    if new:
        w.writeheader()
    w.writerow(row)
print(f"\nappended to {args.csv}")

try:
    sock.sendall(encode({"type": "quit"}))
    sock.shutdown(socket.SHUT_WR)
except OSError:
    pass
sock.close()
