#!/usr/bin/env python3
"""UDP counterpart of measure.py: sends numbered datagrams to udp_server.py.

Usage: python udp_test.py <host> <port> [--label udp_baseline] [--count 100] [--timeout 1.0]

Phase "sequential": send one datagram, wait up to --timeout for its echo, repeat
                    (same pattern as the TCP ping phase in measure.py).
Phase "burst":      send all datagrams back-to-back, then collect echoes for 3 s.
For each phase it reports sent / received / lost, out-of-order and duplicate
echoes, and latency of the echoes that did arrive. Lost datagrams are NEVER
retransmitted - UDP has no recovery; that is the point of the comparison.
"""
import argparse
import csv
import os
import socket
import statistics
import time

ap = argparse.ArgumentParser()
ap.add_argument("host")
ap.add_argument("port", type=int)
ap.add_argument("--label", default="udp_run")
ap.add_argument("--count", type=int, default=100)
ap.add_argument("--timeout", type=float, default=1.0)
ap.add_argument("--csv", default="results_udp.csv")
args = ap.parse_args()


def make(seq: int) -> bytes:
    return f"UDPTEST|{seq:05d}|".encode().ljust(100, b"x")      # 100-byte numbered datagram


def parse(data: bytes):
    try:
        return int(data.split(b"|")[1])
    except (IndexError, ValueError):
        return None


def summarize(phase, sent_at, recv_log):
    """recv_log = list of (seq, arrival_time) in the order echoes arrived."""
    seen, dups, ooo, hi = {}, 0, 0, -1
    for seq, t in recv_log:
        if seq in seen:
            dups += 1
            continue
        seen[seq] = t
        if seq < hi:
            ooo += 1                      # arrived after a higher-numbered one
        hi = max(hi, seq)
    lat = [(seen[s] - sent_at[s]) * 1000 for s in seen]
    lost = args.count - len(seen)
    med = statistics.median(lat) if lat else float("nan")
    ls = sorted(lat)
    row = {
        "label": args.label, "phase": phase, "sent": args.count, "received": len(seen), "lost": lost,
        "loss_pct": round(100 * lost / args.count, 1), "out_of_order": ooo, "duplicates": dups,
        "rtt_min_ms": round(min(lat), 1) if lat else "", "rtt_avg_ms": round(statistics.mean(lat), 1) if lat else "",
        "rtt_median_ms": round(med, 1), "rtt_p95_ms": round(ls[int(0.95 * (len(ls) - 1))], 1) if ls else "",
        "rtt_max_ms": round(max(lat), 1) if lat else "",
        "lost_seq": " ".join(str(s) for s in range(args.count) if s not in seen) or "-",
    }
    return row


sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
addr = (args.host, args.port)
rows = []

# ---------- sequential ----------
sent_at, recv_log = {}, []
for i in range(args.count):
    sent_at[i] = time.perf_counter()
    sock.sendto(make(i), addr)
    end = time.perf_counter() + args.timeout
    while True:
        left = end - time.perf_counter()
        if left <= 0:
            break
        sock.settimeout(left)
        try:
            data, _ = sock.recvfrom(2048)
        except socket.timeout:
            break
        seq = parse(data)
        if seq is not None:
            recv_log.append((seq, time.perf_counter()))
            if seq == i:
                break
rows.append(summarize("sequential", sent_at, recv_log))

# ---------- burst ----------
time.sleep(1)                              # let stragglers from phase 1 arrive and be ignored
sock.settimeout(0.2)
try:
    while True:
        sock.recvfrom(2048)
except socket.timeout:
    pass
sent_at, recv_log = {}, []
for i in range(args.count):
    sent_at[i] = time.perf_counter()
    sock.sendto(make(i), addr)
end = time.perf_counter() + 3.0
while True:
    left = end - time.perf_counter()
    if left <= 0:
        break
    sock.settimeout(left)
    try:
        data, _ = sock.recvfrom(2048)
    except socket.timeout:
        break
    seq = parse(data)
    if seq is not None:
        recv_log.append((seq, time.perf_counter()))
rows.append(summarize("burst", sent_at, recv_log))

# ---------- report ----------
for r in rows:
    print(f"\n=== {r['label']} / {r['phase']} ===")
    for k, v in r.items():
        if k not in ("label", "phase"):
            print(f"  {k:14s} {v}")
new = not os.path.exists(args.csv)
with open(args.csv, "a", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    if new:
        w.writeheader()
    w.writerows(rows)
print(f"\nappended to {args.csv}")
