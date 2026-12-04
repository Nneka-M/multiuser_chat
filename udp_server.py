#!/usr/bin/env python3
"""UDP echo server for the TCP-vs-UDP comparison (NOT part of the chat app).

Every datagram received is sent straight back to its sender. UDP has no
connection, no acknowledgements and no retransmission: this server keeps no
per-client state and can't tell whether a reply arrived.

Config (environment variables): UDP_HOST (default 0.0.0.0), UDP_PORT (default 5001)
"""
import logging
import os
import socket

HOST = os.environ.get("UDP_HOST", "0.0.0.0")
PORT = int(os.environ.get("UDP_PORT", "5001"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                    handlers=[logging.StreamHandler(), logging.FileHandler("udp_server.log")])
log = logging.getLogger("udp")

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind((HOST, PORT))
log.info("UDP echo server listening on %s:%s", HOST, PORT)

count = 0
try:
    while True:
        data, addr = sock.recvfrom(2048)          # one recvfrom = exactly one datagram
        sock.sendto(data, addr)
        count += 1
        if count % 50 == 0:
            log.info("echoed %d datagrams (last from %s:%s)", count, *addr)
except KeyboardInterrupt:
    log.info("stopped after %d datagrams", count)
