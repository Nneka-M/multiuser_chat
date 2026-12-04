#!/usr/bin/env bash
# Live loss demo for BROWSER calls (run on the VM during a web call):
#     bash call_loss_web.sh <loss_pct> <seconds> [capture.pcap]
# Drops <loss_pct>% of incoming packets on the web page's TCP port (8080: chat WebSocket) and on the TURN
# relay's UDP port (3478: call audio) at the same time. TCP retransmits; the audio packets are just gone.
export CHAT_PORT="${WEB_PORT:-8080}"
export CALL_UDP_PORT="${TURN_PORT:-3478}"
exec bash "$(cd "$(dirname "$0")" && pwd)/call_loss.sh" "$@"
