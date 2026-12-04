#!/usr/bin/env bash
# Live TCP-vs-UDP loss demo (run ON THE VM while two GUI clients are in a call).
#
#   bash call_loss.sh <loss_pct> <seconds> [capture.pcap]
#   e.g. bash call_loss.sh 10 300               # 10% loss for 5 minutes
#        bash call_loss.sh 10 120 demo.pcap     # same, and also record a capture on the VM
#
# Randomly drops <loss_pct>% of INCOMING packets on BOTH the TCP chat port and the
# UDP call port at the same time, so one Wireshark capture shows the contrast:
#   TCP 5000 -> the sender retransmits; every chat message still arrives, in order.
#   UDP 5002 -> the dropped RTP packets are simply gone; the receiver sees gaps in
#               the sequence numbers and nothing ever resends them.
# iptables (not tc netem) is used for the same reason as in experiment 2: tcpdump
# on the VM records an incoming packet before iptables drops it.
# The rules are removed automatically at the end, on Ctrl+C, or on error.
set -euo pipefail

LOSS="${1:?usage: bash call_loss.sh <loss_pct> <seconds> [capture.pcap]}"
SECS="${2:?usage: bash call_loss.sh <loss_pct> <seconds> [capture.pcap]}"
PCAP="${3:-}"
TCP_PORT="${CHAT_PORT:-5000}"
UDP_PORT="${CALL_UDP_PORT:-5002}"
PROB="$(awk -v p="$LOSS" 'BEGIN { printf "%.4f", p / 100 }')"
TAG="call-loss-demo"

RULE_TCP=(INPUT -p tcp --dport "$TCP_PORT" -m statistic --mode random --probability "$PROB" -m comment --comment "$TAG" -j DROP)
RULE_UDP=(INPUT -p udp --dport "$UDP_PORT" -m statistic --mode random --probability "$PROB" -m comment --comment "$TAG" -j DROP)
DUMP_PID=""

cleanup() {
    sudo iptables -D "${RULE_TCP[@]}" 2>/dev/null || true
    sudo iptables -D "${RULE_UDP[@]}" 2>/dev/null || true
    [ -n "$DUMP_PID" ] && sudo kill "$DUMP_PID" 2>/dev/null || true
    echo
    echo "Loss rules removed. Remaining $TAG rules: $(sudo iptables -S INPUT | grep -c "$TAG" || true)"
    echo "DROP counters are gone with the rules; see the summary printed above."
}
trap cleanup EXIT INT TERM

if [ -n "$PCAP" ]; then
    sudo tcpdump -i any -nn -s 0 -w "$PCAP" "tcp port $TCP_PORT or udp port $UDP_PORT" &
    DUMP_PID=$!
    sleep 1
fi

if [ "$LOSS" != "0" ]; then
    sudo iptables -I "${RULE_TCP[@]}"
    sudo iptables -I "${RULE_UDP[@]}"
fi
echo "Dropping ${LOSS}% of incoming TCP:$TCP_PORT and UDP:$UDP_PORT for ${SECS}s (Ctrl+C to stop early)"

for ((i = SECS; i > 0; i -= 5)); do
    sleep $(( i < 5 ? i : 5 ))
    sudo iptables -L INPUT -v -n -x | awk -v tag="$TAG" '
        $0 ~ tag { proto = ($0 ~ /tcp/) ? "TCP" : "UDP"; printf "  %s dropped so far: %s packets   ", proto, $1 }
        END { print "" }'
done
