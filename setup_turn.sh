#!/usr/bin/env bash
# Installs a TURN relay (coturn) on this VM so BROWSER calls send their audio over UDP through the VM,
# then tells the chat server how to reach it. Run on the VM from the folder that holds server.py:
#
#     bash setup_turn.sh                 # public IP is read from the GCP metadata server
#     bash setup_turn.sh 34.35.10.214    # or pass the VM's external IP yourself
#
# Why a relay: two browsers normally try to send audio straight to each other. We FORCE the audio through
# this relay (iceTransportPolicy "relay") so every packet crosses the VM, where call_loss_web.sh can drop
# some and Wireshark can show the loss. The relay credentials are temporary: server.py derives them from a
# secret that is stored only in /etc/tcp-chat-turn.secret (root only) and the systemd drop-in below.
set -euo pipefail

APP_DIR="$(cd "$(dirname "$0")" && pwd)"
TURN_PORT=3478
MIN_PORT=49160
MAX_PORT=49200
SECRET_FILE=/etc/tcp-chat-turn.secret

PUBLIC_IP="${1:-}"
if [ -z "$PUBLIC_IP" ]; then
    PUBLIC_IP="$(curl -s -m 3 -H 'Metadata-Flavor: Google' \
        http://metadata.google.internal/computeMetadata/v1/instance/network-interfaces/0/access-configs/0/external-ip || true)"
fi
[ -n "$PUBLIC_IP" ] || { echo "Could not detect the external IP. Run: bash setup_turn.sh <external-ip>"; exit 1; }
PRIVATE_IP="$(hostname -I | awk '{print $1}')"
echo "External IP: $PUBLIC_IP   internal IP: $PRIVATE_IP"

if [ ! -s "$SECRET_FILE" ]; then
    openssl rand -hex 24 | sudo tee "$SECRET_FILE" >/dev/null
    sudo chmod 600 "$SECRET_FILE"
fi
SECRET="$(sudo cat "$SECRET_FILE")"

sudo DEBIAN_FRONTEND=noninteractive apt-get install -y coturn >/dev/null
echo 'TURNSERVER_ENABLED=1' | sudo tee /etc/default/coturn >/dev/null

sudo tee /etc/turnserver.conf >/dev/null <<CONF
listening-port=$TURN_PORT
external-ip=$PUBLIC_IP/$PRIVATE_IP
min-port=$MIN_PORT
max-port=$MAX_PORT
fingerprint
use-auth-secret
static-auth-secret=$SECRET
realm=tcp-chat
no-tls
no-dtls
no-tcp-relay
no-cli
no-multicast-peers
simple-log
log-file=/var/log/turn.log
CONF

sudo systemctl enable coturn >/dev/null 2>&1 || true
sudo systemctl restart coturn

# Give the chat server its relay address and secret through a systemd drop-in (readable by root only).
sudo mkdir -p /etc/systemd/system/tcp-chat.service.d
sudo tee /etc/systemd/system/tcp-chat.service.d/turn.conf >/dev/null <<DROPIN
[Service]
Environment=TURN_HOST=$PUBLIC_IP
Environment=TURN_PORT=$TURN_PORT
Environment=TURN_SECRET=$SECRET
DROPIN
sudo chmod 600 /etc/systemd/system/tcp-chat.service.d/turn.conf
sudo systemctl daemon-reload
sudo systemctl restart tcp-chat
sleep 1

echo
echo "--- coturn:"; systemctl --no-pager --lines=3 status coturn || true
echo "--- chat server:"; sudo journalctl -u tcp-chat -n 4 --no-pager || true
echo "--- UDP listeners:"; sudo ss -ulpn | grep -E ":($TURN_PORT|5002)\b" || echo "(nothing on UDP $TURN_PORT - check coturn status above)"
cat <<MSG

Next: open the firewall for the relay (UDP $TURN_PORT and the relay ports $MIN_PORT-$MAX_PORT), e.g. in Cloud Shell:
  gcloud compute firewall-rules create allow-turn-udp --allow=udp:$TURN_PORT,udp:$MIN_PORT-$MAX_PORT --target-tags=chat-server --source-ranges=0.0.0.0/0
(Console: VPC network > Firewall > Create rule, ingress, target tag chat-server, UDP 3478 and 49160-49200.)
MSG
