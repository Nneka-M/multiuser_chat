#!/usr/bin/env bash
# Installs the web gateway (mobile web UI + WebSocket bridge) as a systemd service.
# Run from the folder that contains web_gateway.py:   bash setup_web_service.sh
# The chat server service (tcp-chat) must already be installed.
set -euo pipefail

APP_DIR="$(cd "$(dirname "$0")" && pwd)"
WEB_PORT="${WEB_PORT:-8080}"
CHAT_PORT="${CHAT_PORT:-5000}"

[ -f "$APP_DIR/web/index.html" ] || { echo "web/index.html not found next to this script"; exit 1; }

sudo tee /etc/systemd/system/tcp-chat-web.service >/dev/null <<UNIT
[Unit]
Description=TCP chat web gateway (WebSocket bridge + mobile UI)
After=network.target tcp-chat.service
Wants=tcp-chat.service

[Service]
Type=simple
User=$USER
WorkingDirectory=$APP_DIR
Environment=WEB_HOST=0.0.0.0
Environment=WEB_PORT=$WEB_PORT
Environment=CHAT_TARGET_HOST=127.0.0.1
Environment=CHAT_TARGET_PORT=$CHAT_PORT
Environment=WEB_LOG=$APP_DIR/gateway.log
ExecStart=/usr/bin/python3 $APP_DIR/web_gateway.py
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT

sudo systemctl daemon-reload
sudo systemctl enable --now tcp-chat-web
sleep 1
systemctl --no-pager --lines=6 status tcp-chat-web || true
echo
echo "Listening sockets:"
ss -tln | grep -E ":($WEB_PORT|$CHAT_PORT)\b" || echo "(nothing listening - check the status above)"
echo
echo "Health check from the VM itself:"
curl -s "http://127.0.0.1:$WEB_PORT/healthz" && echo " <- gateway is up" || echo "gateway not answering"
