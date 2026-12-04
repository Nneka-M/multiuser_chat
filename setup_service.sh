#!/usr/bin/env bash
# Installs the chat server as a systemd service (starts on boot, restarts on crash).
# Run from the folder that contains server.py:   bash setup_service.sh
set -euo pipefail

APP_DIR="$(cd "$(dirname "$0")" && pwd)"
PORT="${CHAT_PORT:-5000}"

sudo tee /etc/systemd/system/tcp-chat.service >/dev/null <<UNIT
[Unit]
Description=TCP multi-user chat server
After=network.target

[Service]
Type=simple
User=$USER
WorkingDirectory=$APP_DIR
Environment=CHAT_HOST=0.0.0.0
Environment=CHAT_PORT=$PORT
Environment=CHAT_LOG=$APP_DIR/server.log
ExecStart=/usr/bin/python3 $APP_DIR/server.py
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT

sudo systemctl daemon-reload
sudo systemctl enable --now tcp-chat
sleep 1
systemctl --no-pager --lines=8 status tcp-chat || true
echo
echo "Listening sockets on port $PORT:"
ss -tln | grep ":$PORT" || echo "(nothing listening - check the status above)"
