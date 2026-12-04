#!/usr/bin/env python3
"""Terminal chat client using a plain TCP socket.

Usage: python client.py [host] [port] [username]
Commands:  /dm <user> <text>   /users   /quit      (anything else = group message)
"""
import socket
import sys
import threading

from protocol import FrameBuffer, FrameTooLarge, decode, encode

host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
username = sys.argv[3] if len(sys.argv) > 3 else input("Username: ").strip()


def show(msg: dict) -> None:
    t = msg.get("type")
    if t == "msg":
        print(f"\r[{msg['ts']}] {msg['from']}: {msg['text']}")
    elif t == "dm":
        who = f"to {msg['to']}" if "to" in msg else "(private)"
        print(f"\r[{msg['ts']}] DM {msg['from']} {who}: {msg['text']}")
    elif t == "system":
        print(f"\r* {msg['text']}")
    elif t == "users":
        print("\r* online:", ", ".join(msg["users"]))
    elif t == "welcome":
        print(f"\r* connected as {msg['username']}; online: {', '.join(msg['users'])}")
    elif t == "error":
        print(f"\r! {msg['reason']}")


def receiver(sock: socket.socket) -> None:
    frames = FrameBuffer()
    try:
        while True:
            data = sock.recv(4096)
            if not data:
                print("\r* server closed the connection")
                break
            for raw in frames.feed(data):
                try:
                    show(decode(raw))
                except ValueError:
                    pass
    except (OSError, FrameTooLarge):
        pass
    finally:
        sock.close()
        print("Press Enter to exit.")


def main() -> None:
    sock = socket.create_connection((host, port), timeout=10)   # 3-way handshake happens here
    sock.settimeout(None)
    print(f"* local {sock.getsockname()} -> server {sock.getpeername()}")
    sock.sendall(encode({"type": "join", "username": username}))
    threading.Thread(target=receiver, args=(sock,), daemon=True).start()
    try:
        while True:
            line = input()
            if line == "/quit":
                sock.sendall(encode({"type": "quit"}))
                break
            elif line == "/users":
                sock.sendall(encode({"type": "users"}))
            elif line.startswith("/dm "):
                parts = line.split(" ", 2)
                if len(parts) == 3:
                    sock.sendall(encode({"type": "dm", "to": parts[1], "text": parts[2]}))
                else:
                    print("usage: /dm <user> <text>")
            elif line.strip():
                sock.sendall(encode({"type": "msg", "text": line}))
    except (EOFError, KeyboardInterrupt, OSError):
        pass
    finally:
        try:
            sock.shutdown(socket.SHUT_RDWR)   # sends FIN
        except OSError:
            pass
        sock.close()


if __name__ == "__main__":
    main()
