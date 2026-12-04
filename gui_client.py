#!/usr/bin/env python3
"""Tkinter GUI chat client over a plain TCP socket (same protocol as client.py).

Usage: python gui_client.py [host] [port] [username]
Threads: the network thread blocks on sock.recv() and pushes parsed messages
into a queue; the Tk main thread polls the queue (Tk is not thread-safe).

Voice call: pick a user and press "Call". Signalling (invite/answer/hang-up) goes
over this same TCP connection; the audio goes as RTP over UDP to the server's
relay port (call_media.py). Live counters show packets sent, received and LOST.
"""
import queue
import socket
import sys
import threading
import time
import tkinter as tk
from tkinter import messagebox, ttk

import call_media
from protocol import FrameBuffer, FrameTooLarge, decode, encode

CALL_CSV = "results_call.csv"


class ChatApp:
    def __init__(self, root: tk.Tk, host: str, port: str, user: str):
        self.root = root
        self.sock: socket.socket | None = None
        self.joined = False
        self.inbox: queue.Queue = queue.Queue()
        self.call: call_media.CallSession | None = None   # active UDP media session
        self.call_id: str | None = None                   # ringing or active call
        self.call_peer: str | None = None
        self.call_state = "idle"                          # idle | ringing_out | ringing_in | active
        root.title("TCP Chat + UDP Call")
        root.geometry("800x600")
        root.minsize(560, 380)

        # ---- connection bar ----
        bar = ttk.Frame(root, padding=6)
        bar.pack(fill="x")
        self.host_v, self.port_v, self.user_v = tk.StringVar(value=host), tk.StringVar(value=port), tk.StringVar(value=user)
        for label, var, w in (("Server", self.host_v, 18), ("Port", self.port_v, 6), ("Username", self.user_v, 14)):
            ttk.Label(bar, text=label).pack(side="left", padx=(0, 3))
            ttk.Entry(bar, textvariable=var, width=w).pack(side="left", padx=(0, 10))
        self.conn_btn = ttk.Button(bar, text="Connect", command=self.toggle_connection)
        self.conn_btn.pack(side="left")

        # ---- main area: transcript + online list ----
        body = ttk.Frame(root, padding=(6, 0))
        body.pack(fill="both", expand=True)
        left = ttk.Frame(body)
        left.pack(side="left", fill="both", expand=True)
        self.log = tk.Text(left, state="disabled", wrap="word", font=("TkDefaultFont", 10))
        sb = ttk.Scrollbar(left, command=self.log.yview)
        self.log.configure(yscrollcommand=sb.set)
        sb.pack(side="right", fill="y")
        self.log.pack(side="left", fill="both", expand=True)
        self.log.tag_configure("me", foreground="#1a5fb4")
        self.log.tag_configure("dm", foreground="#813d9c")
        self.log.tag_configure("system", foreground="#707070", font=("TkDefaultFont", 9, "italic"))
        self.log.tag_configure("error", foreground="#c01c28")

        right = ttk.Frame(body, padding=(8, 0, 0, 0))
        right.pack(side="right", fill="y")
        ttk.Label(right, text="Online (double-click to DM)").pack(anchor="w")
        self.users = tk.Listbox(right, width=20, exportselection=False)
        self.users.pack(fill="y", expand=True)
        self.users.bind("<Double-Button-1>", self.pick_dm_target)

        # ---- input row ----
        inp = ttk.Frame(root, padding=6)
        inp.pack(fill="x")
        self.dm_to: str | None = None
        self.target_lbl = ttk.Label(inp, text="To: everyone", width=16)
        self.target_lbl.pack(side="left")
        self.entry = ttk.Entry(inp)
        self.entry.pack(side="left", fill="x", expand=True, padx=6)
        self.entry.bind("<Return>", lambda e: self.send_text())
        self.send_btn = ttk.Button(inp, text="Send", command=self.send_text)
        self.send_btn.pack(side="left")
        ttk.Button(inp, text="Everyone", command=self.clear_target).pack(side="left", padx=(6, 0))

        # ---- call bar ----
        cb = ttk.Frame(root, padding=(6, 0, 6, 6))
        cb.pack(fill="x")
        self.call_btn = ttk.Button(cb, text="Call", command=self.call_clicked, width=8)
        self.call_btn.pack(side="left")
        self.decline_btn = ttk.Button(cb, text="Decline", command=self.decline_call, width=8)
        self.tone_v = tk.BooleanVar(value=not call_media.audio_available())
        self.tone_chk = ttk.Checkbutton(cb, text="Send test tone (not mic)", variable=self.tone_v)
        self.tone_chk.pack(side="right")
        self.call_info = tk.StringVar(value="No call. Select a user, then press Call.")
        ttk.Label(cb, textvariable=self.call_info, font=("TkFixedFont", 9)).pack(side="left", padx=8)
        if not call_media.audio_available():
            self.tone_chk.configure(state="disabled")

        # ---- status bar (shows the TCP 4-tuple: useful for the demo) ----
        self.status = tk.StringVar(value="Not connected")
        ttk.Label(root, textvariable=self.status, relief="sunken", anchor="w", padding=3).pack(fill="x", side="bottom")

        self.set_connected(False)
        root.protocol("WM_DELETE_WINDOW", self.on_close)
        root.after(100, self.poll)

    # ---------- helpers ----------
    def write(self, text: str, tag: str | None = None):
        self.log.configure(state="normal")
        self.log.insert("end", text + "\n", tag)
        self.log.configure(state="disabled")
        self.log.see("end")

    def set_connected(self, on: bool):
        self.conn_btn.configure(text="Disconnect" if on else "Connect")
        if not on:
            self.set_chat_enabled(False)
            self.joined = False
            self.users.delete(0, "end")
            self.clear_target()

    def set_chat_enabled(self, on: bool):
        state = "normal" if on else "disabled"
        self.entry.configure(state=state)
        self.send_btn.configure(state=state)

    def set_users(self, names):
        self.users.delete(0, "end")
        for n in names:
            self.users.insert("end", n)

    def pick_dm_target(self, _event=None):
        sel = self.users.curselection()
        if sel:
            name = self.users.get(sel[0])
            if name != self.user_v.get().strip():
                self.dm_to = name
                self.target_lbl.configure(text=f"DM to: {name}")
                self.entry.focus_set()

    def clear_target(self):
        self.dm_to = None
        self.target_lbl.configure(text="To: everyone")

    # ---------- networking ----------
    def toggle_connection(self):
        if self.sock:
            self.disconnect(send_quit=True)
        else:
            self.connect()

    def connect(self):
        host, user = self.host_v.get().strip(), self.user_v.get().strip()
        try:
            port = int(self.port_v.get())
            sock = socket.create_connection((host, port), timeout=8)   # TCP 3-way handshake
            sock.settimeout(None)
        except (ValueError, OSError) as exc:
            messagebox.showerror("Connection failed", f"Could not connect to {host}:{self.port_v.get()}\n\n{exc}")
            return
        self.sock = sock
        lip, lport = sock.getsockname()[:2]
        rip, rport = sock.getpeername()[:2]
        self.status.set(f"Connected: {lip}:{lport} (client)  ->  {rip}:{rport} (server)")
        self.set_connected(True)
        self.write(f"* connected to {rip}:{rport}", "system")
        threading.Thread(target=self.net_loop, args=(sock,), daemon=True).start()
        sock.sendall(encode({"type": "join", "username": user, "features": ["call"]}))

    def net_loop(self, sock: socket.socket):
        frames = FrameBuffer()
        try:
            while True:
                data = sock.recv(4096)
                if not data:
                    break
                for raw in frames.feed(data):
                    try:
                        self.inbox.put((sock, decode(raw)))
                    except ValueError:
                        pass
        except (OSError, FrameTooLarge):
            pass
        self.inbox.put((sock, None))            # None = connection ended

    def disconnect(self, send_quit=False):
        if self.call_state != "idle":
            self.finish_call("connection closed", {})
        sock, self.sock = self.sock, None
        if sock:
            try:
                if send_quit:
                    sock.sendall(encode({"type": "quit"}))
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
        self.set_connected(False)
        self.status.set("Not connected")

    def send_obj(self, obj: dict):
        if self.sock:
            try:
                self.sock.sendall(encode(obj))
            except OSError:
                self.write("! send failed: connection lost", "error")
                self.disconnect()

    # ---------- voice call (UDP) ----------
    def call_clicked(self):
        if self.call_state == "idle":
            sel = self.users.curselection()
            target = self.users.get(sel[0]) if sel else self.dm_to
            if not target or target == self.user_v.get().strip():
                messagebox.showinfo("Call", "Select another user in the Online list first.")
                return
            self.send_obj({"type": "call", "to": target})
        elif self.call_state == "ringing_in":
            self.send_obj({"type": "call_answer", "call_id": self.call_id, "accept": True})
        else:                                   # ringing_out or active -> hang up
            self.send_obj({"type": "call_end", "call_id": self.call_id})

    def decline_call(self):
        if self.call_state == "ringing_in":
            self.send_obj({"type": "call_answer", "call_id": self.call_id, "accept": False})

    def set_call_state(self, state: str, info: str):
        self.call_state = state
        self.call_info.set(info)
        self.call_btn.configure(text={"idle": "Call", "ringing_in": "Accept"}.get(state, "Hang up"))
        if state == "ringing_in":
            self.decline_btn.pack(side="left", after=self.call_btn, padx=(4, 0))
        else:
            self.decline_btn.pack_forget()
        self.tone_chk.configure(state="normal" if state == "idle" and call_media.audio_available() else "disabled")

    def start_media(self, m: dict):
        host = self.sock.getpeername()[0]
        self.call = call_media.CallSession(host, int(m["udp_port"]), int(m["ssrc"]), int(m["peer_ssrc"]),
                                           use_mic=not self.tone_v.get(),
                                           log=lambda t: self.inbox.put((self.sock, {"type": "_local", "text": t})))
        try:
            self.call.start()
        except OSError as exc:
            self.write(f"! could not open UDP socket: {exc}", "error")
            self.send_obj({"type": "call_end", "call_id": self.call_id})
            self.call = None
            return
        lip, lport = self.call.local_addr
        self.status.set(self.status.get().split("   |")[0] +
                        f"   |   UDP call: {lip}:{lport} -> {host}:{m['udp_port']}")
        self.write(f"* call with {m['peer']} started: RTP/UDP to {host}:{m['udp_port']} "
                   f"(my SSRC {int(m['ssrc']):08x}, peer SSRC {int(m['peer_ssrc']):08x}, {self.call.source})",
                   "system")
        self.root.after(500, self.refresh_call_stats)

    def refresh_call_stats(self):
        if self.call is None:
            return
        s = self.call.stats()
        self.call_info.set(f"In call with {self.call_peer}  {s['duration_s']:>5.0f}s | sent {s['sent']} | "
                           f"recv {s['received']}/{s['expected']} | LOST {s['lost']} ({s['loss_pct']}%) | "
                           f"out-of-order {s['out_of_order']} | jitter {s['jitter_ms']} ms")
        self.root.after(500, self.refresh_call_stats)

    def finish_call(self, reason: str, relay: dict):
        me = self.user_v.get().strip()
        stats = self.call.stop() if self.call else None
        self.call = None
        if stats:
            r_me, r_peer = relay.get(me, {}), relay.get(self.call_peer, {})
            self.write(f"* call with {self.call_peer} ended ({reason}). {stats['duration_s']} s, "
                       f"sent {stats['sent']}, received {stats['received']} of {stats['expected']} expected, "
                       f"LOST {stats['lost']} ({stats['loss_pct']}%), out of order {stats['out_of_order']}, "
                       f"jitter {stats['jitter_ms']} ms. Nothing was retransmitted.", "system")
            if r_me:
                self.write(f"  relay saw from you: {r_me['received']}/{r_me['expected']} "
                           f"(lost on the way in: {r_me['lost']}); from {self.call_peer}: "
                           f"{r_peer.get('received', '?')}/{r_peer.get('expected', '?')} "
                           f"(lost: {r_peer.get('lost', '?')})", "system")
            try:
                call_media.append_csv(CALL_CSV, {
                    "time": time.strftime("%Y-%m-%d %H:%M:%S"), "me": me, "peer": self.call_peer,
                    "server": self.host_v.get().strip(), **stats,
                    "relay_from_me_lost": r_me.get("lost", ""), "relay_from_peer_lost": r_peer.get("lost", ""),
                    "end_reason": reason})
            except OSError:
                pass
        else:
            self.write(f"* call ended: {reason}", "system")
        self.call_id = self.call_peer = None
        self.status.set(self.status.get().split("   |")[0])
        self.set_call_state("idle", "No call. Select a user, then press Call.")

    def send_text(self):
        text = self.entry.get().strip()
        if not text or not self.sock:
            return
        msg = {"type": "dm", "to": self.dm_to, "text": text} if self.dm_to else {"type": "msg", "text": text}
        try:
            self.sock.sendall(encode(msg))
            self.entry.delete(0, "end")
        except OSError:
            self.write("! send failed: connection lost", "error")
            self.disconnect()

    # ---------- UI-thread polling ----------
    def poll(self):
        try:
            while True:
                sock, msg = self.inbox.get_nowait()
                if sock is not self.sock:        # stale message from an old connection
                    continue
                if msg is None:
                    self.write("* connection closed by server", "system")
                    self.disconnect()
                else:
                    self.show(msg)
        except queue.Empty:
            pass
        self.root.after(100, self.poll)

    def show(self, m: dict):
        t = m.get("type")
        me = self.user_v.get().strip()
        if t == "msg":
            self.write(f"[{m['ts']}] {m['from']}: {m['text']}", "me" if m["from"] == me else None)
        elif t == "dm":
            who = f"you -> {m['to']}" if "to" in m else f"{m['from']} -> you"
            self.write(f"[{m['ts']}] (private) {who}: {m['text']}", "dm")
        elif t == "system":
            self.write(f"* {m['text']}", "system")
            if self.sock:
                self.sock.sendall(encode({"type": "users"}))   # refresh online list
        elif t == "welcome":
            self.joined = True
            self.set_chat_enabled(True)
            self.entry.focus_set()
            self.write(f"* joined as {m['username']}", "system")
            self.set_users(m["users"])
        elif t == "users":
            self.set_users(m["users"])
        elif t == "call_ringing":
            self.call_id, self.call_peer = m["call_id"], m["to"]
            self.set_call_state("ringing_out", f"Calling {m['to']}...")
            self.write(f"* calling {m['to']}...", "system")
        elif t == "call_invite":
            self.call_id, self.call_peer = m["call_id"], m["from"]
            self.set_call_state("ringing_in", f"Incoming call from {m['from']}")
            self.write(f"* incoming call from {m['from']}: press Accept or Decline", "system")
            self.root.bell()
        elif t == "call_start":
            if m.get("call_id") == self.call_id:
                self.set_call_state("active", f"In call with {m['peer']}")
                self.start_media(m)
        elif t == "call_ended":
            if m.get("call_id") == self.call_id:
                self.finish_call(m.get("reason", "ended"), m.get("relay") or {})
        elif t == "_local":
            self.write(f"! {m['text']}", "error")
        elif t == "error":
            self.write(f"! {m['reason']}", "error")
            if not self.joined:                       # join was rejected
                self.disconnect()
                self.status.set(f"Join rejected: {m['reason']}")
                messagebox.showwarning("Could not join", f"{m['reason']}\n\nChange the username and press Connect again.")

    def on_close(self):
        self.disconnect(send_quit=True)
        self.root.destroy()


def main():
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = sys.argv[2] if len(sys.argv) > 2 else "5000"
    user = sys.argv[3] if len(sys.argv) > 3 else ""
    root = tk.Tk()
    ChatApp(root, host, port, user)
    root.mainloop()


if __name__ == "__main__":
    main()
    