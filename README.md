# Multi-User TCP Chat (Python)

Group chat + private messages over raw TCP sockets. Standard library only (Python 3.10+).

## Files
| File | Purpose |
|---|---|
| `server.py` | asyncio TCP server: accepts many clients, validates input, logs events |
| `client.py` | terminal client using a plain `socket` |
| `protocol.py` | newline-delimited JSON framing (`FrameBuffer`) shared by both |
| `test_chat.py` | automated test log (26 checks: framing, malformed input, 3 clients, reconnect, RST) |
| `rtp.py` | RTP header (RFC 3550), sequence/loss/jitter statistics, G.711 mu-law codec (stdlib only) |
| `call_media.py` | client side of a voice call: mic or test tone -> RTP over UDP -> playback |
| `test_call.py` | 40 checks for calls: signalling, relay, loss detection, browser-call signalling and TURN credentials |
| `call_loss.sh` | VM script: drop N% of incoming TCP 5000 **and** UDP 5002 at once for the live demo |
| `web/index.html` | mobile web chat page, now with browser (WebRTC) voice calls |
| `setup_turn.sh` | VM script: installs the coturn relay for browser calls and wires `server.py` to it |o

| `call_loss_web.sh` | same loss demo for browser calls (TCP 8080 + UDP 3478) |

## Run locally
```bash
python server.py                       # listens on 0.0.0.0:5000
python client.py 127.0.0.1 5000 alice  # terminal 2
python client.py 127.0.0.1 5000 bob    # terminal 3
```
Config (environment variables, no secrets in code): `CHAT_HOST`, `CHAT_PORT`, `CHAT_LOG`, `CALL_UDP_PORT`.

Client commands: plain text = group message, `/dm <user> <text>`, `/users`, `/quit`.

## Message protocol
Transport: TCP. Encoding: UTF-8. Framing: **one JSON object per line, terminated by `\n`**.
Max frame 4096 bytes; max chat text 500 characters; username `^[A-Za-z0-9_]{3,16}$`.

Client -> server
```json
{"type":"join","username":"alice"}
{"type":"msg","text":"hello everyone"}
{"type":"dm","to":"bob","text":"hi bob"}
{"type":"users"}
{"type":"quit"}
```
Server -> client
```json
{"type":"welcome","username":"alice","users":["alice","bob"]}
{"type":"msg","from":"bob","text":"hello","ts":"14:03:22"}
{"type":"dm","from":"bob","text":"psst","ts":"14:03:30"}
{"type":"system","text":"bob joined"}
{"type":"users","users":["alice","bob"]}
{"type":"error","reason":"username already in use"}
```

## Voice call over UDP (GUI client)
Chat stays on TCP. A call is **set up** over the same TCP connection, but the **audio** travels as
RTP over UDP through a relay in `server.py` (UDP port `CALL_UDP_PORT`, default 5002). The relay is
needed because both callers are normally behind NAT and cannot reach each other directly.

```
alice GUI --TCP 5000: call / call_answer / call_end--> server <--TCP 5000-- bob GUI
alice GUI --RTP/UDP--> server:5002 (relay, forwards once, never retransmits) --RTP/UDP--> bob GUI
```

Extra protocol messages (newline-delimited JSON, same framing as chat):
```json
{"type":"join","username":"alice","features":["call"]}         // client supports calls
{"type":"call","to":"bob"}
{"type":"call_ringing","call_id":"9f2c11aa","to":"bob"}           // server -> caller
{"type":"call_invite","call_id":"9f2c11aa","from":"alice"}        // server -> callee
{"type":"call_answer","call_id":"9f2c11aa","accept":true}
{"type":"call_start","call_id":"9f2c11aa","peer":"bob","udp_port":5002,
 "ssrc":2071012979,"peer_ssrc":2242076345,"codec":"PCMU/8000","ptime_ms":20}
{"type":"call_end","call_id":"9f2c11aa"}
{"type":"call_ended","call_id":"9f2c11aa","reason":"bob hung up","relay":{...per-direction stats...}}
```
Media: RTP, payload type 0 (G.711 mu-law), 8000 Hz, one packet per 20 ms (160-byte payload, 50 packets/s).
The server-assigned SSRC identifies each sender to the relay. The receiver detects loss only from gaps
in the RTP sequence numbers, plays silence for each missing packet and never asks for it again.

Audio needs `pip install sounddevice`; without it (or with "Send test tone" ticked) a 440 Hz tone is
sent, so the packet stream works on any machine. Each finished call appends a row to `results_call.csv`.
Web (browser) users cannot be called: browsers cannot open raw UDP sockets.

## Voice call in the browser (WebRTC)
A browser cannot open a raw UDP socket, but WebRTC sends audio over UDP for it. Call setup (invite,
accept, SDP offer/answer, ICE candidates) goes over the same chat WebSocket -> TCP path as chat messages
(`rtc` messages relayed by `server.py`). The audio is SRTP/Opus over UDP, **forced through a TURN relay
(coturn) on the VM** (`iceTransportPolicy: "relay"`), so every packet crosses the VM where it can be
dropped and captured.

```
browser A --WebSocket/TCP 8080--> gateway --TCP 5000--> server.py <-- ... <-- browser B   (setup only)
browser A --SRTP/UDP--> VM:3478 (coturn relay) --SRTP/UDP--> browser B                    (the call)
```
Server environment: `TURN_HOST`, `TURN_PORT` (3478), `TURN_SECRET` (set by `setup_turn.sh`; the secret is
never sent to browsers, which get temporary HMAC credentials), `WEB_CALL_RELAY_ONLY` (default 1).
Web users call web users; desktop users call desktop users (join `features`: `webcall` vs `call`).
Chrome only allows the microphone on `https://` or localhost; on plain http the page sends a test tone,
or enable `chrome://flags/#unsafely-treat-insecure-origin-as-secure` for the server address.

Wireshark: capture `udp.port==3478`, then Analyze > Enabled Protocols > tick `rtp_stun` ("RTP over TURN"),
then Telephony > RTP > RTP Streams. The audio is encrypted, but the RTP header (sequence numbers) is not.
A few padded packets are not recognised by that decoder, so a clean call can show ~0.5-1% "lost".

## Tests
```bash
python test_chat.py                 # spawns its own local server on port 5055
python test_chat.py <server-ip> 5000   # test an already-running (e.g. GCP) server
python test_call.py                 # call feature, local server on TCP 5065 / UDP 5066
```
