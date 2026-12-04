"""Client side of the UDP voice call: capture -> RTP/UDP -> relay -> RTP/UDP -> playback.

The chat itself stays on TCP. Only the call audio uses UDP, because for live voice
a late packet is as useless as a lost one: retransmitting it (what TCP would do)
only adds delay. So lost packets are simply never recovered - the receiver notices
the gap in the RTP sequence numbers, plays 20 ms of silence for each missing
packet and carries on.

Audio needs the optional package `sounddevice` (pip install sounddevice). Without
it, or with "test tone" selected, a 440 Hz tone is sent instead of the microphone,
so the packet stream (and the Wireshark demo) works on any machine.
"""
import array
import csv
import math
import os
import queue
import socket
import threading
import time

import rtp

try:
    import sounddevice as sd          # optional
except Exception:                     # ImportError, or OSError if PortAudio is missing
    sd = None

DEVICE_RATES = (8000, 48000)          # try G.711's native rate first, else 48 kHz and convert


def audio_available() -> bool:
    return sd is not None


def _downsample(pcm: array.array, factor: int) -> array.array:
    if factor == 1:
        return pcm
    return array.array("h", (sum(pcm[i:i + factor]) // factor for i in range(0, len(pcm) - factor + 1, factor)))


def _upsample(samples, factor: int) -> array.array:
    if factor == 1:
        return array.array("h", samples)
    out = array.array("h")
    for s in samples:
        out.extend([s] * factor)
    return out


class CallSession:
    """One active call. Thread-safe stats via stats(); stop() returns the final summary."""

    def __init__(self, server_host: str, udp_port: int, ssrc: int, peer_ssrc: int,
                 use_mic: bool = True, play_audio: bool = True, log=print):
        self.addr = (server_host, udp_port)
        self.ssrc, self.peer_ssrc = ssrc, peer_ssrc
        self.want_mic = use_mic and sd is not None
        self.want_play = play_audio and sd is not None
        self.log = log
        self.rx = rtp.SeqStats()
        self.sent = 0
        self.late_dropped = 0
        self.started = None
        self.local_addr = None
        self.source = "tone"
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._play_q: queue.Queue = queue.Queue(maxsize=50)
        self._mic_q: queue.Queue = queue.Queue(maxsize=50)
        self._in_stream = self._out_stream = None
        self._in_factor = self._out_factor = 1
        self._threads = []
        self.sock = None

    # ------------------------------------------------------------ lifecycle
    def start(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if hasattr(socket, "SIO_UDP_CONNRESET"):
            # Windows: an ICMP "port unreachable" would otherwise make the next recv()
            # raise ConnectionResetError even though UDP has no connection to reset.
            try:
                s.ioctl(socket.SIO_UDP_CONNRESET, False)
            except OSError:
                pass
        s.connect(self.addr)          # UDP connect: just fixes the default destination, no handshake
        s.settimeout(0.3)
        self.sock = s
        self.local_addr = s.getsockname()[:2]
        self._open_audio()
        self.started = time.time()
        for target in (self._send_loop, self._recv_loop) + ((self._play_loop,) if self._out_stream else ()):
            t = threading.Thread(target=target, daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> dict:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1.0)
        for st in (self._in_stream, self._out_stream):
            if st is not None:
                try:
                    st.stop()
                    st.close()
                except Exception:
                    pass
        if self.sock:
            self.sock.close()
        return self.stats()

    # ------------------------------------------------------------ audio devices
    def _open_audio(self):
        if self.want_mic:
            for rate in DEVICE_RATES:
                try:
                    factor = rate // rtp.SAMPLE_RATE
                    st = sd.RawInputStream(samplerate=rate, channels=1, dtype="int16",
                                           blocksize=rtp.FRAME_SAMPLES * factor, callback=self._mic_cb)
                    st.start()
                    self._in_stream, self._in_factor, self.source = st, factor, "microphone"
                    break
                except Exception as exc:
                    last = exc
            else:
                self.log(f"microphone unavailable ({last}); sending test tone")
        if self.want_play:
            for rate in DEVICE_RATES:
                try:
                    factor = rate // rtp.SAMPLE_RATE
                    st = sd.RawOutputStream(samplerate=rate, channels=1, dtype="int16",
                                            blocksize=rtp.FRAME_SAMPLES * factor)
                    st.start()
                    self._out_stream, self._out_factor = st, factor
                    break
                except Exception as exc:
                    last = exc
            else:
                self.log(f"speaker unavailable ({last}); counting packets only")

    def _mic_cb(self, indata, frames, time_info, status):
        try:
            self._mic_q.put_nowait(bytes(indata))
        except queue.Full:
            pass

    # ------------------------------------------------------------ sending
    def _next_frame_pcm(self, n: int) -> array.array:
        if self._in_stream is not None:
            raw = self._mic_q.get(timeout=0.5)            # the sound card is the 20 ms clock
            return _downsample(array.array("h", raw), self._in_factor)
        # test tone: 440 Hz sine, phase-continuous
        base = n * rtp.FRAME_SAMPLES
        return array.array("h", (int(6000 * math.sin(2 * math.pi * 440 * (base + i) / rtp.SAMPLE_RATE))
                                 for i in range(rtp.FRAME_SAMPLES)))

    def _send_loop(self):
        seq = int.from_bytes(os.urandom(2), "big")        # RFC 3550: random initial seq and timestamp
        ts = int.from_bytes(os.urandom(4), "big")
        next_t = time.perf_counter()
        n = 0
        while not self._stop.is_set():
            try:
                pcm = self._next_frame_pcm(n)
            except queue.Empty:
                continue
            if self._in_stream is None:                   # tone: pace ourselves at 20 ms
                next_t += rtp.FRAME_MS / 1000
                delay = next_t - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_t = time.perf_counter()
            pkt = rtp.pack(seq, ts, self.ssrc, rtp.ulaw_encode(pcm[:rtp.FRAME_SAMPLES]), marker=(n == 0))
            try:
                self.sock.send(pkt)                       # fire and forget: no ACK will ever come back
                with self._lock:
                    self.sent += 1
            except OSError:
                pass
            seq = (seq + 1) & 0xFFFF
            ts = (ts + rtp.FRAME_SAMPLES) & 0xFFFFFFFF
            n += 1

    # ------------------------------------------------------------ receiving
    def _recv_loop(self):
        while not self._stop.is_set():
            try:
                data = self.sock.recv(2048)               # one recv = exactly one datagram
            except socket.timeout:
                continue
            except OSError:                               # e.g. ICMP-induced reset on Windows, or socket closed
                if self._stop.is_set():
                    break
                continue
            now = time.perf_counter()
            p = rtp.parse(data)
            if p is None or p[2] != self.peer_ssrc:
                continue
            seq, ts, _ssrc, payload = p
            with self._lock:
                ext, kind = self.rx.update(seq, ts, now)
            if self._out_stream is not None and kind != "dup":
                try:
                    self._play_q.put_nowait((ext, payload))
                except queue.Full:
                    pass

    def _play_loop(self):
        last = None
        while not self._stop.is_set():
            try:
                ext, payload = self._play_q.get(timeout=0.3)
            except queue.Empty:
                continue
            if last is not None and ext <= last:          # arrived after we already played past it
                with self._lock:
                    self.late_dropped += 1
                continue
            frames = []
            if last is not None and ext > last + 1:       # gap = lost packets: play silence, never wait
                frames.extend([rtp.SILENCE_ULAW] * min(ext - last - 1, 10))
            frames.append(payload)
            last = ext
            for f in frames:
                pcm = _upsample(rtp.ulaw_decode(f), self._out_factor)
                try:
                    self._out_stream.write(pcm.tobytes())
                except Exception:
                    pass

    # ------------------------------------------------------------ stats
    def stats(self) -> dict:
        with self._lock:
            s = self.rx.summary()
            s.update(sent=self.sent, late_dropped=self.late_dropped, source=self.source,
                     duration_s=round(time.time() - self.started, 1) if self.started else 0.0,
                     gaps=list(self.rx.gaps[-5:]))
        return s


def append_csv(path: str, row: dict):
    fields = ["time", "me", "peer", "server", "duration_s", "source", "sent", "expected", "received",
              "lost", "loss_pct", "out_of_order", "duplicates", "late_dropped", "jitter_ms",
              "relay_from_me_lost", "relay_from_peer_lost", "end_reason"]
    new = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerow(row)
