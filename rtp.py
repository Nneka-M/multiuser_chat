"""Minimal RTP (RFC 3550) helpers for the UDP voice call. Standard library only.

Why real RTP instead of a home-made header: Wireshark already understands it.
Once UDP port 5002 is decoded as RTP, Telephony > RTP > RTP Streams shows, per
direction, how many packets were expected, how many were LOST, sequence errors
and jitter - and the RTP Player can play the call back with the gaps audible.

RTP fixed header (12 bytes, network byte order):
    byte 0     V=2 (2 bits) P X CC         -> 0x80
    byte 1     M (marker, 1 bit) + payload type (7 bits); 0 = PCMU (G.711 mu-law, 8 kHz)
    bytes 2-3  sequence number   (+1 per packet; this is what reveals loss/reordering)
    bytes 4-7  timestamp         (+160 per 20 ms packet at 8000 samples/s)
    bytes 8-11 SSRC              (identifies the stream; here a random id the server
                                  hands out per call participant)
"""
import struct
import time

RTP_VERSION = 2
PT_PCMU = 0
SAMPLE_RATE = 8000          # G.711 clock rate
FRAME_MS = 20
FRAME_SAMPLES = SAMPLE_RATE * FRAME_MS // 1000      # 160 samples = 160 bytes of mu-law
HEADER = struct.Struct("!BBHII")                    # 12 bytes
MAX_PACKET = 1500


def pack(seq: int, ts: int, ssrc: int, payload: bytes, marker: bool = False, pt: int = PT_PCMU) -> bytes:
    return HEADER.pack(0x80, (0x80 if marker else 0) | pt, seq & 0xFFFF, ts & 0xFFFFFFFF, ssrc) + payload


def parse(data: bytes):
    """Return (seq, ts, ssrc, payload) or None if this is not a plausible RTP packet."""
    if len(data) < HEADER.size or len(data) > MAX_PACKET:
        return None
    b0, b1, seq, ts, ssrc = HEADER.unpack_from(data)
    if b0 >> 6 != RTP_VERSION:
        return None
    return seq, ts, ssrc, data[HEADER.size:]


def peek_ssrc(data: bytes):
    """Cheap check used by the relay: SSRC of a valid-looking RTP packet, else None."""
    if len(data) < HEADER.size or len(data) > MAX_PACKET or data[0] >> 6 != RTP_VERSION:
        return None
    return int.from_bytes(data[8:12], "big")


class SeqStats:
    """Receiver statistics computed from RTP sequence numbers (RFC 3550 section 6.4 / A.1, A.8).

    UDP itself never tells the receiver that something went missing; only the
    application's own sequence numbers can. expected = highest - first + 1,
    lost = expected - received. A packet that arrives with a lower sequence number
    than one already seen is counted as out of order.
    """

    def __init__(self):
        self.first = None          # extended seq of the first packet
        self.highest = None        # highest extended seq seen
        self.received = 0          # unique packets
        self.duplicates = 0
        self.out_of_order = 0
        self.jitter = 0.0          # in timestamp units (1/8000 s)
        self._seen = set()
        self._transit = None
        self.gaps = []             # list of (first_missing, last_missing) as they were detected

    def _extend(self, seq16: int) -> int:
        """Turn a 16-bit sequence number into a monotonically comparable integer (handles wrap at 65535)."""
        if self.highest is None:
            return seq16
        base = self.highest & ~0xFFFF
        cand = base | seq16
        # choose the candidate closest to the highest value seen so far
        if cand - self.highest > 0x8000:
            cand -= 0x10000
        elif self.highest - cand > 0x8000:
            cand += 0x10000
        return cand

    def update(self, seq16: int, ts: int, arrival: float | None = None) -> tuple[int, str]:
        """Record one packet. Returns (extended_seq, kind) where kind is 'ok', 'gap', 'late' or 'dup'."""
        ext = self._extend(seq16)
        if ext in self._seen:
            self.duplicates += 1
            return ext, "dup"
        self._seen.add(ext)
        self.received += 1
        kind = "ok"
        if self.first is None:
            self.first = self.highest = ext
        elif ext > self.highest:
            if ext > self.highest + 1:
                self.gaps.append((self.highest + 1, ext - 1))
                kind = "gap"
            self.highest = ext
        else:
            self.out_of_order += 1
            kind = "late"
        if ext < self.first:
            self.first = ext
        # interarrival jitter (RFC 3550 A.8), in timestamp units
        arrival = time.perf_counter() if arrival is None else arrival
        transit = arrival * SAMPLE_RATE - ts
        if self._transit is not None:
            d = abs(transit - self._transit)
            self.jitter += (d - self.jitter) / 16.0
        self._transit = transit
        return ext, kind

    @property
    def expected(self) -> int:
        return 0 if self.first is None else self.highest - self.first + 1

    @property
    def lost(self) -> int:
        return max(0, self.expected - self.received)

    def summary(self) -> dict:
        exp = self.expected
        return {
            "expected": exp,
            "received": self.received,
            "lost": self.lost,
            "loss_pct": round(100.0 * self.lost / exp, 1) if exp else 0.0,
            "out_of_order": self.out_of_order,
            "duplicates": self.duplicates,
            "jitter_ms": round(self.jitter * 1000.0 / SAMPLE_RATE, 1),
        }


# ---------------------------------------------------------------- G.711 mu-law codec
_BIAS, _CLIP = 0x84, 32635


def _lin2ulaw(s: int) -> int:
    sign = 0
    if s < 0:
        s, sign = -s, 0x80
    s = min(s, _CLIP) + _BIAS
    exponent = min(7, max(0, s.bit_length() - 8))
    mantissa = (s >> (exponent + 3)) & 0x0F
    return ~(sign | (exponent << 4) | mantissa) & 0xFF


def _ulaw2lin(u: int) -> int:
    u = ~u & 0xFF
    exponent, mantissa = (u >> 4) & 0x07, u & 0x0F
    s = (((mantissa << 3) + _BIAS) << exponent) - _BIAS
    return -s if u & 0x80 else s


_ENC = bytes(_lin2ulaw(i - 65536 if i >= 32768 else i) for i in range(65536))   # index: sample & 0xFFFF
_DEC = [_ulaw2lin(u) for u in range(256)]
SILENCE_ULAW = bytes([_lin2ulaw(0)]) * FRAME_SAMPLES


def ulaw_encode(samples) -> bytes:
    """Iterable of int16 samples -> mu-law bytes (1 byte per sample)."""
    return bytes(_ENC[s & 0xFFFF] for s in samples)


def ulaw_decode(data: bytes) -> list[int]:
    return [_DEC[b] for b in data]
