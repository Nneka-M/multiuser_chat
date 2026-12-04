"""Shared message-framing helpers for the TCP chat.

Wire format: newline-delimited JSON (NDJSON), UTF-8.
    one message = one JSON object followed by a single b"\n"

TCP is a byte stream: one send() may arrive as several recv() calls, and
several send() calls may arrive in ONE recv(). FrameBuffer hides this by
accumulating bytes and only releasing complete lines.
"""
import json

MAX_FRAME = 4096          # max bytes in one frame (DoS protection)
MAX_TEXT = 500            # max chat text length (characters)


class FrameTooLarge(Exception):
    pass


class FrameBuffer:
    """Accumulates raw bytes from recv() and yields complete frames."""

    def __init__(self, max_frame: int = MAX_FRAME):
        self._buf = bytearray()
        self._max = max_frame

    def feed(self, data: bytes):
        """Add bytes; return a list of complete frames (bytes, no newline)."""
        self._buf.extend(data)
        frames = []
        while True:
            idx = self._buf.find(b"\n")
            if idx == -1:
                break
            frames.append(bytes(self._buf[:idx]))
            del self._buf[: idx + 1]
        # Whatever is left is an incomplete frame. If it is already too big,
        # the peer is misbehaving: refuse to buffer unbounded data.
        if len(self._buf) > self._max:
            raise FrameTooLarge(f"partial frame exceeds {self._max} bytes")
        for f in frames:
            if len(f) > self._max:
                raise FrameTooLarge(f"frame exceeds {self._max} bytes")
        return frames


def encode(obj: dict) -> bytes:
    """Serialise a dict to one framed message."""
    return json.dumps(obj, separators=(",", ":")).encode("utf-8") + b"\n"


def decode(frame: bytes) -> dict:
    """Parse one frame. Raises ValueError on anything that is not a JSON object."""
    try:
        obj = json.loads(frame.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid JSON: {exc}") from None
    if not isinstance(obj, dict):
        raise ValueError("message must be a JSON object")
    return obj
