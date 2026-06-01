"""
Message types, JSON serialization, and socket helpers.

All messages are newline-delimited JSON:
  {"type": "CHAT", "sender": 1, "ts": 1234567890.0, "payload": {...}}
"""

import json
import socket
import time


class MsgType:
    # Client <-> Server
    JOIN        = "JOIN"
    LEAVE       = "LEAVE"
    CHAT        = "CHAT"
    HISTORY     = "HISTORY"
    LEADER_INFO = "LEADER_INFO"

    # Inter-node
    HEARTBEAT     = "HEARTBEAT"
    HEARTBEAT_ACK = "HEARTBEAT_ACK"
    ELECTION      = "ELECTION"
    OK            = "OK"
    COORDINATOR   = "COORDINATOR"
    REPLICATE     = "REPLICATE"
    SYNC_REQUEST  = "SYNC_REQUEST"
    SYNC_RESPONSE = "SYNC_RESPONSE"


def encode(msg_type: str, sender: int, payload: dict | None = None, seq_id: int | None = None) -> bytes:
    obj: dict = {"type": msg_type, "sender": sender, "ts": time.time(), "payload": payload or {}}
    if seq_id is not None:
        obj["seq_id"] = seq_id
    return (json.dumps(obj) + "\n").encode()


def decode(raw: str | bytes) -> dict:
    if isinstance(raw, bytes):
        raw = raw.decode()
    return json.loads(raw.strip())


class LineReader:
    """Buffers socket bytes and returns complete newline-delimited messages."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buf  = b""

    def readline(self, timeout: float | None = None) -> str | None:
        self._sock.settimeout(timeout)
        try:
            while b"\n" not in self._buf:
                chunk = self._sock.recv(4096)
                if not chunk:
                    return None
                self._buf += chunk
            line, self._buf = self._buf.split(b"\n", 1)
            return line.decode()
        except OSError:
            return None


def send_recv(host: str, port: int, msg: bytes, timeout: float = 3.0) -> dict | None:
    """Open a short TCP connection, send msg, read one JSON line response."""
    try:
        with socket.create_connection((host, port), timeout=timeout) as s:
            s.sendall(msg)
            reader = LineReader(s)
            line = reader.readline(timeout=timeout)
            return decode(line) if line else None
    except OSError:
        return None


def send_only(host: str, port: int, msg: bytes, timeout: float = 2.0) -> bool:
    """Open a short TCP connection and send msg with no response expected."""
    try:
        with socket.create_connection((host, port), timeout=timeout) as s:
            s.sendall(msg)
        return True
    except OSError:
        return False
