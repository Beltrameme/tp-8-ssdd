"""One thread per connected chat client."""

import threading
import time

from shared.config import NODE_ID
from shared.protocol import LineReader, MsgType, decode, encode


class ClientHandler(threading.Thread):
    def __init__(self, sock, addr, state) -> None:
        super().__init__(daemon=True)
        self._sock     = sock
        self._addr     = addr
        self._state    = state   # ServerState
        self._reader   = LineReader(sock)
        self._username: str | None = None

    # ------------------------------------------------------------------

    def run(self) -> None:
        try:
            if self._handshake():
                self._loop()
        except Exception:
            pass
        finally:
            self._cleanup()

    # ------------------------------------------------------------------

    def _handshake(self) -> bool:
        line = self._reader.readline(timeout=10.0)
        if not line:
            return False
        try:
            msg = decode(line)
        except Exception:
            return False

        if msg["type"] != MsgType.JOIN:
            return False

        self._username = msg["payload"].get("username") or f"user_{self._addr[1]}"

        # Reconnecting clients send since_seq to avoid receiving already-seen messages.
        since_seq = int(msg["payload"].get("since_seq", 0))
        history   = self._state.log.read_since(since_seq) if since_seq > 0 else self._state.log.read_all()
        self._sock.sendall(encode(MsgType.HISTORY, NODE_ID, {"entries": history}))

        # Register and announce
        self._state.broadcast.add(self._sock, self._username)
        self._state.broadcast.send_all(
            encode(MsgType.CHAT, NODE_ID, {"username": "SERVER", "text": f"{self._username} joined."}),
            exclude=self._sock,
        )
        return True

    def _loop(self) -> None:
        while True:
            line = self._reader.readline(timeout=None)   # block until message or close
            if line is None:
                break
            try:
                msg = decode(line)
            except Exception:
                continue

            if msg["type"] == MsgType.CHAT:
                self._handle_chat(msg["payload"].get("text", ""))
            elif msg["type"] == MsgType.LEAVE:
                break

    def _handle_chat(self, text: str) -> None:
        if not text.strip():
            return
        ts    = time.time()
        entry = self._state.log.append(self._username, text, ts)
        out   = encode(MsgType.CHAT, NODE_ID, {
            "username": self._username,
            "text":     text,
            "seq_id":   entry["seq_id"],
            "ts":       ts,
        })
        self._state.broadcast.send_all(out)
        self._state.replica_manager.replicate(entry)

    def _cleanup(self) -> None:
        username = self._state.broadcast.remove(self._sock)
        if username:
            self._state.broadcast.send_all(
                encode(MsgType.CHAT, NODE_ID, {"username": "SERVER", "text": f"{username} left."})
            )
        try:
            self._sock.close()
        except OSError:
            pass
