"""Thread-safe append-only message log backed by a file.

Format: one JSON object per line — {"seq_id": N, "username": "...", "text": "...", "ts": 0.0}
"""

import json
import os
import threading

from shared.config import LOG_PATH


class MessageLog:
    def __init__(self, path: str = LOG_PATH) -> None:
        self._path       = path
        self._lock       = threading.Lock()
        self._seq        = 1
        self._known_seqs: set[int] = set()   # guards against duplicate replication
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        if not os.path.exists(path):
            open(path, "w").close()
        else:
            existing = self._read_raw()
            if existing:
                self._seq        = existing[-1]["seq_id"] + 1
                self._known_seqs = {e["seq_id"] for e in existing}

    # ------------------------------------------------------------------
    # Write
    # ------------------------------------------------------------------

    def append(self, username: str, text: str, ts: float) -> dict:
        """Append a new message and return the saved entry (with seq_id)."""
        with self._lock:
            entry = {"seq_id": self._seq, "username": username, "text": text, "ts": ts}
            self._known_seqs.add(self._seq)
            self._seq += 1
            self._write_entry(entry)
        return entry

    def append_replicated(self, entry: dict) -> None:
        """Store an entry received via replication. Idempotent — ignores duplicates."""
        with self._lock:
            if entry["seq_id"] in self._known_seqs:
                return
            self._known_seqs.add(entry["seq_id"])
            if entry["seq_id"] >= self._seq:
                self._seq = entry["seq_id"] + 1
            self._write_entry(entry)

    def replace_all(self, entries: list[dict]) -> None:
        """Overwrite the entire log (used when a new leader syncs from a follower)."""
        with self._lock:
            with open(self._path, "w") as fh:
                for e in entries:
                    fh.write(json.dumps(e) + "\n")
            self._seq        = (entries[-1]["seq_id"] + 1) if entries else 1
            self._known_seqs = {e["seq_id"] for e in entries}

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    def read_all(self) -> list[dict]:
        with self._lock:
            return self._read_raw()

    def read_since(self, seq_id: int) -> list[dict]:
        return [e for e in self.read_all() if e["seq_id"] > seq_id]

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _read_raw(self) -> list[dict]:
        entries = []
        try:
            with open(self._path) as fh:
                for line in fh:
                    line = line.strip()
                    if line:
                        entries.append(json.loads(line))
        except FileNotFoundError:
            pass
        return entries

    def _write_entry(self, entry: dict) -> None:
        with open(self._path, "a") as fh:
            fh.write(json.dumps(entry) + "\n")
