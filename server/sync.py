"""
SyncManager — called by the new leader immediately after winning the election.

It contacts every other node, collects their full log via SYNC_REQUEST,
and applies whichever log is the most complete (highest seq_id) to this
node's own MessageLog before starting to serve clients.
"""

import threading

from shared.config import NODE_ID, NODES
from shared.protocol import MsgType, encode, send_recv


class SyncManager:
    def __init__(self, state) -> None:
        self._state = state

    def sync_from_followers(self) -> None:
        """Request full logs from all peers and keep the longest one."""
        candidates: list[list[dict]] = [self._state.log.read_all()]
        lock   = threading.Lock()
        events: list[threading.Thread] = []

        def fetch(nid: int, node: dict) -> None:
            resp = send_recv(
                node["host"], node["inter_port"],
                encode(MsgType.SYNC_REQUEST, NODE_ID, {"since_seq": 0}),
                timeout=5.0,
            )
            if resp and resp.get("type") == MsgType.SYNC_RESPONSE:
                entries = resp["payload"].get("entries", [])
                with lock:
                    candidates.append(entries)

        for nid, node in NODES.items():
            if nid == NODE_ID:
                continue
            t = threading.Thread(target=fetch, args=(nid, node), daemon=True)
            events.append(t)
            t.start()

        for t in events:
            t.join(timeout=6.0)

        # The best log is the one with the highest last seq_id
        best = max(candidates, key=lambda es: es[-1]["seq_id"] if es else 0)

        if len(best) > len(self._state.log.read_all()):
            self._state.log.replace_all(best)
            print(f"[Node {NODE_ID}] Synced {len(best)} messages from peers.")
        else:
            print(f"[Node {NODE_ID}] Local log is already up-to-date ({len(best)} messages).")
