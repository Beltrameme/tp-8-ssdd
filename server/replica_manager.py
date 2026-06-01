"""
ReplicaManager — sends REPLICATE messages to every follower node.

Replication is fire-and-forget (async threads); the leader does not
block waiting for acks. A follower that was down will resync when it
participates in the next election's SYNC phase.
"""

import threading

from shared.config import NODE_ID, NODES
from shared.protocol import MsgType, encode, send_only


class ReplicaManager:
    def __init__(self, state) -> None:
        self._state = state

    def replicate(self, entry: dict) -> None:
        """Fan-out a log entry to all nodes except ourselves."""
        for nid, node in NODES.items():
            if nid == NODE_ID:
                continue
            t = threading.Thread(
                target=send_only,
                args=(node["host"], node["inter_port"], encode(MsgType.REPLICATE, NODE_ID, entry)),
                daemon=True,
            )
            t.start()
