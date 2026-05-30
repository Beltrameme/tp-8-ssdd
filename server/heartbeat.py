"""
HeartbeatMonitor — follower nodes periodically ping the leader.

If the leader stops responding the monitor triggers a Bully election.
A cooldown prevents flooding the network with elections while one is
already in progress.
"""

import threading
import time

from shared.config import HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, NODE_ID, NODES
from shared.protocol import MsgType, encode, send_recv


class HeartbeatMonitor(threading.Thread):
    _ELECTION_COOLDOWN = 10.0   # seconds between consecutive election triggers

    def __init__(self, state) -> None:
        super().__init__(daemon=True, name="heartbeat-monitor")
        self._state          = state
        self._stop_evt       = threading.Event()
        self._last_election  = 0.0

    def stop(self) -> None:
        self._stop_evt.set()

    def run(self) -> None:
        while not self._stop_evt.wait(timeout=HEARTBEAT_INTERVAL):
            leader_id = self._state.leader_id
            if leader_id == NODE_ID:
                continue    # We are the leader — nothing to ping
            if leader_id not in NODES:
                continue

            node = NODES[leader_id]
            resp = send_recv(
                node["host"], node["inter_port"],
                encode(MsgType.HEARTBEAT, NODE_ID),
                timeout=HEARTBEAT_TIMEOUT,
            )

            if resp is None:
                now = time.time()
                if now - self._last_election >= self._ELECTION_COOLDOWN:
                    self._last_election = now
                    print(f"[Node {NODE_ID}] Leader {leader_id} is not responding. Starting election.")
                    threading.Thread(target=self._state.bully.start, daemon=True).start()
