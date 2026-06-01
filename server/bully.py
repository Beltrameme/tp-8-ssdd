"""
Bully Leader Election Algorithm
================================
Rules:
  1. A node that detects the leader is dead sends ELECTION to all nodes with
     a higher ID.
  2. If a higher node replies with OK the sender steps back and waits for
     a COORDINATOR message.
  3. If no higher node replies within ELECTION_TIMEOUT the node declares
     itself leader and broadcasts COORDINATOR to every other node.
  4. A node that receives ELECTION from a lower node replies with OK
     and starts its own election (if not already in one).
"""

import threading

from shared.config import ELECTION_TIMEOUT, NODE_ID, NODES
from shared.protocol import MsgType, encode, send_only, send_recv


class BullyElection:
    def __init__(self, state) -> None:
        self._state       = state   # ServerState
        self._in_election = False
        self._lock        = threading.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Initiate an election from this node."""
        with self._lock:
            if self._in_election:
                return
            self._in_election = True

        print(f"[Node {NODE_ID}] Election started.")
        higher = [nid for nid in NODES if nid > NODE_ID]

        ok_received: list[int] = []
        threads: list[threading.Thread] = []
        results_lock = threading.Lock()

        def try_node(nid: int) -> None:
            node = NODES[nid]
            resp = send_recv(
                node["host"], node["inter_port"],
                encode(MsgType.ELECTION, NODE_ID),
                timeout=ELECTION_TIMEOUT,
            )
            if resp and resp.get("type") == MsgType.OK:
                with results_lock:
                    ok_received.append(nid)

        for nid in higher:
            t = threading.Thread(target=try_node, args=(nid,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=ELECTION_TIMEOUT + 0.5)

        with self._lock:
            self._in_election = False

        if ok_received:
            # A higher node is alive and will take over; wait for COORDINATOR
            print(f"[Node {NODE_ID}] Got OK from {ok_received}. Waiting for new leader.")
        else:
            # No higher node alive → this node wins
            self._become_leader()

    def handle_election(self, from_id: int) -> bytes:
        """
        Called when we receive ELECTION from a lower-ID node.
        We reply OK and start our own election in the background.
        """
        threading.Thread(target=self.start, daemon=True).start()
        return encode(MsgType.OK, NODE_ID)

    def handle_coordinator(self, leader_id: int) -> None:
        """Called when we receive COORDINATOR from the winner."""
        print(f"[Node {NODE_ID}] New leader: node {leader_id}.")
        self._state.set_leader(leader_id)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _become_leader(self) -> None:
        print(f"[Node {NODE_ID}] Won the election! Becoming leader.")

        # Sync the log from the most up-to-date follower before serving clients
        self._state.sync_manager.sync_from_followers()
        self._state.set_leader(NODE_ID)

        # Notify every other node
        for nid, node in NODES.items():
            if nid == NODE_ID:
                continue
            send_only(
                node["host"], node["inter_port"],
                encode(MsgType.COORDINATOR, NODE_ID, {"leader_id": NODE_ID}),
            )

        print(f"[Node {NODE_ID}] Now serving clients.")
