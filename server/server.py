"""
server.py — Main entry point for a chat server node.

Run as:  python -m server.server
Requires NODE_ID env var (1, 2, or 3).

Architecture
------------
Each node runs TWO TCP servers:
  • client_port  — accepts chat client connections
  • inter_port   — accepts inter-node messages (heartbeat, election, replicate, sync)

Only the current leader handles client connections; non-leaders redirect
clients to the leader via a LEADER_INFO message.

On startup every node runs the Bully election to determine the initial
leader. The node with the highest reachable ID wins.
"""

import socket
import sys
import threading
import time

from shared.config import NODE_ID, NODES
from shared.protocol import LineReader, MsgType, decode, encode
from server.broadcast import BroadcastManager
from server.bully import BullyElection
from server.client_handler import ClientHandler
from server.election_manager import ElectionManager
from server.heartbeat import HeartbeatMonitor
from server.message_log import MessageLog
from server.replica_manager import ReplicaManager
from server.sync import SyncManager


# ---------------------------------------------------------------------------
# Shared state
# ---------------------------------------------------------------------------

class ServerState:
    def __init__(self) -> None:
        self.log              = MessageLog()
        self.broadcast        = BroadcastManager()
        self.replica_manager: ReplicaManager | None = None
        self.sync_manager:    SyncManager    | None = None
        self.bully:           BullyElection  | None = None

        # Assume highest-ID node is the initial leader; the startup election corrects this.
        self._leader_id = max(NODES.keys())
        self._is_leader = NODE_ID == self._leader_id
        self._lock      = threading.Lock()

    @property
    def leader_id(self) -> int:
        with self._lock:
            return self._leader_id

    @property
    def is_leader(self) -> bool:
        with self._lock:
            return self._is_leader

    def set_leader(self, new_id: int) -> None:
        with self._lock:
            self._leader_id = new_id
            self._is_leader = (NODE_ID == new_id)


# ---------------------------------------------------------------------------
# Inter-node TCP server
# ---------------------------------------------------------------------------

def _run_inter_server(state: ServerState) -> None:
    node = NODES[NODE_ID]
    manager = ElectionManager(state)

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((node["host"], node["inter_port"]))
    srv.listen(32)
    print(f"[Node {NODE_ID}] Inter-node server: {node['host']}:{node['inter_port']}")

    while True:
        conn, _ = srv.accept()
        threading.Thread(target=manager.handle, args=(conn,), daemon=True).start()


# ---------------------------------------------------------------------------
# Client-facing TCP server
# ---------------------------------------------------------------------------

def _run_client_server(state: ServerState) -> None:
    node = NODES[NODE_ID]

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((node["host"], node["client_port"]))
    srv.listen(32)
    print(f"[Node {NODE_ID}] Client server:     {node['host']}:{node['client_port']}")

    while True:
        conn, addr = srv.accept()

        if not state.is_leader:
            # Redirect this client to the actual leader
            leader_node = NODES.get(state.leader_id)
            if leader_node:
                try:
                    conn.sendall(encode(MsgType.LEADER_INFO, NODE_ID, {
                        "leader_id":   state.leader_id,
                        "host":        leader_node["host"],
                        "client_port": leader_node["client_port"],
                    }))
                except OSError:
                    pass
            conn.close()
        else:
            ClientHandler(conn, addr, state).start()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    print(f"[Node {NODE_ID}] Starting...")
    state = ServerState()
    state.replica_manager = ReplicaManager(state)
    state.sync_manager    = SyncManager(state)
    state.bully           = BullyElection(state)

    # Start inter-node server first so we can participate in elections
    threading.Thread(target=_run_inter_server, args=(state,), daemon=True).start()

    # Give other nodes a moment to come up, then run the startup election
    def _startup_election() -> None:
        time.sleep(1.5)
        state.bully.start()

    threading.Thread(target=_startup_election, daemon=True).start()

    # Start heartbeat monitor (watches the current leader)
    HeartbeatMonitor(state).start()

    # Run client server in the main thread (blocking)
    _run_client_server(state)


if __name__ == "__main__":
    main()
