"""
ElectionManager — handles every message that arrives on the inter-node port.

Each incoming TCP connection carries exactly one message; the manager
processes it, optionally responds, and closes the connection.
"""

import socket

from shared.config import NODE_ID
from shared.protocol import LineReader, MsgType, decode, encode


class ElectionManager:
    def __init__(self, state) -> None:
        self._state = state     # ServerState

    def handle(self, conn: socket.socket) -> None:
        """Process one inter-node connection (called in its own thread)."""
        reader = LineReader(conn)
        try:
            line = reader.readline(timeout=5.0)
            if not line:
                return
            msg      = decode(line)
            msg_type = msg.get("type")
            sender   = msg.get("sender")

            if msg_type == MsgType.HEARTBEAT:
                conn.sendall(encode(MsgType.HEARTBEAT_ACK, NODE_ID))

            elif msg_type == MsgType.ELECTION:
                response = self._state.bully.handle_election(sender)
                conn.sendall(response)

            elif msg_type == MsgType.COORDINATOR:
                leader_id = msg["payload"].get("leader_id")
                self._state.bully.handle_coordinator(leader_id)

            elif msg_type == MsgType.REPLICATE:
                entry = msg["payload"]
                self._state.log.append_replicated(entry)

            elif msg_type == MsgType.SYNC_REQUEST:
                since   = msg["payload"].get("since_seq", 0)
                entries = self._state.log.read_since(since)
                conn.sendall(encode(MsgType.SYNC_RESPONSE, NODE_ID, {"entries": entries}))

        except Exception as exc:
            print(f"[Node {NODE_ID}] ElectionManager error: {exc}")
        finally:
            conn.close()
