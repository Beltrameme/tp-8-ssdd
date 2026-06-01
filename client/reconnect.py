"""
find_leader — tries all known nodes until it finds the current leader.

Returns (socket, LineReader, history_entries) on success, or None.

Strategy
--------
1. Try nodes in descending ID order (highest-ID node is most likely leader).
2. If a node responds with LEADER_INFO, jump directly to the named leader.
3. If a node responds with HISTORY, we are connected to the leader.
"""

import socket

from shared.config import NODES
from shared.protocol import LineReader, MsgType, decode, encode


def find_leader(
    username: str,
    last_seq: int = 0,
    timeout: float = 4.0,
) -> tuple[socket.socket, LineReader, list[dict]] | None:

    tried:  set[int]  = set()
    queue: list[int]  = sorted(NODES.keys(), reverse=True)

    while queue:
        nid = queue.pop(0)
        if nid in tried:
            continue
        tried.add(nid)

        node = NODES[nid]
        try:
            sock = socket.create_connection(
                (node["host"], node["client_port"]), timeout=timeout
            )
        except OSError:
            continue

        try:
            # since_seq tells the server to send only messages the client hasn't seen.
            sock.sendall(encode(MsgType.JOIN, 0, {"username": username, "since_seq": last_seq}))
            reader = LineReader(sock)
            line   = reader.readline(timeout=timeout)
            if not line:
                sock.close()
                continue

            msg = decode(line)

            if msg["type"] == MsgType.HISTORY:
                return sock, reader, msg["payload"].get("entries", [])

            if msg["type"] == MsgType.LEADER_INFO:
                leader_id = msg["payload"].get("leader_id")
                sock.close()
                if leader_id is not None and leader_id not in tried:
                    queue.insert(0, leader_id)
                continue

        except OSError:
            sock.close()
            continue

    return None
