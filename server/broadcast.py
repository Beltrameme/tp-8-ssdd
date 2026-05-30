"""Manages the set of connected chat clients and broadcasts messages to all."""

import socket
import threading


class BroadcastManager:
    def __init__(self) -> None:
        self._clients: dict[socket.socket, str] = {}  # sock -> username
        self._lock = threading.Lock()

    def add(self, sock: socket.socket, username: str) -> None:
        with self._lock:
            self._clients[sock] = username

    def remove(self, sock: socket.socket) -> str | None:
        with self._lock:
            return self._clients.pop(sock, None)

    def send_all(self, msg: bytes, exclude: socket.socket | None = None) -> None:
        with self._lock:
            dead: list[socket.socket] = []
            for sock in self._clients:
                if sock is exclude:
                    continue
                try:
                    sock.sendall(msg)
                except OSError:
                    dead.append(sock)
            for sock in dead:
                self._clients.pop(sock, None)

    def send_one(self, sock: socket.socket, msg: bytes) -> bool:
        try:
            sock.sendall(msg)
            return True
        except OSError:
            self.remove(sock)
            return False

    def usernames(self) -> list[str]:
        with self._lock:
            return list(self._clients.values())
