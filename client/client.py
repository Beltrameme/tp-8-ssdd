"""
client.py — Chat client entry point.

Usage:
    python -m client.client <username>

Behaviour
---------
- Connects to the current leader (tries all nodes, follows LEADER_INFO redirects).
- On first connection shows full history; on reconnect shows only new messages.
- If the connection drops, auto-reconnects every 10 seconds without requiring
  any user interaction.
- A single stdin-reader daemon thread feeds all user input through a queue so
  the reconnect loop is never blocked waiting for a keystroke.

Commands:
    /quit  or  /exit  — disconnect and exit
"""

import queue
import sys
import threading
import time

from client.reconnect import find_leader
from client.ui import ChatUI
from shared.protocol import MsgType, decode, encode

# ---------------------------------------------------------------------------
# Persistent stdin reader
# ---------------------------------------------------------------------------

def _start_input_thread() -> queue.Queue:
    """
    Spawn a single daemon thread that reads stdin forever and puts lines
    into a Queue. Returns the queue.  Call once at program startup.
    """
    q: queue.Queue = queue.Queue()

    def _read() -> None:
        while True:
            try:
                line = sys.stdin.readline()
                q.put(None if not line else line.rstrip("\n"))
                if not line:
                    return
            except (KeyboardInterrupt, EOFError):
                q.put(None)
                return

    threading.Thread(target=_read, daemon=True).start()
    return q


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _is_quit(text: str) -> bool:
    return text.strip().lower() in ("/quit", "/exit")


def _drain_with_quit(input_q: queue.Queue, seconds: float, quit_flag: threading.Event) -> None:
    """
    Wait up to `seconds` while still consuming the input queue so the
    stdin thread never blocks.  Sets quit_flag if /quit is typed.
    """
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and not quit_flag.is_set():
        try:
            item = input_q.get(timeout=min(1.0, deadline - time.monotonic()))
        except queue.Empty:
            continue
        if item is None or _is_quit(item):
            quit_flag.set()


# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------

def _session(
    username:  str,
    ui:        ChatUI,
    input_q:   queue.Queue,
    last_seq:  int,
    quit_flag: threading.Event,
) -> tuple[bool, int]:
    """
    Run one connected chat session.

    Returns (quit_requested, last_seq_seen).
    quit_requested=False means the session ended due to a network error
    and the caller should schedule a reconnect.
    """
    result = find_leader(username, last_seq=last_seq)
    if result is None:
        return False, last_seq

    sock, reader, history = result

    # Show only messages not yet seen (server already filters via since_seq,
    # but guard against edge cases like seq gaps after a leader change).
    new_msgs = [e for e in history if e["seq_id"] > last_seq]
    if new_msgs:
        ui.print_history(new_msgs)

    current_seq = last_seq
    if history:
        current_seq = max(current_seq, max(e["seq_id"] for e in history))

    ui.print_system("Conectado. Escribe un mensaje o /quit para salir.")

    disconnected = threading.Event()
    seq_lock     = threading.Lock()

    # ── receive loop ─────────────────────────────────────────────────────
    def _recv() -> None:
        nonlocal current_seq
        while not disconnected.is_set():
            line = reader.readline(timeout=None)
            if line is None:
                if not quit_flag.is_set():
                    ui.print_system("Conexión perdida. Reconectando en 10 segundos...")
                disconnected.set()
                return
            try:
                msg = decode(line)
            except Exception:
                continue
            if msg["type"] == MsgType.CHAT:
                p = msg["payload"]
                with seq_lock:
                    if "seq_id" in p:
                        current_seq = max(current_seq, p["seq_id"])
                ui.print_message(p.get("username", "?"), p.get("text", ""))

    threading.Thread(target=_recv, daemon=True).start()

    # ── send loop (drains input_q) ────────────────────────────────────────
    while not disconnected.is_set() and not quit_flag.is_set():
        try:
            item = input_q.get(timeout=1.0)
        except queue.Empty:
            continue

        if item is None:
            quit_flag.set()
            break

        if _is_quit(item):
            quit_flag.set()
            break

        if disconnected.is_set():
            break

        try:
            sock.sendall(encode(MsgType.CHAT, 0, {"text": item}))
        except OSError:
            disconnected.set()

    # ── cleanup ───────────────────────────────────────────────────────────
    try:
        sock.sendall(encode(MsgType.LEAVE, 0))
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass

    return quit_flag.is_set(), current_seq


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    if len(sys.argv) < 2:
        print("Uso: python -m client.client <nombre_de_usuario>")
        sys.exit(1)

    username = sys.argv[1].strip()
    if not username:
        print("El nombre de usuario no puede estar vacío.")
        sys.exit(1)

    ui        = ChatUI()
    input_q   = _start_input_thread()
    quit_flag = threading.Event()
    last_seq  = 0

    while not quit_flag.is_set():
        ui.print_system(f"Buscando servidor activo como '{username}'...")

        try:
            quit_req, last_seq = _session(username, ui, input_q, last_seq, quit_flag)
        except KeyboardInterrupt:
            break
        except Exception as exc:
            ui.print_system(f"Error inesperado: {exc}")
            quit_req = False

        if quit_req or quit_flag.is_set():
            ui.print_system("Hasta luego!")
            break

        # Auto-reconnect in 10 s; still consume input so stdin never blocks
        _drain_with_quit(input_q, seconds=10.0, quit_flag=quit_flag)

    sys.exit(0)


if __name__ == "__main__":
    main()
