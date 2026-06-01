"""
ChatUI — minimal terminal interface for the chat client.

Uses ANSI escape codes to overwrite the input prompt line when a new
message arrives, keeping the UX clean. Works on Linux, macOS and Windows
(Windows 10+ with ANSI enabled via os.system('') trick).
"""

import os
import sys
import threading

# Enable ANSI escape codes on Windows
os.system("")


class ChatUI:
    def __init__(self) -> None:
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Output helpers
    # ------------------------------------------------------------------

    def print_message(self, username: str, text: str) -> None:
        with self._lock:
            # \r moves to start of line, \033[K clears to end of line
            sys.stdout.write(f"\r\033[K\033[1m{username}\033[0m: {text}\n> ")
            sys.stdout.flush()

    def print_system(self, text: str) -> None:
        with self._lock:
            sys.stdout.write(f"\r\033[K*** {text}\n> ")
            sys.stdout.flush()

    def print_history(self, entries: list[dict]) -> None:
        if not entries:
            return
        self.print_system(f"─── {len(entries)} mensaje(s) anteriores ───")
        for e in entries:
            self.print_message(e["username"], e["text"])
        self.print_system("─── fin del historial ───")

    # ------------------------------------------------------------------
    # Input loop (blocking — call from main thread)
    # ------------------------------------------------------------------

    def input_loop(self, on_input, stop_event: threading.Event | None = None) -> None:
        """
        Read lines from stdin and call on_input(text) for each one.
        Returns when stdin closes, KeyboardInterrupt, or stop_event is set.
        """
        while True:
            if stop_event and stop_event.is_set():
                break
            try:
                sys.stdout.write("> ")
                sys.stdout.flush()
                line = sys.stdin.readline()
                if not line:
                    break
                line = line.rstrip("\n")
                if line:
                    on_input(line)
            except (KeyboardInterrupt, EOFError):
                break
