import os

NODE_ID: int = int(os.getenv("NODE_ID", "1"))

# Each node has a client_port (for chat clients) and an inter_port (for inter-node comms).
NODES: dict[int, dict] = {
    1: {"host": os.getenv("NODE_1_HOST", "localhost"), "client_port": 9001, "inter_port": 9101},
    2: {"host": os.getenv("NODE_2_HOST", "localhost"), "client_port": 9002, "inter_port": 9102},
    3: {"host": os.getenv("NODE_3_HOST", "localhost"), "client_port": 9003, "inter_port": 9103},
}

HEARTBEAT_INTERVAL: float = float(os.getenv("HEARTBEAT_INTERVAL", "2.0"))  # seconds between pings
HEARTBEAT_TIMEOUT: float  = float(os.getenv("HEARTBEAT_TIMEOUT",  "5.0"))  # max wait for ack
ELECTION_TIMEOUT: float   = float(os.getenv("ELECTION_TIMEOUT",   "3.0"))  # max wait for OK reply

# Each node gets its own log file by default to avoid conflicts in local dev.
# In Docker each container has an isolated volume, so LOG_PATH can be the same.
LOG_PATH: str = os.getenv("LOG_PATH", f"data/messages_node{NODE_ID}.log")
