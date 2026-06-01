# TP-8 SSDD — Chatroom Distribuido

Chatroom TCP con tolerancia a fallos, replicación de mensajes y elección de líder mediante el **Algoritmo Bully**.

---

## Arquitectura

```
┌─────────────────────────────────────────────────────────────────┐
│                         RED LOCAL / DOCKER                       │
│                                                                   │
│   ┌──────────┐   heartbeat   ┌──────────┐   heartbeat  ┌──────────┐
│   │  Node 1  │◄─────────────►│  Node 2  │◄────────────►│  Node 3  │
│   │ :9001    │   election    │ :9002    │   election   │ :9003    │
│   │ :9101    │   replicate   │ :9102    │   replicate  │ :9103    │
│   └────┬─────┘               └────┬─────┘              └────┬─────┘
│        │  (follower)              │ (follower)              │ ← líder
│        └──────────────────────────┴────────────────────────►│
│                                                               │
│   ┌──────────────────────────────────────────────────────────┘
│   │         Clientes TCP
│   │
│   ▼  python -m client.client alice
│   ▼  python -m client.client bob
└─────────────────────────────────────────────────────────────────┘
```

### Puertos por nodo

| Nodo | client_port | inter_port |
|------|-------------|------------|
| 1    | 9001        | 9101       |
| 2    | 9002        | 9102       |
| 3    | 9003        | 9103       |

### Flujo de mensajes

1. El cliente se conecta al líder actual (o es redirigido via `LEADER_INFO`).
2. El líder recibe `CHAT`, lo escribe en su log, lo difunde a todos los clientes y lo replica en los followers.
3. Cada follower escribe la réplica en su propio log.
4. Si el líder cae, los followers detectan el fallo por heartbeat y lanzan una elección Bully.
5. El nuevo líder sincroniza el log del follower más actualizado (`SYNC_REQUEST/RESPONSE`) y comienza a atender clientes.
6. Los clientes desconectados reconectan automáticamente al nuevo líder.

---

## Estructura del proyecto

```
tp-8-ssdd/
├── shared/
│   ├── config.py           # Puertos, timeouts, NODE_ID (todos)
│   └── protocol.py         # Tipos de msg, encode/decode, LineReader (todos)
├── server/
│   ├── server.py           # Entry point, TCP servers (P1)
│   ├── client_handler.py   # Thread por cliente (P1)
│   ├── broadcast.py        # Difusión a todos los clientes (P1)
│   ├── message_log.py      # Log en disco (P3)
│   ├── bully.py            # Algoritmo Bully (P2)
│   ├── heartbeat.py        # Monitor de heartbeat (P2)
│   ├── election_manager.py # Maneja msgs inter-nodo entrantes (P2)
│   ├── replica_manager.py  # Envía REPLICATE a followers (P3)
│   └── sync.py             # Sincroniza log al asumir liderazgo (P3)
├── client/
│   ├── client.py           # Entry point del cliente (P4)
│   ├── ui.py               # UI de terminal no bloqueante (P4)
│   └── reconnect.py        # Busca al líder actual (P4)
├── tests/
│   ├── test_protocol.py    # Serialización de mensajes (P5)
│   ├── test_bully.py       # Lógica de elección (P5)
│   ├── test_replica.py     # Consistencia del log (P5)
│   └── test_client.py      # Reconexión y UI (P5)
├── infra/
│   ├── Dockerfile.server   # Imagen Docker del servidor (P5)
│   ├── docker-compose.yml  # 3 nodos + red local (P5)
│   └── demo.sh             # Levanta, mata líder, verifica (P5)
├── data/
│   └── messages.log        # Generado en runtime
├── requirements.txt
└── .env.example
```

---

## Cómo correr

### Opción A — Local (3 terminales de servidor + N clientes)

```bash
# Terminal 1 — Node 1 (follower)
NODE_ID=1 python -m server.server

# Terminal 2 — Node 2 (follower)
NODE_ID=2 python -m server.server

# Terminal 3 — Node 3 (líder inicial, ID más alto)
NODE_ID=3 python -m server.server

# Terminal cliente(s)
python -m client.client alice
python -m client.client bob
```

> Todos los comandos se ejecutan desde la raíz del proyecto.

### Opción B — Docker Compose

```bash
# Construir y levantar los 3 nodos
docker compose -f infra/docker-compose.yml up --build

# Conectar un cliente
python -m client.client alice   # usa localhost:9001/9002/9003
```

### Demo automatizada (Bully en acción)

```bash
chmod +x infra/demo.sh
./infra/demo.sh
```

El script levanta los 3 nodos, mata al líder (node3) y verifica que node2 asuma el liderazgo.

---

## Correr los tests

```bash
pip install pytest
python -m pytest tests/ -v
```

---

## Algoritmo Bully — resumen

1. Un follower detecta que el líder no responde al heartbeat.
2. Envía `ELECTION` a todos los nodos con ID mayor.
3. Si alguno responde `OK`, el follower espera un mensaje `COORDINATOR`.
4. Si nadie responde, el follower se proclama líder y envía `COORDINATOR` a todos.
5. El nodo con el ID más alto entre los vivos siempre gana.

---

## Variables de entorno

| Variable           | Default      | Descripción                         |
|--------------------|--------------|-------------------------------------|
| `NODE_ID`          | `1`          | ID de este nodo (1, 2 ó 3)         |
| `NODE_1_HOST`      | `localhost`  | Hostname del nodo 1                 |
| `NODE_2_HOST`      | `localhost`  | Hostname del nodo 2                 |
| `NODE_3_HOST`      | `localhost`  | Hostname del nodo 3                 |
| `LOG_PATH`         | `data/messages.log` | Ruta del log de mensajes    |
| `HEARTBEAT_INTERVAL` | `2.0`      | Segundos entre pings                |
| `HEARTBEAT_TIMEOUT`  | `5.0`      | Timeout para considerar líder caído |
| `ELECTION_TIMEOUT`   | `3.0`      | Timeout esperando respuesta OK      |
