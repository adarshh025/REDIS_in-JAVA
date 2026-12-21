# Redis in Java

A Redis-compatible, multi-threaded in-memory key-value server built from scratch in **Java 17** with zero runtime dependencies.

**Author:** Adarsh Aher  
**GitHub:** [@adarshh025](https://github.com/adarshh025)  
**License:** [MIT](LICENSE)

---

## Features

- **TCP Server & Concurrency:** Handles multiple simultaneous clients over RESP2 (plus inline commands for quick `telnet`/`nc` testing).
- **RESP2 Codec:** Streaming parser and serializer supporting simple strings, errors, integers, bulk strings, null values, arrays, and binary RDB payloads with exact byte-offset tracking.
- **In-Memory Storage & TTL Expiration:** Thread-safe `ConcurrentHashMap` store supporting both lazy expiration on access and active background eviction (`EX`, `PX`, `EXPIRE`, `PEXPIRE`, `PTTL`).
- **Core Commands:** `PING`, `ECHO`, `SET`, `GET`, `INCR`, `DEL`, `EXISTS`, `KEYS`, `TYPE`, `INFO`.
- **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `BLPOP` (blocking pop with timeout).
- **Transactions & Optimistic Locking:** `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` using per-key version tracking.
- **Pub/Sub Messaging:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`.
- **Master–Replica Replication:**
  - `--replicaof <host> <port>` startup mode
  - Full handshake (`PING` → `REPLCONF` → `PSYNC ? -1` → empty RDB full resync)
  - Write command propagation with byte-offset tracking
  - `REPLCONF GETACK *` / `REPLCONF ACK <offset>` and `WAIT <numreplicas> <timeout>`
- **Container & Deployment Ready:** Includes `Dockerfile`, `docker-compose.yml` (master + replica setup), and Kubernetes manifest under `k8s/`.

---

## Project Structure

```text
src/
├── main/java/com/adarsh/redis/
│   ├── Main.java                       # Server bootstrap & wiring
│   ├── config/ServerConfig.java        # CLI flags (--port, --replicaof)
│   ├── protocol/                       # RESP2 types, parser, serializer
│   ├── storage/                        # ConcurrentHashMap store, TTL, lists, versioning
│   ├── command/CommandDispatcher.java  # Command routing, transactions, replication hooks
│   ├── pubsub/PubSubBroker.java        # Channel subscriptions & message fan-out
│   ├── replication/                    # Master propagation, WAIT, replica client handshake
│   └── server/                         # TCP server & per-client session state
└── test/java/com/adarsh/redis/         # Unit & end-to-end integration tests (JUnit 5)
k8s/redis-deployment.yaml               # Kubernetes Deployment & Service
Dockerfile                              # Multi-stage Java 17 image build
docker-compose.yml                      # Local master + replica cluster
```

---

## Quick Start

### Prerequisites
- Java 17+
- Maven 3.9+

### Build & Run Tests
```bash
mvn test package
```

### Start as Master (default port `6379`)
```bash
java -jar target/redis-in-java.jar --port 6379
```

### Start as Replica
```bash
java -jar target/redis-in-java.jar --port 6380 --replicaof 127.0.0.1 6379
```

### Run with Docker Compose (Master + Replica)
```bash
docker compose up --build
```

---

## Example Commands (with `redis-cli`)

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET user "Adarsh Aher" PX 10000
redis-cli -p 6379 GET user
redis-cli -p 6379 RPUSH tasks build test ship
redis-cli -p 6379 LRANGE tasks 0 -1
redis-cli -p 6379 INFO replication
```

---

## Screenshots

### Live Master / Replica Demo (Windows Terminal Split Panes)
![Redis in Java live master and replica demo](docs/images/live-demo-win.png)

### Unit & Integration Tests (`mvn clean package`)
![Redis in Java Maven build and test results](docs/images/test-results-win.png)
