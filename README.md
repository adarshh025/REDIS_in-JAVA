# Redis in Java

A Redis-compatible in-memory key-value server built from scratch in Java 17 with no external runtime dependencies.

Author: Adarsh Aher ([@adarshh025](https://github.com/adarshh025))  
License: [MIT](LICENSE)

## Features

- Multi-threaded TCP server speaking RESP2 (plus basic inline commands for `telnet`/`nc`)
- In-memory key-value store backed by `ConcurrentHashMap`
- TTL expiration with both lazy expiry on read and a background cleanup task (`EX`, `PX`, `EXPIRE`, `PEXPIRE`, `PTTL`)
- Basic commands: `PING`, `ECHO`, `SET`, `GET`, `INCR`, `DEL`, `EXISTS`, `KEYS`, `TYPE`, `INFO`
- Lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `BLPOP`
- Transactions with optimistic locking: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`
- Pub/Sub: `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`
- Master-replica replication (`--replicaof <host> <port>`, `REPLCONF`, `PSYNC` with empty RDB resync, command propagation, offset tracking, `WAIT`)
- `Dockerfile`, `docker-compose.yml` (master + replica), and Kubernetes manifests in `k8s/`

## Project Layout

- `src/main/java/com/adarsh/redis/Main.java` - entrypoint and wiring
- `src/main/java/com/adarsh/redis/config/ServerConfig.java` - CLI flag parsing (`--port`, `--replicaof`)
- `src/main/java/com/adarsh/redis/protocol/` - RESP2 types, streaming parser, and serializer
- `src/main/java/com/adarsh/redis/storage/` - `InMemoryStore`, TTL handling, lists, and key versioning
- `src/main/java/com/adarsh/redis/command/CommandDispatcher.java` - command handlers, transactions, replication hooks
- `src/main/java/com/adarsh/redis/pubsub/PubSubBroker.java` - channel subscriptions and publishing
- `src/main/java/com/adarsh/redis/replication/` - master replication manager and replica sync client
- `src/main/java/com/adarsh/redis/server/` - TCP accept loop and per-client session state
- `src/test/java/com/adarsh/redis/` - JUnit 5 unit and integration tests

## Requirements

- Java 17+
- Maven 3.9+

## Build and Run

Build the jar and run the tests:

```bash
mvn clean package
```

Start a master on port `6379`:

```bash
java -jar target/redis-in-java.jar --port 6379
```

Start a replica connected to that master:

```bash
java -jar target/redis-in-java.jar --port 6380 --replicaof 127.0.0.1 6379
```

Or run both with Docker Compose:

```bash
docker compose up --build
```

## Example Usage

```bash
redis-cli -p 6379 PING
redis-cli -p 6379 SET user "Adarsh Aher" PX 10000
redis-cli -p 6379 GET user
redis-cli -p 6379 RPUSH tasks build test ship
redis-cli -p 6379 LRANGE tasks 0 -1
redis-cli -p 6379 INFO replication
```

## Screenshots

### Live Master / Replica Demo (Windows Terminal Split Panes)
![Redis in Java live master and replica demo](docs/images/live-demo-win.png)

### Unit & Integration Tests (`mvn clean package`)
![Redis in Java Maven build and test results](docs/images/test-results-win.png)
