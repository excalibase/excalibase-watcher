# excalibase-watcher-go

Standalone CDC (Change Data Capture) agent. Streams PostgreSQL WAL and MySQL binlog changes to NATS JetStream.

Go rewrite of the Java/Spring Boot [excalibase-watcher](https://github.com/excalibase/excalibase-watcher). Single static binary, no JVM.

## What it does

```
 ┌───────────┐                  ┌────────────────┐                  ┌──────────────┐
 │ PostgreSQL│──── WAL ────────▶│ excalibase-    │──── publish ────▶│ NATS         │
 │  (slot)   │                  │  watcher-go    │                  │ JetStream    │
 └───────────┘                  │                │                  │ cdc.{schema} │
 ┌───────────┐                  │  + health      │                  │   .{table}   │
 │   MySQL   │──── binlog ─────▶│  + metrics     │                  └──────────────┘
 │  (canal)  │                  │  + offset save │
 └───────────┘                  └────────────────┘
```

- Postgres: logical replication via [`jackc/pglogrepl`](https://github.com/jackc/pglogrepl), pgoutput plugin
- MySQL: binlog replication via [`go-mysql-org/go-mysql/canal`](https://github.com/go-mysql-org/go-mysql)
- NATS: JetStream publisher via [`nats-io/nats.go/jetstream`](https://github.com/nats-io/nats.go)

## Quick start

```bash
# Build
make build                              # produces bin/watcher

# Run infra (Postgres + MySQL + NATS)
docker compose up -d

# Provision NATS stream ONCE (watcher does not create streams — see docs/MULTI_TENANT.md)
docker run --rm --network=host natsio/nats-box:latest \
  nats stream add CDC --subjects='cdc.>' --storage=file --retention=limits \
  --max-age=15m --discard=old --replicas=1 --defaults

# Run
cp config.example.yaml config.yaml
./bin/watcher --config config.yaml
```

Endpoints on `:8080`:
- `GET /healthz` — liveness (UP when a listener is running)
- `GET /readyz` — readiness
- `GET /metrics` — Prometheus metrics (see below)

### Metrics

| Metric | Type | Meaning |
|---|---|---|
| `cdc_events_total{type}` | counter | Events accepted onto the internal bus, by type |
| `cdc_nats_published_total{type}` | counter | Events acknowledged by JetStream, by type |
| `cdc_nats_errors_total` | counter | Failed publish attempts (each one is retried) |
| `cdc_lag_seconds` | gauge | `now − commit timestamp` of the last COMMIT record processed. Keeps growing while WAL is still arriving or an event awaits its NATS ack; reset to `0` when a primary keepalive arrives with nothing pending (the watcher is caught up), until the next commit. Refreshed on every commit, keepalive and slot sample |
| `cdc_slot_confirmed_flush_lsn` | gauge | `pg_replication_slots.confirmed_flush_lsn` as a 64-bit integer |
| `cdc_slot_restart_lsn` | gauge | `pg_replication_slots.restart_lsn` as a 64-bit integer |
| `cdc_slot_retained_wal_bytes` | gauge | WAL pinned by the slot: `pg_current_wal_lsn() − restart_lsn` (on a standby `pg_last_wal_receive_lsn()` is used) |
| `cdc_last_event_timestamp_seconds` | gauge | Unix time the watcher last processed a WAL data record |
| `cdc_slots_dropped_total` | counter | Orphaned replication slots dropped by the cleanup routine |
| `cdc_slots_recreated_total` | counter | Times the watcher recreated its dropped or invalidated slot at the current position; each one is a gap in the changes |
| `cdc_slot_wal_status{status}` | gauge | 1 for the slot's current `wal_status` (`reserved`, `extended`, `unreserved`, `lost`), 0 for the others |
| `cdc_slot_safe_wal_bytes` | gauge | WAL that may still be written before the slot is invalidated; -1 when `max_slot_wal_keep_size` is unlimited |
| `cdc_oversized_events_total{type}` | counter | Events too large for NATS, published with only their key columns |
| `cdc_documentdb_events_withheld_total{reason}` | counter | DocumentDB changes not published, by `reason`: `partial_image`, `unknown_collection`, `undecodable`, `outside_documents`, `not_a_collection`, `truncate`, `catalog_row_unreadable`, `oversized` |

Slot gauges are sampled from `pg_replication_slots` every `postgres.slot_stats_interval_seconds` (default 15, env `WATCHER_POSTGRES_SLOT_STATS_INTERVAL_SECONDS`) over a small maintenance pool that reconnects on its own after a database restart or hibernation. Lag is derived from the Postgres commit timestamp, so it also measures clock skew between the database and the watcher.

A database server that vanishes without closing its sockets (node or network loss) is given up on after 25 s, then the watcher reconnects. On Linux this covers both idle sockets (keepalive 10 s, 3 probes 5 s apart) and unacknowledged bytes (`TCP_USER_TIMEOUT`); elsewhere only the idle case. It limits silence from the server's kernel, not how long a query runs.

### Orphaned replication slot cleanup

An inactive logical slot retains WAL forever. The watcher therefore keeps an owner registry table in the source database, `excalibase_cdc_slot_owners` (`slot_name`, `owner_id`, `heartbeat_at`, `released_at`; created at startup, changes on it are never emitted as CDC events), and runs a cleanup pass at startup and every `interval_minutes`:

1. Only logical slots of the current database whose name matches `slot_pattern` are considered (default `^cdc_`, which covers the chart default `cdc_slot` and the platform's `cdc_watcher`). Anything else is never touched.
2. The watcher's own slot is never dropped, and an `active` slot is never dropped.
3. If `retained_wal_threshold_bytes` > 0, slots retaining less WAL than that are kept.
4. A slot whose registry row is marked `released_at` (its owner shut down gracefully) is dropped on the next pass.
5. Otherwise the slot is dropped once its owner's `heartbeat_at` is older than `stale_after_minutes`. A slot with no registry row (created by an older watcher or by hand) uses the time this watcher first observed it inactive instead, so a mixed-version rollout is safe.

Each watcher heartbeats its row every `heartbeat_seconds` and marks `released_at` on SIGTERM. Ownership is keyed by `owner_id` (default: hostname, i.e. the pod name).

```yaml
postgres:
  owner_id: ""                       # WATCHER_POSTGRES_OWNER_ID, default hostname
  slot_cleanup:
    enabled: true                    # WATCHER_POSTGRES_SLOT_CLEANUP_ENABLED
    interval_minutes: 10             # WATCHER_POSTGRES_SLOT_CLEANUP_INTERVAL_MINUTES
    stale_after_minutes: 30          # WATCHER_POSTGRES_SLOT_CLEANUP_STALE_AFTER_MINUTES
    retained_wal_threshold_bytes: 0  # WATCHER_POSTGRES_SLOT_CLEANUP_RETAINED_WAL_THRESHOLD_BYTES (0 = any)
    dry_run: false                   # WATCHER_POSTGRES_SLOT_CLEANUP_DRY_RUN — log "would drop" only
    slot_pattern: "^cdc_"            # WATCHER_POSTGRES_SLOT_CLEANUP_SLOT_PATTERN
    heartbeat_seconds: 30            # WATCHER_POSTGRES_SLOT_CLEANUP_HEARTBEAT_SECONDS
```

If the database role cannot create the registry table, the watcher logs a warning, skips both heartbeat and cleanup, and streams CDC normally.

**Interplay with project pause / hibernation.** Cleanup runs inside the watcher connected to that database, so a paused project (watcher scaled to zero, CNPG cluster hibernated) drops nothing while paused; its WAL is not growing either. Stop the watcher *before* hibernating the cluster so the SIGTERM handler can mark `released_at`. On resume the restarted watcher re-claims its own slot by name (never dropping it) and, if the slot name changed in between, the released old slot is dropped on the first cleanup pass instead of being retained for `stale_after_minutes`. If the watcher was killed without SIGTERM (node loss), the slot is dropped once the heartbeat is `stale_after_minutes` old — only by a watcher that is connected to that database.

**Ack ordering.** The slot's `confirmed_flush_lsn` only advances past an event once JetStream has acknowledged it: the listener remembers the LSN of every publishable event it hands to the bus and holds the standby status at the last acked LSN while any is outstanding. A failed publish is retried with backoff (never skipped), so a crash or restart re-streams exactly the unpublished tail. Without a NATS publisher (`nats.enabled=false`) every received LSN is confirmed.

### DocumentDB mode

`postgres.mode: documentdb` (`WATCHER_POSTGRES_MODE`) reads a DocumentDB cluster's data tables (`documentdb_data.documents_<id>`) as MongoDB collections: an event's schema is the database, its table the collection, its data the document as canonical extended JSON (`{"$numberInt": "10"}`, so types survive).

- Updates and deletes are published only when the old image is the whole document, which needs `REPLICA IDENTITY FULL` on the collection's table. A change without a whole image is not published: it is counted in `cdc_documentdb_events_withheld_total{reason}` and logged once per table and reason. Inserts need no old image, but are withheld too when the collection has no known name, the document cannot be decoded, or the event is too large for NATS (below).
- The document column is read as bson's default text output, the `BSONHEX` form, and decoded in the watcher; extended JSON is accepted as well. The connection does not switch bson's text setting to JSON: decoding the raw bytes leaves no setting to get wrong. This has been tested against a DocumentDB-shaped schema on plain Postgres only; a test pinned to a real DocumentDB image is still owed.
- A document event too large for NATS is dropped and counted (`reason="oversized"`), not cut down to its `_id` as row events are: the engine reads a missing field as a value, so a document without its fields could be judged wrong. This differs from the design on purpose.
- A Citus distributed table in `documentdb_data` stops the start: document mode reads single-node collections only.
- The publication must include `documentdb_data` and the table `documentdb_api_catalog.collections`; the catalog is how a rename or drop reaches the watcher in stream order. The watcher role needs REPLICATION and SELECT on the catalog.
- The map of collection ids to names is saved to the JetStream bucket `postgres.names_bucket` (`WATCHER_PG_NAMES`) together with the position it is as of. A new slot reads the catalog in the slot's own snapshot. If the slot exists but the saved map does not, the watcher refuses to start rather than name old changes by today's names; drop the slot to begin again.
- `postgres.names_replicas` (1 to 5, default 3) is how many NATS servers keep that bucket.

## Configuration

YAML file (default `config.yaml`) with environment variable override via `WATCHER_*` prefix. Nested keys use `_` as separator: `postgres.password` → `WATCHER_POSTGRES_PASSWORD`.

See `config.example.yaml` for the full schema.

**MySQL is always reached over verified TLS.** `mysql.ca_cert` (env `WATCHER_MYSQL_CA_CERT`) is the PEM of the CA that signed the server certificate; the certificate must name the host in `mysql.host`. Without it the watcher does not start, and it never falls back to plaintext or an unverified connection.

**Secrets must be provided via env vars.** The config file allows empty string for `username`/`password`; Viper `BindEnv` overrides them from env.

## Deployment

### Kubernetes (Helm)

```bash
helm install watcher helm/excalibase-watcher-go/ -f helm/examples/postgres-only.yaml
```

Examples:
- `helm/examples/postgres-only.yaml`
- `helm/examples/mysql-only.yaml`
- `helm/examples/both-dbs.yaml`
- `helm/examples/multi-tenant.yaml` — N watchers sharing one NATS stream

**Missed changes (Postgres and DocumentDB).** When the replication slot has to be made anew, because it was invalidated or dropped while the watcher ran, or is missing at a start of a watcher that had one, the changes in between are lost. Once the new slot streams, the watcher publishes one `GAP` event on `<subject_prefix>._cdc._gap` so that consumers read their data again. It says nothing else. The note that one is owed is kept in `excalibase_cdc.excalibase_cdc_slot_owners` until the bus acknowledges it. A first start, and a restart that finds its slot, publish none. A slot dropped and made again by hand under the same name while the watcher is down is not noticed: no `GAP` is published, so restart the consumers yourself. A login that cannot write the note (a read-only database) still publishes the event, but a watcher that stops before the bus takes it forgets it. MySQL publishes no such event.

**MySQL row images.** The server must run with `binlog_format=ROW`, `binlog_row_image=FULL` and an empty `binlog_row_value_options` and (MySQL 8.0.30 and later) `show_gipk_in_create_table_and_information_schema=ON`, because OFF hides a generated invisible primary key from the table's columns while the binlog still carries it; the watcher checks them at start and every 5 seconds while streaming, and stops publishing (and exits) at the first check that finds one changed or cannot read them. A check waits at most 10 seconds for each step (connecting, and each answer from the server), so a server that goes silent is given up on about 15 seconds after it stopped answering; a server that keeps answering, only slowly, can stretch a check past that. A single session can still write a smaller image: a column that image leaves out is omitted from the published row, never written as `null`, so a consumer cannot mistake an unknown value for a NULL. A row whose width differs from the table the watcher knows (the table gained or lost a column since the event was written, e.g. a resume across `ALTER TABLE`) is refused for the same reason: the watcher stops, and `mysql.reset_offset` plus a re-snapshot is the way out. A partial-JSON update (`binlog_row_value_options=PARTIAL_JSON` in one session) is rejected by the binlog library, which also stops the watcher until the offset is reset.

**MySQL resume offset.** The watcher resumes by GTID set, saved only after a whole transaction was published and acknowledged. The set lives in a JetStream key-value bucket (`mysql.offset_bucket`, file storage, `mysql.offset_replicas` replicas, default 3; a smaller cluster gets one replica and a logged warning). It has one key per subject prefix and schema, plus a marker key: if the offset key is gone but the marker is not, the watcher refuses to start rather than silently skip everything since. The pod needs no volume and a failover to another replica keeps its place. The marker protects only against losing the offset key: if the whole bucket is lost (or recreated), or you use `mysql.offset_file`, there is no marker, and the watcher cannot tell that from a first start and resumes from the server's current position. Keep the bucket replicated. `mysql.offset_file` keeps it in a file instead (that needs a PVC). The server must run with `gtid_mode=ON`, `enforce_gtid_consistency=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, and the login needs `REPLICATION SLAVE`, `REPLICATION CLIENT` and `SELECT`; the watcher checks all of it at start and lists what is wrong. Anonymous GTIDs, and tagged GTIDs (MySQL 8.4), stop the watcher with an error; a tag in the server's `gtid_executed` is caught at start.

If the saved set was purged from the server's binlogs, or the offset is lost, the watcher refuses to start. `mysql.reset_offset` (`WATCHER_MYSQL_RESET_OFFSET=<token>`) is the way out: a token the watcher has not used yet (for a lost offset: one different from the token stored in the marker) discards the saved offset once and streams from the server's current position; the token is stored with the offset, so leaving it set on the next restart does nothing. Re-snapshot the data downstream afterwards. No `GAP` event is published for MySQL: after a reset, restart whatever serves the changes to clients (for Excalibase realtime, the engine), so that they connect again and read their data once.

**Delivery is at-least-once.** After a crash the watcher replays the transactions it had not saved an offset for. JetStream drops the repeats by message id (`mysql:<gtid>:<row>`), but only inside the stream's duplicate window, 2 minutes by default (`duplicate_window`). A watcher that stays down longer than the window, or a stream recreated in between, can deliver a row twice; consumers must be idempotent on that id. Provision the stream with a window longer than the longest outage you accept.

**NATS stream provisioning** is separate from the chart by default. Opt into the chart's pre-install Job with `nats.streamInit.enabled=true` for dev clusters, or use terraform / external tooling for production.

### Docker

```bash
docker build -t excalibase/watcher-go .
docker run --rm -v $(pwd)/config.yaml:/etc/watcher/config.yaml \
  excalibase/watcher-go --config /etc/watcher/config.yaml
```

Image: distroless, nonroot.

## Testing

```bash
make test              # unit tests (race detector)
make integration-test  # unit + integration (testcontainers)
make e2e-test          # starts docker-compose, runs E2E, tears down
```

E2E tests run the **real compiled binary** against real Postgres/MySQL/NATS containers. They cover:
- CRUD (insert/update/delete/truncate/DDL/type mapping/table filtering/chunked snapshot)
- Health + metrics endpoints
- **Regression**: no-replay-on-first-start, restart-resumes-from-offset, backpressure-no-loss, crash-mid-tx, both-DBs-simultaneously, PG-slot-resume
- **Edge cases**: JSON/JSONB columns, large transactions, binary data with control chars, schema evolution mid-stream
- **Multi-tenant**: shared-stream no-clobber, fail-fast when stream missing

See `e2e/` for the tests.

## Documentation

- [`CLAUDE.md`](./CLAUDE.md) — project context, design decisions, gotchas (read this first if you haven't touched the repo in weeks)
- [`docs/MULTI_TENANT.md`](./docs/MULTI_TENANT.md) — how to run N watchers against one shared NATS stream
- [`docs/JAVA_PARITY.md`](./docs/JAVA_PARITY.md) — payload-format compatibility with the Java watcher

## License

Apache 2.0 (same as upstream excalibase-watcher).
