# ladybug-adbc (Rust)

> **This is a fork of [LadybugDB/ladybug-adbc-rs](https://github.com/LadybugDB/ladybug-adbc-rs), maintained for the
> [GraphIndex](https://github.com/users/DTJ-Tran/projects/4) project.** The README below is the upstream README, and
> the section [LadyGraph additions](#ladygraph-additions-this-checkout-only-not-upstream) at the end explains how this fork is
> used by [LadyGraph](https://github.com/DTJ-Tran/ladyGraph): a safe write path (`transaction` action), bearer-token auth, and
> read-only plain queries. The `ladygraph` branch holds these changes; `main` follows upstream. Like upstream, the crate is
> licensed MIT (see `Cargo.toml`).

Arrow Flight / ADBC columnar interface for LadybugDB — Rust port of
[`ladybug-adbc-python`](../ladybug-adbc-python). Serves LadybugDB Cypher
results as native Arrow columnar batches over gRPC, consumed with the standard
columnar.tech call pattern — no row-by-row JSON.

## Install

```bash
cargo build --release
```

## Run

```bash
# 1. server (:memory: demo graph, same data as the Python package)
./target/release/ladybug-flight-server
# grpc://127.0.0.1:50051, try: --db /tmp/graph.lbdb --port 50051 --no-demo

# 2. client — ADBC-equivalent prepared-statement flow (default)
./target/release/ladybug-client
./target/release/ladybug-client --demo            # all 6 demo queries
./target/release/ladybug-client --demo --no-adbc  # plain FlightClient path
```

## The recipe, adapted

```rust
use ladybug_adbc::LadybugClient;

let mut client = LadybugClient::connect("grpc://localhost:50051").await?;
let (schema, batches) = client
    .query_flightsql("MATCH (u:User) RETURN u.name, u.age ORDER BY u.id")
    .await?;
```

`query_flightsql` is wire-for-wire what `adbc_driver_flightsql.dbapi` does:
`CreatePreparedStatement` action → `GetFlightInfo` with
`CommandPreparedStatementQuery` → `DoGet` with `TicketStatementQuery` →
`ClosePreparedStatement`. The `query` field is just a string on the wire, so
Cypher passes straight through. `query_flight` is the plain-Flight equivalent
(`GetFlightInfo(new_cmd(cypher))` → `DoGet`).

The two servers are wire-compatible: the Python ADBC client queries this Rust
server and the Rust client queries the Python server (verified for all demo
queries, both flows).

## Benchmark (throughput)

Two ways to measure — both report queries/s, rows/s, MiB/s:

```bash
# Standalone throughput table (spawns an ephemeral in-process server by default,
# or hammers an existing one with --uri; use separate processes for real numbers)
./target/release/ladybug-bench
./target/release/ladybug-bench --uri grpc://localhost:50051 --iterations 500 --concurrency 8
./target/release/ladybug-bench --query all_users --no-adbc

# Criterion micro-benchmarks: direct (no gRPC) vs plain Flight vs prepared flow
cargo bench
```

Example (release, server + bench as separate processes, concurrency 8):

| query                | qps    | rows/s |
|----------------------|--------|--------|
| all_users            | ~1700  | ~8500  |
| follows / lives_in   | ~190   | ~1000  |
| two_hop / same_city  | ~80–130| ~150–260|

## Benchmark (1M rows: ADBC vs JSON)

```bash
# Same 1M mixed-type rows (UNWIND range(...)) over both paths:
./target/release/ladybug-bench-million --rows 1000000 --iterations 3
./target/release/ladybug-bench-million --uri grpc://localhost:50051 --rows 1000000
```

Measured (release, separate server process, 1M rows × 3 cols):

| leg | secs | rows/s | MiB | MiB/s |
|---|---|---|---|---|
| ADBC round trip | 2.18 | ~460k | 25.2 | 11.6 |
| JSON codec (convert+ser+parse) | 0.75 | ~1.34M | 40.7 | 54.5 |
| Arrow IPC codec (enc+dec) | 0.010 | ~101M | 25.2 | ~2560 |

Takeaways: JSON wire payload is **1.6x** the Arrow IPC payload, and row-JSON
ser/parse is **~75x** the Arrow IPC encode/decode on identical data.
`GetFlightInfo` resolves schema via prepare (no execution), so a round trip
executes the query exactly once, in `DoGet` — the ADBC number above is ~1s
faster than the old double-execution design (was 3.23s).

## SQL vs Cypher

`adbc_driver_flightsql` is *typically* tied to SQL (`cursor.execute(sql)`,
`CommandStatementQuery{query}`), but `query` is just a string on the wire.
`LadybugFlightServer` treats it as **Cypher** (see `extract_query()`), so the
columnar.tech call pattern works unchanged for a graph DB. `CALL show_tables()`
keeps working for schema introspection.

## REST vs Arrow

| | REST (Flask) | Arrow (this crate / Python twin) |
|---|---|---|
| encoding | `to_pydict` → `json.dumps` → parse | Arrow IPC over gRPC |
| types | lost (everything is JSON) | preserved (`schema`, native batches) |
| client | `POST /query {"data": [[0, cypher]]}` | prepared statement / `new_cmd(cypher)` |
| batching | manual row-index envelope | `FlightDataEncoder` stream |

## Files

- `src/lib.rs` — `demo_queries()`, `build_demo_graph()`, `execute_cypher()`,
  dependency-free Flight SQL protobuf codec (`extract_query`, …).
- `src/server.rs` — `LadybugFlightServer` (`FlightService` + Flight SQL
  prepared-statement handshake), `serve_ephemeral()` test helper.
- `src/client.rs` — `LadybugClient` (persistent connection) plus
  `query_cypher_flight()` / `query_cypher_flightsql()` one-shot functions.
- `src/main.rs` — `ladybug-flight-server` binary (`--host/--port/--db`,
  `FLIGHT_HOST`/`FLIGHT_PORT`/`LADYBUG_DB` env).
- `src/bin/client.rs` — `ladybug-client` demo.
- `src/bin/bench.rs` — `ladybug-bench` throughput table.
- `src/bin/healthcheck.rs` — container `HEALTHCHECK` probe.
- `benches/throughput.rs` — criterion benches (direct / plain / prepared).
- `tests/test_flight.rs` — ephemeral server, FlightSQL ≡ Flight Arrow tables.
- `tests/extensions.rs` — `INSTALL` + `LOAD` all seven dynamically-pulled
  extensions (`algo`, `vector`, `fts`, `duckdb`, `pg_client`, `sqlite`,
  `adbc`); staged into the image as `extensions_smoke_check`.

## Docker (GHCR)

```bash
docker build -t ladybug-adbc-rs:dev .

# :memory: demo graph on localhost:50051
docker run --rm -p 50051:50051 ladybug-adbc-rs:dev

# persistent graph via a volume
docker run --rm -p 50051:50051 -v ladybug-data:/data \
  -e LADYBUG_DB=/data/graph.lbdb ladybug-adbc-rs:dev
```

Env knobs: `FLIGHT_HOST` (default `0.0.0.0` in the image), `FLIGHT_PORT`
(default `50051`), `LADYBUG_DB` (default `:memory:`).

## LadyGraph additions (this checkout only, not upstream)

This copy adds a way to WRITE safely, which the stock server cannot do (a write ran 2 or 3 times per request, a transaction
could not span requests, nothing could be bound as a parameter, a failed transaction answered "ok"). Source: `src/ladygraph.rs`,
with small edits in `server.rs` and `main.rs`. Engine: `lbug` 0.23.1; it must match the Python `ladybug` package.

**Action `transaction`** (Flight `DoAction`, body is JSON). Runs the statements once, in order, on one connection between BEGIN
and COMMIT, with bound parameters. Any failure rolls everything back and fails the call (`ABORTED`, naming the statement).

```json
{
  "check": {"query": "MATCH (m:Meta {key: 'revision'}) RETURN m.value", "equals": "7"},
  "statements": [
    {"query": "MATCH (c:Concept {id: $id}) DETACH DELETE c", "params": {"id": "cpt_1"}},
    {"query": "CREATE (:T {id: $id, tags: $tags, note: $note})", "params": {"id": 1, "tags": ["a", "b"], "note": {"$null": "STRING"}}}
  ]
}
```

- `check` is optional. It runs first, in the same transaction: its first row, first column must equal `equals`, else nothing is
  written and the call fails (`FAILED_PRECONDITION`). Use it for optimistic concurrency: read a revision, plan, send "only if still R".
- Writers take turns (a lock in the server), so none is refused the way Ladybug refuses a second writer.
- Parameter JSON: string, bool, integer (INT64), other number (DOUBLE), array (typed from its elements; empty is STRING[]).
  `{"$null": "STRING"}` is a typed NULL (INT64, DOUBLE, BOOL, or any with `[]`); `{"$list": "DOUBLE", "values": []}` is a typed list.
- Floats are parsed exactly (`serde_json` `float_roundtrip`): a vector comes back bit for bit.

**Options**

| Option | Meaning |
|---|---|
| `--read-token` / `--write-token` (`LADYGRAPH_READ_TOKEN`, `LADYGRAPH_WRITE_TOKEN`) | `Authorization: Bearer <token>` required on every call. A read token reads; the write token reads and writes. |
| `--insecure-no-auth` | Without any token the server refuses to listen on a non-loopback address. This opts out. |
| `--max-message-mb` (default 256) | Largest request or answer. The stock limit is 4 MB, too small for a save with vectors. |
| `--allow-raw-writes` | The stock behaviour: writes as plain queries. Off by default. |

**Plain queries are read-only.** They must be a single read: quoted values are cut out first, then `LOAD`, `COPY`, `EXPORT`,
`IMPORT`, `ATTACH`, `INSTALL`, any write, `;` and comments are refused, and `CALL` is allowed only for `show_tables`, `table_info`,
`db_version` and `show_connection`. (The engine's own read-only check counts `LOAD FROM '<file>'` and `COPY ... TO '<file>'` as reads,
so it is not enough: with it alone, a reader could read and create files on the server.)

**Not included:** TLS (put a proxy in front) and per-user roles beyond read and write.

**Build on a Mac.** This fork removes upstream's `.cargo/config.toml` (it forces Linux prebuilts; restore it from upstream for Linux builds). Use
`LBUG_BUILD_FROM_SOURCE=1 cargo build --release --no-default-features --bin ladybug-flight-server`: about 20 minutes the first
time, seconds after a Rust-only change. The binary loads Homebrew OpenSSL.

**Client.** `stores/ladybug_flight.py` in LadyGraph (`LadybugFlightStore(uri, read_only=False, headers=...)`). Tests:
`tests/test_flight_transaction.py` and `tests/test_flight_store_writes.py` there, and `cargo test --release --no-default-features --lib ladygraph` here.
