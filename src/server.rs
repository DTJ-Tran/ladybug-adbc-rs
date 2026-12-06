//! Arrow Flight server executing Cypher against LadybugDB.
//!
//! Mirrors `LadybugFlightServer(FlightServerBase)` from the Python package:
//! plain `FlightService` plus the Flight SQL prepared-statement handshake
//! (`CreatePreparedStatement` action -> `GetFlightInfo` with
//! `CommandPreparedStatementQuery` -> `DoGet` with `TicketStatementQuery`),
//! plus a plain-Flight fallback (`FlightDescriptor::new_cmd(cypher)`).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::ladygraph::{self, TransactionError};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    action_close_prepared_statement_request, decode_ticket_handle,
    encode_create_prepared_statement_result, extract_query, parse_close_prepared_statement_request,
    parse_create_prepared_statement_request, ticket_statement_query, CHUNK_SIZE,
};

/// Cap on cached prepared statements (mirrors Python's 512-entry dict).
const MAX_PREPARED: usize = 512;

struct PreparedEntry {
    query: String,
}

/// Bounded prepared-statement cache with oldest-first eviction.
///
/// Insertion order is tracked explicitly: unlike Python's `dict` (which is
/// insertion-ordered, so `pop(next(iter()))` always drops the *oldest*
/// entry), Rust's `HashMap` iterates arbitrarily — evicting an arbitrary
/// entry could drop the handle whose ticket is still in flight.
struct PreparedCache {
    map: HashMap<String, PreparedEntry>,
    order: VecDeque<String>,
}

impl PreparedCache {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn insert(&mut self, key: String, entry: PreparedEntry) {
        // Handles are UUIDs: always fresh keys, appended at the back, so
        // oldest-first eviction can never drop the just-inserted handle.
        self.order.push_back(key.clone());
        self.map.insert(key, entry);
        while self.map.len() > MAX_PREPARED {
            match self.order.pop_front() {
                Some(old) => {
                    self.map.remove(&old);
                }
                None => break,
            }
        }
    }

    fn get(&self, key: &str) -> Option<&PreparedEntry> {
        self.map.get(key)
    }

    fn remove(&mut self, key: &str) {
        self.map.remove(key);
        // `order` keeps a stale marker; harmless (bounded by insert count,
        // and `remove` of a missing key is a no-op during eviction).
        if self.map.len() * 2 < self.order.len() {
            self.order.retain(|k| self.map.contains_key(k));
        }
    }
}

/// Arrow Flight server executing Cypher against LadybugDB.
///
/// Holds an `Arc<Database>` and mints a fresh `Connection` per RPC
/// (connections are `Send + Sync`; LadybugDB supports concurrent readers).
/// Prepared statements cache the query string only and re-execute on every
/// fetch, so repeated fetches always see fresh data.
#[derive(Clone)]
pub struct LadybugFlightServer {
    db: Arc<lbug::Database>,
    prepared: Arc<Mutex<PreparedCache>>,
    location: String,
    /// One write transaction at a time: Ladybug refuses a second writer instead of waiting for it.
    write_lock: Arc<Mutex<()>>,
    /// Bearer tokens. With neither set the server is open (`main` allows that only on a loopback address).
    read_token: Option<String>,
    write_token: Option<String>,
    /// The stock behaviour: any Cypher, including writes, through plain queries. Writes there run more than once
    /// and cannot be atomic across requests, so `main` turns this off and writers use the `transaction` action.
    allow_raw_writes: bool,
}

impl LadybugFlightServer {
    pub fn new(db_path: &str, preload_demo: bool, location: String) -> anyhow::Result<Self> {
        let db = if db_path == ":memory:" {
            lbug::Database::in_memory(lbug::SystemConfig::default())?
        } else {
            lbug::Database::new(db_path, lbug::SystemConfig::default())?
        };
        {
            let conn = lbug::Connection::new(&db)?;
            // Best-effort: make the icebug-backed algo extension
            // (GDS_PAGE_RANK, PROJECT_GRAPH, …) available to Cypher.
            // ladybug tracks loaded extensions per Database
            // (`ExtensionManager` lives on the `Database`), and this
            // server holds ONE Database for its lifetime — so loading
            // once here makes GDS_* available to every Connection
            // minted from it (i.e. every RPC). Missing bundle / offline
            // just means those functions are unavailable; everything
            // else keeps working.
            Self::ensure_algo_extension(&conn);
            if preload_demo {
                crate::build_demo_graph(&conn)?;
            }
        }
        Ok(Self {
            db: Arc::new(db),
            prepared: Arc::new(Mutex::new(PreparedCache::new())),
            location,
            write_lock: Arc::new(Mutex::new(())),
            read_token: None,
            write_token: None,
            allow_raw_writes: true,
        })
    }

    /// Require `authorization: Bearer <token>`. A read token allows reads; the write token allows everything.
    pub fn with_tokens(mut self, read: Option<String>, write: Option<String>) -> Self {
        self.read_token = read.filter(|t| !t.is_empty());
        self.write_token = write.filter(|t| !t.is_empty());
        self
    }

    /// Allow (the stock behaviour) or refuse writes sent as plain queries.
    pub fn with_raw_writes(mut self, allow: bool) -> Self {
        self.allow_raw_writes = allow;
        self
    }

    /// Check the caller's bearer token. `write` is true for the `transaction` action.
    #[allow(clippy::result_large_err)]
    fn authorize<T>(&self, request: &Request<T>, write: bool) -> Result<(), Status> {
        if self.read_token.is_none() && self.write_token.is_none() {
            return Ok(());
        }
        let given = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        let is_write = self.write_token.as_deref().is_some_and(|t| same(t, given));
        let is_read = self.read_token.as_deref().is_some_and(|t| same(t, given));
        if is_write || (!write && is_read) {
            Ok(())
        } else if is_read {
            Err(Status::permission_denied("this token can read but not write"))
        } else if given.is_empty() {
            Err(Status::unauthenticated("a bearer token is required"))
        } else {
            Err(Status::unauthenticated("the token is not accepted"))
        }
    }

    /// Install the algo extension from the official repo
    /// (`https://extension.ladybugdb.com`) when missing, then load it on
    /// this Database. Returns true when `GDS_*` is callable from Cypher.
    /// Best-effort: returns false (never errors) when the download fails
    /// (e.g. offline) so server startup never breaks.
    fn ensure_algo_extension(conn: &lbug::Connection) -> bool {
        // Already loaded (or installed on disk from a previous run)?
        if conn.query("LOAD algo").is_ok() {
            return true;
        }
        // Not installed yet: fetch it, then load. A failed INSTALL
        // (offline) just means GDS_* stays unavailable.
        if conn.query("INSTALL algo").is_ok() {
            return conn.query("LOAD algo").is_ok();
        }
        false
    }

    /// Blocking Cypher execution on the rayon-free blocking pool.
    async fn execute(&self, cypher: &str) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
        let db = Arc::clone(&self.db);
        let cypher = cypher.to_string();
        let allow_raw_writes = self.allow_raw_writes;
        tokio::task::spawn_blocking(move || {
            let conn = lbug::Connection::new(&db).map_err(|e| e.to_string())?;
            if !allow_raw_writes {
                // A plain query must be a plain read. Writes go through the `transaction` action, which runs once,
                // atomically, with bound parameters. `is_read_only()` alone is not enough (it lets `LOAD FROM` read
                // any file and `COPY ... TO` write one), so the text is checked too.
                ladygraph::check_plain_query(&cypher).map_err(|m| format!("PERMISSION: {m}"))?;
                let statement = conn.prepare(&cypher).map_err(|e| e.to_string())?;
                if !statement.is_read_only() {
                    return Err("PERMISSION: this server accepts only reads as plain queries; send writes with the \
                                `transaction` action".to_string());
                }
            }
            crate::execute_cypher(&conn, &cypher, CHUNK_SIZE).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Schema for FlightInfo without executing the query (parse + bind + plan).
    /// Falls back to `None` when preparation fails or yields no columns, so
    /// callers can execute instead (preserves DDL/status-table behaviour).
    async fn prepare_schema(&self, cypher: &str) -> Option<SchemaRef> {
        let cypher = cypher.trim().to_string();
        if cypher.is_empty() {
            return None;
        }
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || {
            let conn = lbug::Connection::new(&db).ok()?;
            crate::prepare_arrow_schema(&conn, &cypher).ok()
        })
        .await
        .ok()?
        .filter(|s| !s.fields().is_empty())
    }

    fn store(&self, query: String) -> Vec<u8> {
        let handle = uuid::Uuid::new_v4().simple().to_string().into_bytes();
        let key = String::from_utf8_lossy(&handle).into_owned();
        self.prepared
            .lock()
            .expect("prepared lock")
            .insert(key, PreparedEntry { query });
        handle
    }

    fn lookup(&self, handle: &[u8]) -> Option<String> {
        let key = String::from_utf8_lossy(handle).into_owned();
        self.prepared
            .lock()
            .expect("prepared lock")
            .get(&key)
            .map(|e| e.query.clone())
    }

    // Status is tonic's fixed 176-byte error type; boxing it buys nothing.
    #[allow(clippy::result_large_err)]
    fn flight_info_for(
        &self,
        schema: &SchemaRef,
        rows: i64,
        bytes: i64,
        handle: &[u8],
        descriptor: Option<FlightDescriptor>,
    ) -> Result<FlightInfo, Status> {
        let ticket = Ticket::new(ticket_statement_query(handle));
        let endpoint = FlightEndpoint::new()
            .with_ticket(ticket)
            .with_location(self.location.clone());
        let mut info = FlightInfo::new()
            .try_with_schema(schema)
            .map_err(|e| Status::internal(format!("schema encode failed: {e}")))?
            .with_endpoint(endpoint)
            .with_total_records(rows)
            .with_total_bytes(bytes);
        if let Some(d) = descriptor {
            info = info.with_descriptor(d);
        }
        Ok(info)
    }

    #[allow(clippy::result_large_err)]
    fn schema_ipc(&self, schema: &SchemaRef) -> Result<Vec<u8>, Status> {
        Ok(FlightInfo::new()
            .try_with_schema(schema)
            .map_err(|e| Status::internal(format!("schema encode failed: {e}")))?
            .schema
            .to_vec())
    }

    /// Descriptor -> (cypher, prepared_handle or None).
    #[allow(clippy::result_large_err)]
    fn resolve_descriptor_query(
        &self,
        descriptor: &FlightDescriptor,
    ) -> Result<(String, Option<Vec<u8>>), Status> {
        let blob: Vec<u8> = if descriptor.r#type == DescriptorType::Path as i32 {
            descriptor.path.join("\n").into_bytes()
        } else {
            descriptor.cmd.to_vec()
        };
        let (type_url, value) = crate::decode_any(&blob);
        if type_url.contains("CommandPreparedStatementQuery") {
            let handle = {
                let fields = crate::decode_fields(&value);
                let mut h = Vec::new();
                for (f, w, p) in &fields {
                    if *f == 1 && *w == 2 {
                        h = p.clone();
                        break;
                    }
                }
                h
            };
            match self.lookup(&handle) {
                Some(query) => return Ok((query, Some(handle))),
                None => {
                    return Err(Status::not_found("unknown prepared statement handle"));
                }
            }
        }
        if type_url.contains("CommandStatementQuery") && !value.is_empty() {
            let fields = crate::decode_fields(&value);
            let mut q = String::new();
            for (f, w, p) in &fields {
                if *f == 1 && *w == 2 {
                    q = String::from_utf8_lossy(p).into_owned();
                    break;
                }
            }
            return Ok((q, None));
        }
        Ok((extract_query(&blob), None))
    }
}

/// Constant-time string comparison, so a wrong token does not reveal how much of it was right.
fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn transaction_status(e: TransactionError) -> Status {
    match e {
        TransactionError::BadRequest(m) => Status::invalid_argument(m),
        TransactionError::PreconditionFailed(m) => Status::failed_precondition(format!("check failed, nothing was written: {m}")),
        TransactionError::StatementFailed { index, message } => {
            Status::aborted(format!("statement {index} failed, nothing was written: {message}"))
        }
    }
}

fn bad_query(e: String) -> Status {
    if let Some(m) = e.strip_prefix("PERMISSION: ") {
        Status::permission_denied(m.to_string())
    } else if e.contains("empty query") {
        Status::invalid_argument(e)
    } else {
        Status::internal(e)
    }
}

#[tonic::async_trait]
impl FlightService for LadybugFlightServer {
    type HandshakeStream = BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Ok(Response::new(futures::stream::empty().boxed()))
    }

    async fn list_flights(
        &self,
        request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        self.authorize(&request, false)?;
        let mut infos = Vec::new();
        for (label, cypher) in crate::demo_queries() {
            let (schema, batches) = self.execute(cypher).await.map_err(bad_query)?;
            let (rows, _, bytes) = crate::table_stats(&schema, &batches);
            let handle = self.store(cypher.to_string());
            let descriptor =
                FlightDescriptor::new_path(vec!["demo".to_string(), label.to_string()]);
            infos.push(Ok(self.flight_info_for(
                &schema,
                rows as i64,
                bytes as i64,
                &handle,
                Some(descriptor),
            )?));
        }
        Ok(Response::new(futures::stream::iter(infos).boxed()))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.authorize(&request, false)?;
        let descriptor = request.into_inner();
        let (cypher, handle) = self.resolve_descriptor_query(&descriptor)?;
        // Schema only: preparing is parse + bind + plan, no execution, so a
        // round trip executes the query exactly once (in DoGet). Totals are
        // unknown until then. Fall back to a full execute for statements
        // with no result columns (e.g. DDL, reported as a status table).
        if let Some(schema) = self.prepare_schema(&cypher).await {
            let handle = handle.unwrap_or_else(|| self.store(cypher));
            let info = self.flight_info_for(&schema, -1, -1, &handle, Some(descriptor))?;
            return Ok(Response::new(info));
        }
        let (schema, batches) = self.execute(&cypher).await.map_err(bad_query)?;
        let (rows, _, bytes) = crate::table_stats(&schema, &batches);
        let handle = handle.unwrap_or_else(|| self.store(cypher));
        let info = self.flight_info_for(
            &schema,
            rows as i64,
            bytes as i64,
            &handle,
            Some(descriptor),
        )?;
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not supported"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        self.authorize(&request, false)?;
        let descriptor = request.into_inner();
        let (cypher, _handle) = self.resolve_descriptor_query(&descriptor)?;
        if let Some(schema) = self.prepare_schema(&cypher).await {
            return Ok(Response::new(SchemaResult {
                schema: self.schema_ipc(&schema)?.into(),
            }));
        }
        let (schema, _batches) = self.execute(&cypher).await.map_err(bad_query)?;
        Ok(Response::new(SchemaResult {
            schema: self.schema_ipc(&schema)?.into(),
        }))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        self.authorize(&request, false)?;
        let raw = request.into_inner().ticket.to_vec();
        let handle = decode_ticket_handle(&raw);
        let cypher = match self.lookup(&handle) {
            Some(q) => q,
            None => extract_query(&raw),
        };
        if cypher.trim().is_empty() {
            return Err(Status::invalid_argument("empty query"));
        }
        let (schema, batches) = self.execute(&cypher).await.map_err(bad_query)?;
        let encoder = arrow_flight::encode::FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(futures::stream::iter(batches.into_iter().map(Ok)));
        let stream = encoder.map_err(|e| Status::internal(e.to_string())).boxed();
        Ok(Response::new(stream))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put not supported"))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        self.authorize(&request, request.get_ref().r#type == "transaction")?;
        let action = request.into_inner();
        match action.r#type.as_str() {
            "transaction" => {
                let parsed = ladygraph::parse_request(&action.body).map_err(transaction_status)?;
                let db = Arc::clone(&self.db);
                let lock = Arc::clone(&self.write_lock);
                let outcome = tokio::task::spawn_blocking(move || {
                    let _writer = lock.lock().map_err(|_| TransactionError::StatementFailed {
                        index: 0,
                        message: "the write lock is poisoned".into(),
                    })?;
                    let conn = lbug::Connection::new(&db).map_err(|e| TransactionError::StatementFailed {
                        index: 0,
                        message: e.to_string(),
                    })?;
                    ladygraph::run_transaction(&conn, parsed)
                })
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
                let statements = outcome.map_err(transaction_status)?;
                let body = format!("{{\"ok\": true, \"statements\": {statements}}}");
                let out: Vec<Result<arrow_flight::Result, Status>> =
                    vec![Ok(arrow_flight::Result { body: body.into_bytes().into() })];
                Ok(Response::new(futures::stream::iter(out).boxed()))
            }
            "CreatePreparedStatement" => {
                let query = parse_create_prepared_statement_request(&action.body);
                if query.trim().is_empty() {
                    return Err(Status::invalid_argument("empty query"));
                }
                let schema = match self.prepare_schema(&query).await {
                    Some(s) => s,
                    None => self.execute(&query).await.map_err(bad_query)?.0,
                };
                let dataset_schema = self.schema_ipc(&schema)?;
                let handle = self.store(query);
                let body = encode_create_prepared_statement_result(&handle, &dataset_schema);
                let out: Vec<Result<arrow_flight::Result, Status>> =
                    vec![Ok(arrow_flight::Result { body: body.into() })];
                Ok(Response::new(futures::stream::iter(out).boxed()))
            }
            "ClosePreparedStatement" => {
                let handle = parse_close_prepared_statement_request(&action.body);
                // Accept the same encoding our client sends.
                let _ = action_close_prepared_statement_request(&handle);
                let key = String::from_utf8_lossy(&handle).into_owned();
                self.prepared.lock().expect("prepared lock").remove(&key);
                let out: Vec<Result<arrow_flight::Result, Status>> =
                    vec![Ok(arrow_flight::Result {
                        body: vec![].into(),
                    })];
                Ok(Response::new(futures::stream::iter(out).boxed()))
            }
            "show_tables" | "schema" | "list_queries" => {
                let text = if action.r#type == "list_queries" {
                    crate::demo_queries()
                        .iter()
                        .map(|(l, q)| format!("{l}: {q}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    match self.execute("CALL show_tables() RETURN *").await {
                        Ok((schema, batches)) => {
                            let (rows, cols, _) = crate::table_stats(&schema, &batches);
                            format!("show_tables: {rows} rows x {cols} cols")
                        }
                        Err(e) => format!("show_tables failed: {e}"),
                    }
                };
                let out: Vec<Result<arrow_flight::Result, Status>> =
                    vec![Ok(arrow_flight::Result {
                        body: text.into_bytes().into(),
                    })];
                Ok(Response::new(futures::stream::iter(out).boxed()))
            }
            other => Err(Status::unimplemented(format!("unknown action: {other}"))),
        }
    }

    async fn list_actions(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        self.authorize(&request, false)?;
        let actions = vec![
            Ok(ActionType {
                r#type: "transaction".to_string(),
                description: "Run a JSON list of Cypher statements as one atomic transaction (see ladygraph.rs)".to_string(),
            }),
            Ok(ActionType {
                r#type: "CreatePreparedStatement".to_string(),
                description: "Create a prepared Cypher statement".to_string(),
            }),
            Ok(ActionType {
                r#type: "ClosePreparedStatement".to_string(),
                description: "Close a prepared Cypher statement".to_string(),
            }),
            Ok(ActionType {
                r#type: "show_tables".to_string(),
                description: "CALL show_tables() schema introspection".to_string(),
            }),
            Ok(ActionType {
                r#type: "list_queries".to_string(),
                description: "List demo queries".to_string(),
            }),
        ];
        Ok(Response::new(futures::stream::iter(actions).boxed()))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not supported"))
    }
}

/// Serve on an ephemeral `127.0.0.1:0` port; returns `(grpc_uri, join_handle)`.
///
/// Shared by tests, benches and the `ladybug-bench` binary.
pub async fn serve_ephemeral(
    db_path: &str,
    preload_demo: bool,
) -> anyhow::Result<(String, tokio::task::JoinHandle<()>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let location = format!("grpc://127.0.0.1:{port}");
    let svc = LadybugFlightServer::new(db_path, preload_demo, location.clone())?;
    let stream = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(svc))
            .serve_with_incoming(stream)
            .await;
    });
    Ok((location, handle))
}
