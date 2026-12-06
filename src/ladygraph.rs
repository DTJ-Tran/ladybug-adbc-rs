//! LadyGraph extension: run a list of Cypher statements as ONE atomic transaction, with bound parameters.
//!
//! Why this exists. The stock server runs each request on its own connection, so a transaction cannot span requests;
//! it cannot bind parameters (values must be pasted into the query text); it ran a write 2 or 3 times per request;
//! and it reported "ok" for a transaction that had failed and rolled back. This action fixes those four things for
//! writers, and nothing else about the server changes. The logic of WHAT to write stays in the client (Python,
//! `LadybugFlightStore`): the server only executes the steps safely.
//!
//! The request is the body of a Flight action named `transaction`, a JSON document:
//!
//! ```json
//! {
//!   "check": {"query": "MATCH (m:Meta {key: 'revision'}) RETURN m.value", "params": {}, "equals": "7"},
//!   "statements": [
//!     {"query": "MATCH (c:Concept {id: $id}) DETACH DELETE c", "params": {"id": "cpt_1"}},
//!     {"query": "CREATE (:T {id: $id, tags: $tags, note: $note})",
//!      "params": {"id": 1, "tags": ["a", "b"], "note": {"$null": "STRING"}}}
//!   ]
//! }
//! ```
//!
//! * `check` is optional. It runs FIRST, inside the transaction. Its first row, first column must equal `equals`,
//!   or nothing is written and the call fails with FAILED_PRECONDITION. A client reads a revision, plans its writes,
//!   and sends them with "the revision is still what I read": if another writer got in between, this one loses
//!   cleanly and retries. Writers are serialized by a lock in the server, so check and writes cannot interleave.
//! * Every statement runs once, in order, on one connection, between BEGIN and COMMIT. If one fails the transaction
//!   is rolled back and the call fails with ABORTED, naming the statement. The caller never sees "ok" for a failure.
//! * Parameter values are JSON: strings, booleans, integers (INT64), other numbers (DOUBLE), and arrays. An array is
//!   typed from its elements (all strings, all numbers: INT64 if every one is an integer, else DOUBLE; an empty
//!   array is STRING[]). A typed NULL is `{"$null": "STRING"}` (also INT64, DOUBLE, BOOL, and `STRING[]`, `DOUBLE[]`,
//!   ...). A list whose element type must be explicit is `{"$list": "DOUBLE", "values": [1, 2]}`.

use lbug::{Connection, LogicalType, QueryResult, Value};
use serde_json::{Map, Value as Json};

#[derive(Debug)]
pub enum TransactionError {
    /// The request itself is malformed: nothing ran.
    BadRequest(String),
    /// The `check` did not hold: nothing was written.
    PreconditionFailed(String),
    /// A statement failed: the transaction was rolled back and nothing was written.
    StatementFailed { index: usize, message: String },
}

pub struct Statement {
    pub query: String,
    pub params: Vec<(String, Value)>,
}

pub struct Check {
    pub statement: Statement,
    pub equals: Json,
}

pub struct TransactionRequest {
    pub check: Option<Check>,
    pub statements: Vec<Statement>,
}

// ------------------------------------------------------------------------------------------------ parsing

pub fn parse_request(body: &[u8]) -> Result<TransactionRequest, TransactionError> {
    let bad = |m: String| TransactionError::BadRequest(m);
    let doc: Json = serde_json::from_slice(body).map_err(|e| bad(format!("the body is not JSON: {e}")))?;
    let root = doc.as_object().ok_or_else(|| bad("the body must be a JSON object".into()))?;
    let statements = root
        .get("statements")
        .and_then(Json::as_array)
        .ok_or_else(|| bad("`statements` must be an array".into()))?;
    let mut parsed = Vec::with_capacity(statements.len());
    for (i, s) in statements.iter().enumerate() {
        parsed.push(parse_statement(s).map_err(|m| bad(format!("statement {i}: {m}")))?);
    }
    let check = match root.get("check") {
        None | Some(Json::Null) => None,
        Some(c) => {
            let obj = c.as_object().ok_or_else(|| bad("`check` must be an object".into()))?;
            let equals = obj.get("equals").cloned().ok_or_else(|| bad("`check` needs `equals`".into()))?;
            Some(Check {
                statement: parse_statement(c).map_err(|m| bad(format!("check: {m}")))?,
                equals,
            })
        }
    };
    Ok(TransactionRequest { check, statements: parsed })
}

fn parse_statement(v: &Json) -> Result<Statement, String> {
    let obj = v.as_object().ok_or("must be an object")?;
    let query = obj.get("query").and_then(Json::as_str).ok_or("`query` must be a string")?;
    if query.trim().is_empty() {
        return Err("`query` is empty".into());
    }
    let mut params = Vec::new();
    match obj.get("params") {
        None | Some(Json::Null) => {}
        Some(Json::Object(map)) => {
            for (name, value) in map {
                params.push((name.clone(), parse_param(value).map_err(|m| format!("parameter ${name}: {m}"))?));
            }
        }
        Some(_) => return Err("`params` must be an object".into()),
    }
    Ok(Statement { query: query.to_string(), params })
}

/// `STRING`, `INT64`, `DOUBLE`, `BOOL`, or any of them followed by `[]` for a list.
fn parse_type(name: &str) -> Result<LogicalType, String> {
    if let Some(inner) = name.strip_suffix("[]") {
        return Ok(LogicalType::List { child_type: Box::new(parse_type(inner)?) });
    }
    match name {
        "STRING" => Ok(LogicalType::String),
        "INT64" => Ok(LogicalType::Int64),
        "DOUBLE" => Ok(LogicalType::Double),
        "BOOL" => Ok(LogicalType::Bool),
        other => Err(format!("unknown type {other:?} (use STRING, INT64, DOUBLE, BOOL, or one of them with [])")),
    }
}

pub fn parse_param(v: &Json) -> Result<Value, String> {
    match v {
        Json::Null => Ok(Value::Null(LogicalType::Any)),
        Json::Bool(b) => Ok(Value::Bool(*b)),
        Json::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => Ok(Value::Int64(i)),
            (None, Some(f)) => Ok(Value::Double(f)),
            _ => Err("number out of range".into()),
        },
        Json::String(s) => Ok(Value::String(s.clone())),
        Json::Array(items) => infer_list(items),
        Json::Object(o) => typed_form(o),
    }
}

fn typed_form(o: &Map<String, Json>) -> Result<Value, String> {
    if let Some(t) = o.get("$null") {
        let name = t.as_str().ok_or("`$null` must name a type")?;
        return Ok(Value::Null(parse_type(name)?));
    }
    if let Some(t) = o.get("$list") {
        let name = t.as_str().ok_or("`$list` must name an element type")?;
        let child = parse_type(name)?;
        let values = o.get("values").and_then(Json::as_array).ok_or("`$list` needs a `values` array")?;
        let items: Result<Vec<Value>, String> = values.iter().map(|x| typed_element(&child, x)).collect();
        return Ok(Value::List(child, items?));
    }
    Err("an object is only allowed as {\"$null\": TYPE} or {\"$list\": TYPE, \"values\": [...]}".into())
}

fn typed_element(child: &LogicalType, v: &Json) -> Result<Value, String> {
    match (child, v) {
        (LogicalType::String, Json::String(s)) => Ok(Value::String(s.clone())),
        (LogicalType::Int64, Json::Number(n)) => n.as_i64().map(Value::Int64).ok_or_else(|| "not an integer".into()),
        (LogicalType::Double, Json::Number(n)) => n.as_f64().map(Value::Double).ok_or_else(|| "not a number".into()),
        (LogicalType::Bool, Json::Bool(b)) => Ok(Value::Bool(*b)),
        _ => Err(format!("element {v} does not fit the list's declared type")),
    }
}

fn infer_list(items: &[Json]) -> Result<Value, String> {
    if items.is_empty() {
        return Ok(Value::List(LogicalType::String, vec![]));
    }
    if items.iter().all(Json::is_string) {
        let v = items.iter().map(|x| Value::String(x.as_str().unwrap().to_string())).collect();
        return Ok(Value::List(LogicalType::String, v));
    }
    if items.iter().all(Json::is_boolean) {
        let v = items.iter().map(|x| Value::Bool(x.as_bool().unwrap())).collect();
        return Ok(Value::List(LogicalType::Bool, v));
    }
    if items.iter().all(Json::is_number) {
        if items.iter().all(|x| x.as_i64().is_some()) {
            let v = items.iter().map(|x| Value::Int64(x.as_i64().unwrap())).collect();
            return Ok(Value::List(LogicalType::Int64, v));
        }
        let v = items.iter().map(|x| Value::Double(x.as_f64().unwrap())).collect();
        return Ok(Value::List(LogicalType::Double, v));
    }
    Err("an array must hold only strings, only booleans, or only numbers (use {\"$list\": TYPE, ...} to be explicit)".into())
}

// ------------------------------------------------------------------------------------------------ running

/// Run the request on `conn`: BEGIN, the check, every statement in order, COMMIT. Returns the number of statements
/// run. On any failure the transaction is rolled back and nothing is written. The caller holds the write lock.
pub fn run_transaction(conn: &Connection, request: TransactionRequest) -> Result<usize, TransactionError> {
    let failed = |index: usize, e: String| TransactionError::StatementFailed { index, message: e };
    conn.query("BEGIN TRANSACTION").map_err(|e| failed(0, format!("could not begin: {e}")))?;
    let body = (|| -> Result<usize, TransactionError> {
        if let Some(check) = request.check {
            let got = first_cell(run_statement(conn, check.statement).map_err(|e| failed(0, format!("check: {e}")))?);
            if got != check.equals {
                return Err(TransactionError::PreconditionFailed(format!("expected {}, found {}", check.equals, got)));
            }
        }
        let total = request.statements.len();
        for (i, statement) in request.statements.into_iter().enumerate() {
            run_statement(conn, statement).map_err(|e| failed(i, e.to_string()))?;
        }
        Ok(total)
    })();
    match body {
        Ok(total) => {
            conn.query("COMMIT").map_err(|e| failed(total, format!("commit failed: {e}")))?;
            Ok(total)
        }
        Err(e) => {
            let _ = conn.query("ROLLBACK"); // "No active transaction": the engine already aborted it; fine
            Err(e)
        }
    }
}

fn run_statement<'a>(conn: &'a Connection, statement: Statement) -> Result<QueryResult<'a>, lbug::Error> {
    if statement.params.is_empty() {
        return conn.query(&statement.query);
    }
    let mut prepared = conn.prepare(&statement.query)?;
    // Each statement runs once, so its values are moved into the call and only the names are borrowed.
    let (names, values): (Vec<String>, Vec<Value>) = statement.params.into_iter().unzip();
    let params: Vec<(&str, Value)> = names.iter().map(String::as_str).zip(values).collect();
    conn.execute(&mut prepared, params)
}

/// The first row's first column as JSON (`null` when there is no row).
fn first_cell(mut result: QueryResult) -> Json {
    match result.next() {
        Some(Ok(row)) => row.into_iter().next().map(value_to_json).unwrap_or(Json::Null),
        _ => Json::Null,
    }
}

fn value_to_json(v: Value) -> Json {
    match v {
        Value::Null(_) => Json::Null,
        Value::Bool(b) => Json::Bool(b),
        Value::Int64(i) => Json::from(i),
        Value::Int32(i) => Json::from(i),
        Value::Double(f) => serde_json::Number::from_f64(f).map(Json::Number).unwrap_or(Json::Null),
        Value::String(s) => Json::String(s),
        other => Json::String(other.to_string()),
    }
}

// ------------------------------------------------------------------------------------------------ plain queries

/// Words that a plain query may not contain, outside quoted text. The engine's own `is_read_only()` is not enough:
/// it counts `LOAD FROM '<file>'` (reads any file on the server) and `COPY (...) TO '<file>'` (writes one) as reads.
const FORBIDDEN_WORDS: &[&str] = &[
    "LOAD", "COPY", "EXPORT", "IMPORT", "ATTACH", "DETACH", "INSTALL", "UNINSTALL", "CHECKPOINT", "BEGIN", "COMMIT",
    "ROLLBACK", "CREATE", "MERGE", "DELETE", "SET", "REMOVE", "DROP", "ALTER", "FOREACH", "USE",
];

/// `CALL` runs engine functions; only these read-only introspection ones are allowed in a plain query.
const ALLOWED_CALLS: &[&str] = &["show_tables", "table_info", "db_version", "show_connection"];

/// Remove quoted text (`'...'`, `"..."`, `` `...` ``, with backslash escapes) so that a title containing the word
/// DELETE is not mistaken for a command. An unterminated quote keeps the rest as text.
fn without_quoted_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut quote: Option<char> = None;
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        match quote {
            Some(q) => {
                if c == '\\' {
                    chars.next();
                } else if c == q {
                    quote = None;
                    out.push(' ');
                }
            }
            None if c == '\'' || c == '"' || c == '`' => quote = Some(c),
            None => out.push(c),
        }
    }
    out
}

/// Is this query fit to run as a plain query? It must be a read, with nothing that touches files, extensions,
/// transactions or the schema. Returns the reason when it is not.
pub fn check_plain_query(cypher: &str) -> Result<(), String> {
    let bare = without_quoted_text(cypher);
    if bare.contains(';') {
        return Err("only one statement is allowed in a plain query".into());
    }
    if bare.contains("//") || bare.contains("/*") {
        return Err("comments are not allowed in a plain query".into());
    }
    let words: Vec<&str> = bare.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).filter(|w| !w.is_empty()).collect();
    for (i, word) in words.iter().enumerate() {
        let upper = word.to_ascii_uppercase();
        if FORBIDDEN_WORDS.contains(&upper.as_str()) {
            return Err(format!("{upper} is not allowed in a plain query"));
        }
        if upper == "CALL" {
            let function = words.get(i + 1).map(|w| w.to_ascii_lowercase()).unwrap_or_default();
            if !ALLOWED_CALLS.contains(&function.as_str()) {
                return Err(format!("CALL {function} is not allowed in a plain query (allowed: {})", ALLOWED_CALLS.join(", ")));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scalars_and_lists_are_typed_from_json() {
        assert!(matches!(parse_param(&json!("x")).unwrap(), Value::String(s) if s == "x"));
        assert!(matches!(parse_param(&json!(3)).unwrap(), Value::Int64(3)));
        assert!(matches!(parse_param(&json!(1.0)).unwrap(), Value::Double(f) if f == 1.0));
        assert!(matches!(parse_param(&json!(true)).unwrap(), Value::Bool(true)));
        assert!(matches!(parse_param(&json!(["a", "b"])).unwrap(), Value::List(LogicalType::String, v) if v.len() == 2));
        assert!(matches!(parse_param(&json!([0.5, 1.0, -2.0])).unwrap(), Value::List(LogicalType::Double, v) if v.len() == 3));
        assert!(matches!(parse_param(&json!([1, 2])).unwrap(), Value::List(LogicalType::Int64, _)));
        assert!(matches!(parse_param(&json!([0.5, 1])).unwrap(), Value::List(LogicalType::Double, _)));
        assert!(matches!(parse_param(&json!([])).unwrap(), Value::List(LogicalType::String, v) if v.is_empty()));
    }

    #[test]
    fn typed_nulls_and_explicit_lists() {
        assert!(matches!(parse_param(&json!({"$null": "STRING"})).unwrap(), Value::Null(LogicalType::String)));
        assert!(matches!(parse_param(&json!({"$null": "DOUBLE[]"})).unwrap(), Value::Null(LogicalType::List { .. })));
        assert!(matches!(parse_param(&json!({"$list": "DOUBLE", "values": []})).unwrap(), Value::List(LogicalType::Double, v) if v.is_empty()));
        assert!(matches!(parse_param(&json!({"$list": "DOUBLE", "values": [1, 2.5]})).unwrap(), Value::List(LogicalType::Double, v) if v.len() == 2));
        assert!(parse_param(&json!({"$list": "INT64", "values": ["x"]})).is_err());
        assert!(parse_param(&json!({"$null": "NOPE"})).is_err());
    }

    #[test]
    fn what_cannot_be_bound_is_refused_with_a_reason() {
        assert!(parse_param(&json!({"a": 1})).is_err());
        assert!(parse_param(&json!(["a", 1])).is_err());
        assert!(parse_param(&json!([[1]])).is_err());
    }

    #[test]
    fn a_request_is_checked_before_anything_runs() {
        let ok = br#"{"statements": [{"query": "RETURN 1"}, {"query": "RETURN $x", "params": {"x": 1}}],
                      "check": {"query": "RETURN 2", "equals": 2}}"#;
        let request = parse_request(ok).unwrap();
        assert_eq!(request.statements.len(), 2);
        assert!(request.check.is_some());
        for body in [
            &b"not json"[..],
            br#"[]"#,
            br#"{}"#,
            br#"{"statements": [{"query": ""}]}"#,
            br#"{"statements": [{"query": "RETURN 1", "params": []}]}"#,
            br#"{"statements": [], "check": {"query": "RETURN 1"}}"#,
            br#"{"statements": [{"query": "RETURN $x", "params": {"x": {"bad": 1}}}]}"#,
        ] {
            assert!(matches!(parse_request(body), Err(TransactionError::BadRequest(_))), "{}", String::from_utf8_lossy(body));
        }
    }

    #[test]
    fn a_plain_query_may_read_but_not_touch_files_or_change_anything() {
        for ok in [
            "MATCH (c:Concept) RETURN c.title",
            "MATCH (c:Concept) WHERE c.title = 'DELETE ME; DROP TABLE x // LOAD COPY' RETURN c.id",
            "MATCH (c:Concept) WHERE c.title = 'it\\'s COPY' RETURN c.id",
            "CALL show_tables() RETURN *",
            "CALL table_info('Concept') RETURN *",
            "MATCH (a:Concept)-[e:RELATES]->(b:Concept) RETURN a.id, b.id",
        ] {
            assert!(check_plain_query(ok).is_ok(), "{ok}");
        }
        for bad in [
            "LOAD FROM '/etc/passwd' RETURN *",
            "load from \"/etc/passwd\" return *",
            "COPY (RETURN 1) TO '/tmp/x.csv'",
            "EXPORT DATABASE '/tmp/x'",
            "IMPORT DATABASE '/tmp/x'",
            "ATTACH '/tmp/x.lbdb' AS x",
            "INSTALL algo",
            "MATCH (n) DETACH DELETE n",
            "MATCH (n) SET n.x = 1",
            "CREATE (:T)",
            "MATCH (n) RETURN n; MATCH (m) RETURN m",
            "MATCH (n) RETURN n // x",
            "CALL some_extension_function() RETURN *",
            "BEGIN TRANSACTION",
        ] {
            assert!(check_plain_query(bad).is_err(), "{bad}");
        }
    }
}
