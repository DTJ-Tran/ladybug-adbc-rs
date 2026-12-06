//! `ladybug-flight-server`: Arrow Flight / ADBC server for LadybugDB.
//!
//! ```sh
//! ladybug-flight-server                       # :memory: demo graph on 127.0.0.1:50051
//! ladybug-flight-server --db /tmp/g.lbdb --port 50051
//! ```

use arrow_flight::flight_service_server::FlightServiceServer;
use clap::Parser;
use ladybug_adbc::LadybugFlightServer;

#[derive(Parser, Debug)]
#[command(
    name = "ladybug-flight-server",
    about = "LadybugDB Arrow Flight / ADBC server"
)]
struct Args {
    /// Bind host (env FLIGHT_HOST).
    #[arg(long, default_value = "127.0.0.1", env = "FLIGHT_HOST")]
    host: String,
    /// Bind port (env FLIGHT_PORT).
    #[arg(long, default_value_t = 50051, env = "FLIGHT_PORT")]
    port: u16,
    /// LadybugDB path or :memory: (env LADYBUG_DB).
    #[arg(long, default_value = ":memory:", env = "LADYBUG_DB")]
    db: String,
    /// Skip demo-graph preload.
    #[arg(long, default_value_t = false)]
    no_demo: bool,
    /// Bearer token that allows READING (env LADYGRAPH_READ_TOKEN).
    #[arg(long, env = "LADYGRAPH_READ_TOKEN")]
    read_token: Option<String>,
    /// Bearer token that allows reading AND writing (env LADYGRAPH_WRITE_TOKEN).
    #[arg(long, env = "LADYGRAPH_WRITE_TOKEN")]
    write_token: Option<String>,
    /// Largest request or answer in MiB. The default gRPC limit of 4 MiB is too small for a save with vectors.
    #[arg(long, default_value_t = 256, env = "LADYGRAPH_MAX_MESSAGE_MB")]
    max_message_mb: usize,
    /// Accept writes sent as plain queries (the stock behaviour: they can run more than once, never atomically
    /// across requests). Off by default: writers use the `transaction` action.
    #[arg(long, default_value_t = false)]
    allow_raw_writes: bool,
    /// Serve on a non-loopback address with no tokens at all. Anyone who can reach the port can then read and
    /// change everything.
    #[arg(long, default_value_t = false)]
    insecure_no_auth: bool,
}

fn is_loopback(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let addr = format!("{}:{}", args.host, args.port).parse()?;
    let location = format!("grpc://{}:{}", args.host, args.port);
    if !is_loopback(&args.host) && args.read_token.is_none() && args.write_token.is_none() && !args.insecure_no_auth {
        anyhow::bail!(
            "refusing to listen on {} with no login: set --write-token (and --read-token), \
             or use --insecure-no-auth if the network is already closed",
            args.host
        );
    }
    let svc = LadybugFlightServer::new(&args.db, !args.no_demo, location.clone())?
        .with_tokens(args.read_token.clone(), args.write_token.clone())
        .with_raw_writes(args.allow_raw_writes);
    let limit = args.max_message_mb.saturating_mul(1024 * 1024);

    println!("🚀 Ladybug Flight server on {location} (db={})", args.db);
    println!(
        "   ADBC client: adbc_driver_flightsql.dbapi.connect('{location}') + cursor.execute(<cypher>)"
    );
    println!("   Rust client: ladybug-client --uri {location} --demo");
    println!(
        "   login: {} | plain-query writes: {} | max message: {} MiB | action `transaction`: atomic, bound parameters",
        if args.read_token.is_some() || args.write_token.is_some() { "bearer tokens" } else { "none (loopback only)" },
        if args.allow_raw_writes { "allowed" } else { "refused" },
        args.max_message_mb
    );

    tonic::transport::Server::builder()
        .add_service(
            FlightServiceServer::new(svc)
                .max_decoding_message_size(limit)
                .max_encoding_message_size(limit),
        )
        .serve(addr)
        .await?;
    Ok(())
}
