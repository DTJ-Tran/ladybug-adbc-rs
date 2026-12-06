# Starts a scratch Ladybug Flight server on port 50051 over test_db_usage/index.lbdb (a database you build yourself; it is not in the repository).
# LADYBUG_FLIGHT_SERVER names the binary (default: target/release/ladybug-flight-server); DB names the database file.
here="$(cd "$(dirname "$0")" && pwd)"
"${LADYBUG_FLIGHT_SERVER:-$here/../target/release/ladybug-flight-server}" --db "${DB:-$here/index.lbdb}" --port 50051 --no-demo
