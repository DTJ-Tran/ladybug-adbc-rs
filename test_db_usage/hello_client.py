"""Hello world: ask the LadybugDB Flight server questions about our index (a Python twin of `ladybug-client`).

    1. start the server:   bash test_db/host_db.sh                    (keep it running in its own terminal)
    2. run this file:      python test_db/hello_client.py             (ADBC FlightSQL, the default)
                           python test_db/hello_client.py --plain     (plain Arrow Flight)
                           python test_db/hello_client.py --query "MATCH (c:Concept) RETURN c.title LIMIT 3"
    needs:                 pip install adbc-driver-flightsql pyarrow

What happens: you send a Cypher query as a string. The server runs it on the database and sends back ARROW tables
(typed columns, not JSON). There are two ways to ask, and the Rust client has both:
    ADBC FlightSQL  prepare the statement, then fetch the result. The same call pattern as any SQL database driver.
    plain Flight    "here is a command", then "give me the result for this ticket". One step fewer.
The index keeps no document text, only pointers to it (the Evidence table), so the queries below show titles,
types, links between concepts, and where the quote lives.
"""
import sys

import pyarrow as pa
import pyarrow.flight as flight

URI = "grpc://localhost:50051"          # the server from host_db.sh; it listens on this machine only

QUERIES = {                             # a label and the Cypher for it
    "tables in the database": "CALL show_tables() RETURN *",
    "concepts by type": "MATCH (c:Concept) RETURN c.type AS type, count(*) AS n ORDER BY n DESC",
    "find a concept by a word": "MATCH (c:Concept) WHERE c.title CONTAINS 'tạm ứng' RETURN c.type, c.title LIMIT 5",
    "links between concepts": "MATCH (a:Concept)-[r:RELATES]->(b:Concept) "
                              "RETURN a.title AS from_concept, r.type AS relation, b.title AS to_concept LIMIT 5",
    "where a concept's quote lives": "MATCH (c:Concept)-[:SUPPORTED_BY]->(e:Evidence) "
                                     "RETURN c.title, e.resource, e.start, e.length LIMIT 3",
}


def query_flightsql(uri: str, cypher: str) -> pa.Table:
    """The ADBC way: connect, execute, fetch. (Under the hood: prepare, get the flight info, get the data, close.)"""
    try:
        import adbc_driver_flightsql.dbapi as adbc
    except ImportError:
        sys.exit("The ADBC driver is not installed. Run:  pip install adbc-driver-flightsql\n"
                 "(or try the plain Flight way, which needs only pyarrow:  python test_db/hello_client.py --plain)")
    with adbc.connect(uri) as connection, connection.cursor() as cursor:
        cursor.execute(cypher)
        return cursor.fetch_arrow_table()


def query_flight(uri: str, cypher: str) -> pa.Table:
    """The plain Flight way: describe the command, then fetch the result it points to."""
    client = flight.FlightClient(uri)
    info = client.get_flight_info(flight.FlightDescriptor.for_command(cypher.encode()))
    return client.do_get(info.endpoints[0].ticket).read_all()


def show(table: pa.Table) -> None:
    """Print a table as text. (With pandas installed, `table.to_pandas()` does this for you.)"""
    names = table.column_names
    rows = [[str(value)[:48] for value in row.values()] for row in table.to_pylist()]
    widths = [max([len(name)] + [len(row[i]) for row in rows]) for i, name in enumerate(names)]
    print("  " + "  ".join(name.ljust(width) for name, width in zip(names, widths)))
    for row in rows:
        print("  " + "  ".join(value.ljust(width) for value, width in zip(row, widths)))


if __name__ == "__main__":
    plain = "--plain" in sys.argv
    custom = sys.argv[sys.argv.index("--query") + 1] if "--query" in sys.argv else None
    ask = query_flight if plain else query_flightsql
    queries = {"your query": custom} if custom else QUERIES
    print(f"server {URI} | way: {'plain Flight' if plain else 'ADBC FlightSQL'}")
    for label, cypher in queries.items():
        table = ask(URI, cypher)
        print(f"\n{label}: {table.num_rows} rows x {table.num_columns} columns")
        show(table)
