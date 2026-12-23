"""Native Spark SQL endpoint sharing the streaming application's cluster."""
import json
import re
import threading
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import duckdb

TABLES = ("bronze", "silver", "quarantine", "gold")
FUNCTIONS = {"count", "sum", "min", "max", "avg", "coalesce", "round", "abs", "greatest", "least",
    "date_trunc", "date_format", "current_timestamp", "current_date", "cast", "try_cast", "percentile_approx",
    "percentile", "unix_timestamp", "to_timestamp", "to_date", "concat", "concat_ws", "lower", "upper",
    "substring", "length", "trim", "year", "month", "day", "hour", "minute", "second", "in", "as", "over"}


def validate_sql(statement):
    if not isinstance(statement, str) or not 0 < len(statement) <= 12000:
        raise ValueError("SQL must contain 1–12,000 characters")
    # Use DuckDB only as a syntax/statement inspector. Execution is Spark SQL.
    inspect = re.sub(r"\bVERSION\s+AS\s+OF\s+\d+", "", statement, flags=re.I)
    # DuckDB spells these SQL constants without parentheses; Spark accepts both.
    inspect = re.sub(r"\b(current_timestamp|current_date)\s*\(\s*\)", r"\1", inspect, flags=re.I)
    connection = duckdb.connect()
    try:
        statements = connection.extract_statements(inspect)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ValueError("Only one SELECT query is allowed")
        names = connection.get_table_names(inspect)
        if any(name.lower() not in TABLES for name in names):
            raise ValueError("Query bronze, silver, quarantine or gold only")
    except duckdb.Error as exc:
        raise ValueError(str(exc)) from exc
    finally:
        connection.close()
    tokens = re.sub(r"'(?:''|[^'])*'|--[^\n]*|/\*.*?\*/", " ", inspect, flags=re.S)
    calls = {match.lower() for match in re.findall(r"\b([a-zA-Z_]\w*)\s*\(", tokens)}
    if calls - FUNCTIONS:
        raise ValueError("Unsupported SQL functions: " + ", ".join(sorted(calls - FUNCTIONS)))
    return statement.rstrip().rstrip(";")


def json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value,timedelta):
        return str(value)
    raise TypeError(type(value).__name__)


def serve(spark, cfg, port=8090):
    for table in TABLES:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{cfg.lake}/{table}'")
    slots = threading.BoundedSemaphore(2)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass
        def do_POST(self):
            if self.headers.get("X-Internal-Key") != cfg.internal_key:
                self.send_error(403)
                return
            if not slots.acquire(blocking=False):
                self.send_error(503, "SQL service busy")
                return
            group = "sql-" + uuid.uuid4().hex
            timer = None
            code = 200
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size < 20000:
                    raise ValueError("Invalid request length")
                body = json.loads(self.rfile.read(size))
                query = validate_sql(body.get("sql"))
                spark.sparkContext.setJobGroup(group, "Dashboard SQL", interruptOnCancel=True)
                timer = threading.Timer(cfg.sql_timeout, lambda: spark.sparkContext.cancelJobGroup(group))
                timer.start()
                frame = spark.sql(query)
                rows = frame.limit(1000).collect()
                payload = {"engine": "Apache Spark SQL", "columns": frame.columns,
                           "rows": [list(row) for row in rows]}
            except Exception as exc:
                code, payload = 400, {"detail": str(exc)}
            finally:
                if timer:
                    timer.cancel()
                spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
                slots.release()
            encoded = json.dumps(payload, default=json_default, allow_nan=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            try:self.wfile.write(encoded)
            except (BrokenPipeError,ConnectionResetError):pass
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
