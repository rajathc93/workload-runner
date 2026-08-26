#!/usr/bin/env python3
"""
Variable-rate SQL workload generator.

Reads an arrival pattern from a CSV (second -> number of queries to fire in that
second) and a pool of SQL statements from a CSV (query_alias, query), then drives
that exact arrival pattern against an engine. If the pattern asks for more
queries than the file holds, the query pool is looped.

Open-loop generator: queries are fired on schedule regardless of whether earlier
ones have finished, so a slow engine shows up as latency and backlog rather than
as a silently reduced request rate.

Usage:
    python run_workload.py --workload workload.csv --queries queries.csv
    python run_workload.py -w workload.csv -q queries.csv --dry-run
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import random
import signal
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Iterable, List, Optional, Sequence, Tuple

# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #


@dataclass
class EngineConfig:
    host: str = ""
    port: int = 443
    username: str = ""
    password: str = ""
    catalog: Optional[str] = None
    database: Optional[str] = None
    cluster_name: Optional[str] = None
    secure: bool = True
    auto_resume: bool = True

    def validate(self) -> None:
        missing = [
            name
            for name in ("host", "username", "password")
            if not getattr(self, name)
        ]
        if missing:
            raise SystemExit(
                "Missing engine credentials: %s\n"
                "Set them in .env / environment (E6_HOST, E6_USER, E6_TOKEN, ...) "
                "or pass --host/--user/--token. Use --dry-run to test the "
                "workload pattern without an engine." % ", ".join(missing)
            )


@dataclass
class DatabricksConfig:
    host: str = ""          # adb-xxx.azuredatabricks.net / dbc-xxx.cloud.databricks.com
    http_path: str = ""     # /sql/1.0/warehouses/<id>
    token: str = ""
    catalog: Optional[str] = None
    schema: Optional[str] = None
    # Result caching is off by default: a cached result returns in milliseconds
    # without touching the warehouse, which would make a load test meaningless.
    use_cached_result: bool = False

    def session_configuration(self) -> dict:
        return {"use_cached_result": "true" if self.use_cached_result else "false"}

    def validate(self) -> None:
        missing = [
            name
            for name in ("host", "http_path", "token")
            if not getattr(self, name)
        ]
        if missing:
            raise SystemExit(
                "Missing Databricks credentials: %s\n"
                "Set them in .env / environment (DATABRICKS_HOST, "
                "DATABRICKS_HTTP_PATH, DATABRICKS_TOKEN, ...) or pass "
                "--dbx-host/--dbx-http-path/--dbx-token." % ", ".join(missing)
            )


@dataclass
class StarburstConfig:
    """Starburst Galaxy or Enterprise, both spoken to with the Trino client."""
    host: str = ""
    port: int = 443
    user: str = ""
    password: str = ""     # Galaxy token, or the account password on Enterprise
    jwt: str = ""          # used instead of password when set
    catalog: Optional[str] = None
    schema: Optional[str] = None
    role: Optional[str] = None
    secure: bool = True

    def validate(self) -> None:
        missing = [name for name in ("host", "user") if not getattr(self, name)]
        if not self.password and not self.jwt:
            missing.append("password or jwt")
        if missing:
            raise SystemExit(
                "Missing Starburst credentials: %s\n"
                "Set them in .env / environment (STARBURST_HOST, STARBURST_USER, "
                "STARBURST_PASSWORD or STARBURST_JWT, ...) or pass "
                "--sb-host/--sb-user/--sb-password." % ", ".join(missing)
            )


@dataclass
class SnowflakeConfig:
    """Snowflake, over the official Python connector."""
    account: str = ""               # orgname-account_name, or the legacy locator
    user: str = ""
    # Three ways in, tried in this order. Snowflake is retiring single-factor
    # password sign-in, so a password is the last resort rather than the
    # default: a programmatic access token or a key pair is what a benchmark
    # runner should be using.
    pat: str = ""                   # programmatic access token
    private_key_path: str = ""      # key-pair auth
    private_key_passphrase: str = ""
    password: str = ""
    warehouse: Optional[str] = None
    database: Optional[str] = None
    schema: Optional[str] = None
    role: Optional[str] = None
    # Snowflake serves a repeated query from its result cache in a few
    # milliseconds without waking the warehouse at all, which would hide the
    # very thing a load test is trying to measure. Off unless asked for.
    use_cached_result: bool = False

    def session_parameters(self) -> dict:
        return {"USE_CACHED_RESULT": "TRUE" if self.use_cached_result else "FALSE"}

    def _private_key_der(self) -> bytes:
        """Read the PEM key from disk as the DER bytes the connector wants."""
        from cryptography.hazmat.backends import default_backend  # noqa: PLC0415
        from cryptography.hazmat.primitives import serialization   # noqa: PLC0415

        with open(self.private_key_path, "rb") as handle:
            key = serialization.load_pem_private_key(
                handle.read(),
                password=(self.private_key_passphrase.encode()
                          if self.private_key_passphrase else None),
                backend=default_backend(),
            )
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def connect_kwargs(self) -> dict:
        """Connection arguments, shared by the driver and the metrics lookup."""
        kwargs = dict(
            account=self.account,
            user=self.user,
            warehouse=self.warehouse,
            database=self.database,
            schema=self.schema,
            role=self.role,
            session_parameters=self.session_parameters(),
        )
        if self.pat:
            # The connector reads a PAT from `token`, not `password`.
            kwargs["authenticator"] = "PROGRAMMATIC_ACCESS_TOKEN"
            kwargs["token"] = self.pat
        elif self.private_key_path:
            kwargs["private_key"] = self._private_key_der()
        else:
            kwargs["password"] = self.password
        return kwargs

    def auth_method(self) -> str:
        """Which credential is in play, for the connection banner."""
        if self.pat:
            return "pat"
        if self.private_key_path:
            return "key-pair"
        return "password"

    def validate(self) -> None:
        missing = [name for name in ("account", "user") if not getattr(self, name)]
        if not (self.pat or self.private_key_path or self.password):
            missing.append("token, private key or password")
        if missing:
            raise SystemExit(
                "Missing Snowflake credentials: %s\n"
                "Set them in .env / environment (SNOWFLAKE_ACCOUNT, "
                "SNOWFLAKE_USER, and one of SNOWFLAKE_PAT / "
                "SNOWFLAKE_PRIVATE_KEY_PATH / SNOWFLAKE_PASSWORD) or pass "
                "--sf-account/--sf-user/--sf-pat.\n"
                "Snowflake is retiring single-factor password sign-in, so "
                "prefer a programmatic access token or a key pair."
                % ", ".join(missing)
            )


@dataclass
class Query:
    index: int
    name: str
    sql: str


ENGINE_METRIC_FIELDS = ("engine_queue_ms", "engine_planning_ms",
                        "engine_exec_ms", "engine_total_ms", "engine_cached")


def _as_ms(value) -> Optional[float]:
    """Engine timings arrive as ints, strings, or not at all."""
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


@dataclass
class Result:
    seq: int
    cycle: int
    second: int
    query_index: int
    query_name: str
    scheduled: float          # offset from t0 the query was *meant* to fire
    submitted: float          # offset it was handed to the pool
    started: float            # offset a worker actually began executing
    finished: float
    status: str = "pending"   # ok | error | dropped
    rows: int = 0
    query_id: str = ""
    error: str = ""

    # What the engine says it spent on the query, in milliseconds, as opposed
    # to what the client observed. Filled only with --engine-metrics, and left
    # as None per-field where an engine does not report that particular number
    # -- the CSV writes an empty cell for None, so an unreported metric is
    # never read as a measured zero.
    engine_queue_ms: Optional[float] = None
    engine_planning_ms: Optional[float] = None
    engine_exec_ms: Optional[float] = None
    engine_total_ms: Optional[float] = None
    engine_cached: Optional[bool] = None

    @property
    def latency(self) -> float:
        return self.finished - self.started

    def apply_metrics(self, metrics: Optional[dict]) -> None:
        for name in ENGINE_METRIC_FIELDS:
            value = (metrics or {}).get(name)
            if value is not None:
                setattr(self, name, value)

    @property
    def lag(self) -> float:
        """How late the query started vs. when the pattern wanted it."""
        return self.started - self.scheduled


# --------------------------------------------------------------------------- #
# Input parsing
# --------------------------------------------------------------------------- #


def load_env_file(path: str) -> None:
    """Minimal .env loader. Existing environment variables win."""
    if not os.path.isfile(path):
        return
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip("'\"")
            os.environ.setdefault(key, value)


def parse_workload_csv(path: str) -> List[Tuple[int, int]]:
    """
    Parse the arrival pattern.

    Accepts two columns -- second, queries -- with or without a header, comma or
    whitespace separated. Duplicate seconds are summed; gaps in the second
    column are honoured as idle seconds.
    """
    rows: List[Tuple[int, int]] = []
    with open(path, "r", encoding="utf-8-sig", newline="") as fh:
        text = fh.read()

    # Sniff the separator: fall back to whitespace splitting for "1   10" files.
    use_csv = "," in text.splitlines()[0] if text.strip() else True
    reader: Iterable[Sequence[str]]
    if use_csv:
        reader = list(csv.reader(text.splitlines()))
    else:
        reader = [line.split() for line in text.splitlines()]

    for lineno, row in enumerate(reader, start=1):
        cells = [c.strip() for c in row if c is not None and c.strip() != ""]
        if len(cells) < 2 or cells[0].startswith("#"):
            continue
        try:
            second = int(float(cells[0]))
            count = int(float(cells[1]))
        except ValueError:
            if lineno == 1:
                continue  # header row
            raise SystemExit(
                "%s:%d: cannot parse '%s' as (second, queries)"
                % (path, lineno, ",".join(cells))
            )
        if count < 0:
            raise SystemExit("%s:%d: query count cannot be negative" % (path, lineno))
        rows.append((second, count))

    if not rows:
        raise SystemExit("%s: no usable (second, queries) rows found" % path)

    merged: dict = {}
    for second, count in rows:
        merged[second] = merged.get(second, 0) + count
    return sorted(merged.items())


def _alias_and_query_columns(header: Sequence[str]) -> Optional[Tuple[int, int]]:
    """Locate the alias/query columns in a header row, or None if it isn't one."""
    names = [c.strip().lower().replace(" ", "_") for c in header]
    alias_col = next(
        (i for i, c in enumerate(names) if c in ("query_alias", "alias", "name",
                                                 "query_name", "query_hash",
                                                 "hash", "query_id", "id")),
        None,
    )
    query_col = next(
        (i for i, c in enumerate(names) if c in ("query", "sql", "query_text",
                                                 "query_sql")),
        None,
    )
    if alias_col is None or query_col is None or alias_col == query_col:
        return None
    return alias_col, query_col


def load_queries(path: str) -> List[Query]:
    """
    Load the query pool from a CSV with `query_alias` and `query` columns.

    The header names the columns, so their order doesn't matter and extra
    columns are ignored. A file with no recognisable header is read positionally
    as (alias, query). Multi-line SQL is supported as long as the cell is quoted,
    which is what any CSV writer does by default.

    Tab-separated files are detected and read too, since SQL pasted out of a
    spreadsheet arrives that way and is full of unquoted commas.
    """
    with open(path, "r", encoding="utf-8-sig", newline="") as fh:
        text = fh.read()

    first = text.splitlines()[0] if text.strip() else ""
    delimiter = "\t" if first.count("\t") >= 1 and first.count("\t") >= first.count(",") else ","
    rows = [
        row
        for row in csv.reader(io.StringIO(text), delimiter=delimiter)
        if any(c.strip() for c in row)
    ]

    if not rows:
        raise SystemExit("%s: file is empty" % path)

    columns = _alias_and_query_columns(rows[0])
    if columns is not None:
        alias_col, query_col = columns
        rows = rows[1:]
    else:
        alias_col, query_col = 0, 1

    queries: List[Query] = []
    for lineno, row in enumerate(rows, start=2 if columns else 1):
        if len(row) <= max(alias_col, query_col):
            raise SystemExit(
                "%s:%d: expected at least %d columns (query_alias, query), got %d"
                % (path, lineno, max(alias_col, query_col) + 1, len(row))
            )
        sql = row[query_col].strip().rstrip(";").strip()
        if not sql:
            continue
        idx = len(queries)
        alias = row[alias_col].strip()[:60]
        queries.append(Query(index=idx, name=alias or "q%d" % idx, sql=sql))

    if not queries:
        raise SystemExit("%s: no queries found" % path)
    return queries


# --------------------------------------------------------------------------- #
# Engines
# --------------------------------------------------------------------------- #


class DryRunEngine:
    """Simulates an engine so the arrival pattern can be verified offline."""

    name = "dry-run"

    def __init__(self, min_ms: int = 50, max_ms: int = 400) -> None:
        self._min_ms, self._max_ms = min_ms, max_ms
        self._rand = random.Random(7)
        self._lock = threading.Lock()

    def warmup(self, count: int) -> None:  # pragma: no cover - nothing to warm
        pass

    def cancel_all(self) -> int:  # pragma: no cover - nothing to cancel
        return 0

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        with self._lock:
            delay = self._rand.uniform(self._min_ms, self._max_ms) / 1000.0
        time.sleep(delay)
        return {"rows": self._rand.randint(0, 1000), "query_id": "dry-%d" % query.index}

    def close(self) -> None:
        pass


class PooledEngine:
    """
    Shared connection-pool machinery for the real engine drivers.

    Connections are borrowed per query and returned afterwards, so measured
    latency is query time rather than connection setup, and the pool can be
    filled in advance with --prewarm. A connection that raises is closed and
    dropped from the pool instead of being handed to the next query.

    Subclasses supply _connect() and run().
    """

    name = "pooled"

    def __init__(self, max_connections: int) -> None:
        import queue  # noqa: PLC0415 - local to keep the module import list small

        self._queue_mod = queue
        self._max = max(1, max_connections)
        self._pool = queue.LifoQueue()
        self._created = 0
        self._lock = threading.Lock()
        self._closed = False
        self._active: set = set()   # cursors currently executing a query

    def _connect(self):
        """Return a (connection, cursor) pair ready to execute queries."""
        raise NotImplementedError

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        raise NotImplementedError

    def _new_handle(self):
        """Create a connection, honouring the pool ceiling."""
        with self._lock:
            if self._created >= self._max:
                return None
            self._created += 1
        try:
            return self._connect()
        except BaseException:
            with self._lock:
                self._created -= 1
            raise

    def _acquire(self):
        while True:
            try:
                return self._pool.get_nowait()
            except self._queue_mod.Empty:
                pass
            handle = self._new_handle()
            if handle is not None:
                return handle
            # At the ceiling: wait for a query to hand one back. The timeout
            # re-checks the ceiling in case a broken connection freed a slot.
            try:
                return self._pool.get(timeout=0.25)
            except self._queue_mod.Empty:
                continue

    def _release(self, handle, healthy: bool) -> None:
        if healthy and not self._closed:
            self._pool.put(handle)
            return
        conn, _ = handle
        with self._lock:
            self._created -= 1
        try:
            conn.close()
        except Exception:
            pass

    def warmup(self, count: int) -> None:
        """Fill the pool with `count` connections so the first second isn't skewed."""
        count = min(count, self._max)
        if count <= 0:
            return
        errors: List[BaseException] = []

        def _open():
            try:
                handle = self._new_handle()
                if handle is not None:
                    self._pool.put(handle)
            except BaseException as exc:  # noqa: BLE001 - re-raised to caller
                errors.append(exc)

        threads = [threading.Thread(target=_open, daemon=True) for _ in range(count)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=180)
        if errors:
            raise errors[0]

    @staticmethod
    def _cancel(cursor) -> None:
        try:
            cursor.cancel()
        except Exception:
            pass

    def _begin(self, cursor) -> None:
        with self._lock:
            self._active.add(cursor)

    def _end(self, cursor) -> None:
        with self._lock:
            self._active.discard(cursor)

    def cancel_all(self) -> int:
        """
        Ask the engine to cancel every query currently executing.

        Used when a run is abandoned, so the engine is told to stop working
        rather than being left to finish queries nobody is waiting for.
        """
        with self._lock:
            cursors = list(self._active)
        for cursor in cursors:
            self._cancel(cursor)
        return len(cursors)

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                conn, _ = self._pool.get_nowait()
            except self._queue_mod.Empty:
                return
            try:
                conn.close()
            except Exception:
                pass


class E6DataEngine(PooledEngine):
    """e6data driver."""

    name = "e6data"

    def __init__(self, config: EngineConfig, max_connections: int,
                 collect_metrics: bool = False) -> None:
        super().__init__(max_connections)

        from e6data_python_connector import Connection  # noqa: PLC0415

        self._Connection = Connection
        self._cfg = config
        self._collect_metrics = collect_metrics

    @staticmethod
    def _metrics(cursor) -> Optional[dict]:
        """
        Ask the engine what it spent on the query this cursor just ran.

        explain_analyse() is a second round trip, so the caller stops the
        latency clock before calling it, and it has to happen before the
        cursor is cleared -- the planner state it reads is gone afterwards.
        Anything it raises is swallowed: a missing metric is not a reason to
        fail a query that actually ran.
        """
        try:
            response = cursor.explain_analyse() or {}
        except Exception:  # noqa: BLE001 - metrics are best-effort
            return None
        planner = {}
        raw = response.get("planner")
        if raw:
            try:
                planner = json.loads(raw)
            except (TypeError, ValueError):
                planner = {}
        if not isinstance(planner, dict):
            planner = {}
        # The planner's executionQueueingTime is the one that participates
        # in the breakdown below; the response's own queuing_time measures a
        # different wait and reads 0 on a cluster that is not queueing.
        queue = _as_ms(planner.get("executionQueueingTime"))
        if queue is None:
            queue = _as_ms(response.get("queuing_time"))
        planning = _as_ms(response.get("parsing_time"))
        if planning is None:
            planning = _as_ms(planner.get("parsingTime"))
        cached = response.get("is_cached")
        # Despite the name, total_query_time is the execution slice alone: it
        # comes back smaller than parsingTime on a query that plans slowly and
        # runs fast, so it cannot be the total. The engine's own end-to-end
        # number is totalClientQueryTime, and the three add up to it bar a
        # fixed ~250ms of polling granularity.
        return {
            "engine_queue_ms": queue,
            "engine_planning_ms": planning,
            "engine_exec_ms": _as_ms(planner.get("total_query_time")),
            "engine_total_ms": _as_ms(planner.get("totalClientQueryTime")),
            "engine_cached": bool(cached) if cached is not None else None,
        }

    def _connect(self):
        cfg = self._cfg
        conn = self._Connection(
            host=cfg.host,
            port=cfg.port,
            username=cfg.username,
            password=cfg.password,
            catalog=cfg.catalog,
            database=cfg.database,
            cluster_name=cfg.cluster_name,
            secure=cfg.secure,
            auto_resume=cfg.auto_resume,
        )
        cursor = conn.cursor(catalog_name=cfg.catalog, db_name=cfg.database)
        # The driver authenticates lazily: the gRPC channel and session are
        # otherwise built inside the first query, whose latency then includes
        # the setup. Touching the property does that work here instead.
        conn.get_session_id
        return conn, cursor

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        conn, cursor = handle = self._acquire()
        # Borrowing (and possibly opening) a connection is not query time: the
        # clock the runner records starts here, after the pool has handed one
        # over. Without this an unwarmed pool charges connection setup to the
        # first queries' latency.
        exec_started = time.monotonic()
        watchdog = None
        if timeout:
            watchdog = threading.Timer(timeout, self._cancel, args=(cursor,))
            watchdog.daemon = True
            watchdog.start()
        healthy = False
        self._begin(cursor)
        try:
            query_id = cursor.execute(query.sql)
            rows = 0
            if fetch == "all":
                # fetchall_buffer() yields batches of rows, not individual rows.
                rows = sum(len(batch) for batch in cursor.fetchall_buffer())
            elif fetch == "one":
                cursor.fetchone()
                rows = 1
            try:
                rows = rows or int(cursor.rowcount or 0)
            except Exception:
                pass
            healthy = True
            # The latency clock stops here, before the metrics round trip, so
            # asking for the split does not inflate the number it splits.
            exec_finished = time.monotonic()
            return {"rows": max(rows, 0), "query_id": str(query_id or ""),
                    "exec_started": exec_started, "exec_finished": exec_finished,
                    "metrics": self._metrics(cursor) if self._collect_metrics
                    else None}
        finally:
            self._end(cursor)
            if watchdog is not None:
                watchdog.cancel()
            if healthy:
                try:
                    cursor.clear()
                except Exception:
                    healthy = False
            self._release(handle, healthy)


class DatabricksEngine(PooledEngine):
    """
    Databricks SQL warehouse driver.

    Rows are drained with fetchmany() rather than fetchall() so a large result
    set is counted without being materialised in memory all at once.
    """

    name = "databricks"

    def __init__(self, config: "DatabricksConfig", max_connections: int,
                 arraysize: int = 10000) -> None:
        super().__init__(max_connections)

        from databricks import sql  # noqa: PLC0415

        self._sql = sql
        self._cfg = config
        self._arraysize = arraysize

    def _connect(self):
        cfg = self._cfg
        conn = self._sql.connect(
            server_hostname=cfg.host,
            http_path=cfg.http_path,
            access_token=cfg.token,
            catalog=cfg.catalog,
            schema=cfg.schema,
            session_configuration=cfg.session_configuration(),
        )
        return conn, conn.cursor()

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        conn, cursor = handle = self._acquire()
        exec_started = time.monotonic()   # see the note in E6DataEngine.run
        watchdog = None
        if timeout:
            watchdog = threading.Timer(timeout, self._cancel, args=(cursor,))
            watchdog.daemon = True
            watchdog.start()
        healthy = False
        self._begin(cursor)
        try:
            cursor.execute(query.sql)
            rows = 0
            if fetch == "all":
                while True:
                    batch = cursor.fetchmany(self._arraysize)
                    if not batch:
                        break
                    rows += len(batch)
            elif fetch == "one":
                cursor.fetchone()
                rows = 1
            healthy = True
            return {"rows": rows, "query_id": str(getattr(cursor, "query_id", "") or ""),
                    "exec_started": exec_started}
        finally:
            self._end(cursor)
            if watchdog is not None:
                watchdog.cancel()
            self._release(handle, healthy)


class StarburstEngine(PooledEngine):
    """
    Starburst (Galaxy or Enterprise) over the Trino client.

    Unlike the other two drivers this one gets some of its metrics for free:
    the client protocol carries the coordinator's running stats on every
    response, so queue and elapsed time are already in hand when the query
    finishes. Planning is not in that payload and needs the coordinator's
    query-info endpoint, which is why it is filled in after the run.
    """

    name = "starburst"

    def __init__(self, config: StarburstConfig, max_connections: int,
                 collect_metrics: bool = False) -> None:
        super().__init__(max_connections)

        from trino import dbapi  # noqa: PLC0415
        from trino import auth as trino_auth  # noqa: PLC0415

        self._dbapi = dbapi
        self._auth_mod = trino_auth
        self._cfg = config
        self._collect_metrics = collect_metrics

    def _auth(self):
        cfg = self._cfg
        if cfg.jwt:
            return self._auth_mod.JWTAuthentication(cfg.jwt)
        return self._auth_mod.BasicAuthentication(cfg.user, cfg.password)

    def _connect(self):
        cfg = self._cfg
        kwargs = dict(
            host=cfg.host,
            port=cfg.port,
            user=cfg.user,
            catalog=cfg.catalog,
            schema=cfg.schema,
            http_scheme="https" if cfg.secure else "http",
        )
        if cfg.secure:
            kwargs["auth"] = self._auth()
        if cfg.role:
            # Galaxy scopes privileges by role; Trino spells it system=ROLE{n}.
            kwargs["roles"] = {"system": "ROLE{%s}" % cfg.role}
        conn = self._dbapi.Connection(**kwargs)
        return conn, conn.cursor()

    @staticmethod
    def _metrics(cursor) -> Optional[dict]:
        """
        Read the coordinator stats the client already holds.

        These ride along with the query responses, so unlike the e6data path
        this costs no extra round trip. Planning is absent from the client
        protocol and is filled in later from the query-info endpoint.
        """
        stats = getattr(cursor, "stats", None) or {}
        if not stats:
            return None
        return {
            "engine_queue_ms": _as_ms(stats.get("queuedTimeMillis")),
            "engine_planning_ms": None,
            "engine_exec_ms": None,
            "engine_total_ms": _as_ms(stats.get("elapsedTimeMillis")),
            "engine_cached": None,
        }

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        conn, cursor = handle = self._acquire()
        exec_started = time.monotonic()   # see the note in E6DataEngine.run
        watchdog = None
        if timeout:
            watchdog = threading.Timer(timeout, self._cancel, args=(cursor,))
            watchdog.daemon = True
            watchdog.start()
        healthy = False
        self._begin(cursor)
        try:
            cursor.execute(query.sql)
            rows = 0
            if fetch == "all":
                while True:
                    batch = cursor.fetchmany(10000)
                    if not batch:
                        break
                    rows += len(batch)
            elif fetch == "one":
                cursor.fetchone()
                rows = 1
            healthy = True
            exec_finished = time.monotonic()
            return {"rows": rows, "query_id": str(cursor.query_id or ""),
                    "exec_started": exec_started, "exec_finished": exec_finished,
                    "metrics": self._metrics(cursor) if self._collect_metrics
                    else None}
        finally:
            self._end(cursor)
            if watchdog is not None:
                watchdog.cancel()
            self._release(handle, healthy)


class SnowflakeEngine(PooledEngine):
    """
    Snowflake driver.

    Like Databricks, the connector hands back no server-side timings with the
    result -- they surface in the account's query history a moment later, so
    they are collected once the run is over and never sit on the measured path.
    Rows are drained with fetchmany() so a large result set is counted without
    being materialised all at once.
    """

    name = "snowflake"

    def __init__(self, config: "SnowflakeConfig", max_connections: int,
                 arraysize: int = 10000) -> None:
        super().__init__(max_connections)

        try:
            import snowflake.connector  # noqa: PLC0415
        except ImportError as exc:
            # Optional dependency: only this engine needs it, so the runner
            # installs fine without it and says so plainly when asked for it.
            raise SystemExit(
                "--engine snowflake needs the Snowflake connector: %s\n"
                "Install it with: pip install snowflake-connector-python" % exc
            )

        self._connector = snowflake.connector
        self._cfg = config
        self._arraysize = arraysize

    def _connect(self):
        conn = self._connector.connect(**self._cfg.connect_kwargs())
        return conn, conn.cursor()

    def run(self, query: Query, fetch: str, timeout: Optional[float]):
        conn, cursor = handle = self._acquire()
        exec_started = time.monotonic()   # see the note in E6DataEngine.run
        watchdog = None
        if timeout:
            watchdog = threading.Timer(timeout, self._cancel, args=(cursor,))
            watchdog.daemon = True
            watchdog.start()
        healthy = False
        self._begin(cursor)
        try:
            cursor.execute(query.sql)
            rows = 0
            if fetch == "all":
                while True:
                    batch = cursor.fetchmany(self._arraysize)
                    if not batch:
                        break
                    rows += len(batch)
            elif fetch == "one":
                cursor.fetchone()
                rows = 1
            healthy = True
            # The connector spells the server-side query id sfqid.
            return {"rows": rows, "query_id": str(getattr(cursor, "sfqid", "") or ""),
                    "exec_started": exec_started}
        finally:
            self._end(cursor)
            if watchdog is not None:
                watchdog.cancel()
            self._release(handle, healthy)


# --------------------------------------------------------------------------- #
# Starburst engine-side metrics (post-run)
# --------------------------------------------------------------------------- #

# The client protocol gives queue and elapsed time for free during the run.
# Planning and execution are only in the coordinator's query-info document, so
# they are fetched afterwards, one request per query, keeping the extra calls
# off the measured path.

_SB_INFO_PATH = "/v1/query/%s"
_SB_HTTP_TIMEOUT = 30.0
_TRINO_UNITS = (("ms", 1.0), ("us", 0.001), ("ns", 1e-6),
                ("s", 1000.0), ("m", 60000.0), ("h", 3600000.0), ("d", 86400000.0))


def _trino_ms(text) -> Optional[float]:
    """
    Parse a Trino duration -- '4.20ms', '1.23s', '2.00m' -- into milliseconds.

    Suffixes are checked longest-first: 'ms' has to win over 'm', or every
    millisecond reading comes back sixty thousand times too large.
    """
    if text is None:
        return None
    if isinstance(text, (int, float)):
        return float(text)
    raw = str(text).strip()
    if not raw:
        return None
    for suffix, scale in sorted(_TRINO_UNITS, key=lambda kv: -len(kv[0])):
        if raw.endswith(suffix):
            try:
                return float(raw[:-len(suffix)]) * scale
            except ValueError:
                return None
    try:
        return float(raw)
    except ValueError:
        return None


def _sb_metrics(info: dict) -> dict:
    stats = info.get("queryStats") or {}
    # Trino splits the planning phase in two: analysis (parse, resolve, check)
    # and planning (optimise). Neither alone is what the other engines call
    # planning, so the column carries their sum.
    analysis = _trino_ms(stats.get("analysisTime"))
    planning = _trino_ms(stats.get("planningTime"))
    parts = [v for v in (analysis, planning) if v is not None]
    return {
        "engine_queue_ms": _trino_ms(stats.get("queuedTime")),
        "engine_planning_ms": sum(parts) if parts else None,
        "engine_exec_ms": _trino_ms(stats.get("executionTime")),
        "engine_total_ms": _trino_ms(stats.get("elapsedTime")),
        "engine_cached": None,
    }


def fetch_starburst_metrics(config: StarburstConfig, results: List[Result],
                            attempts: int = 2,
                            wait: float = 2.0) -> Tuple[int, int, str]:
    """
    Fill in planning and execution from the coordinator's query-info endpoint.

    Same contract as the Databricks lookup: best effort, never fatal.
    """
    try:
        import requests  # noqa: PLC0415
    except ImportError:
        return 0, 0, "the requests package is not installed"

    wanted = {r.query_id: r for r in results if r.query_id and r.status == "ok"}
    if not wanted:
        return 0, 0, "the driver reported no query ids"

    scheme = "https" if config.secure else "http"
    base = "%s://%s:%d" % (scheme, config.host, config.port)
    headers = {}
    auth = None
    if config.jwt:
        headers["Authorization"] = "Bearer %s" % config.jwt
    elif config.password:
        auth = (config.user, config.password)

    pending = list(wanted)
    filled = 0
    problem = ""
    for attempt in range(max(1, attempts)):
        if not pending:
            break
        if attempt:
            time.sleep(wait)
        missing: List[str] = []
        for query_id in pending:
            try:
                response = requests.get(base + (_SB_INFO_PATH % query_id),
                                        headers=headers, auth=auth,
                                        timeout=_SB_HTTP_TIMEOUT)
                if response.status_code == 404:
                    # Finished queries age out of the coordinator's memory.
                    missing.append(query_id)
                    continue
                response.raise_for_status()
                wanted[query_id].apply_metrics(_sb_metrics(response.json() or {}))
                filled += 1
            except Exception as exc:  # noqa: BLE001 - reported, never raised
                problem = ("%s: %s" % (type(exc).__name__, exc)).replace("\n", " ")[:200]
                missing.append(query_id)
        pending = missing
    if pending and not problem:
        problem = ("%d quer%s no longer held by the coordinator"
                   % (len(pending), "y has" if len(pending) == 1 else "ies have"))
    return filled, len(wanted), problem


# --------------------------------------------------------------------------- #
# Databricks engine-side metrics (post-run)
# --------------------------------------------------------------------------- #

# Unlike e6data, the Databricks driver hands back no server-side timings with
# the result -- they live in the workspace query history, which is only
# queryable after the fact and by statement id. So the split is collected once
# the run is over instead of per query, which also keeps the extra HTTP calls
# off the measured path entirely.

_DBX_HISTORY_PATH = "/api/2.0/sql/history/queries"
_DBX_BATCH = 100          # statement ids per history request
_DBX_HTTP_TIMEOUT = 30.0


def _dbx_queue_ms(metrics: dict, info: dict) -> Optional[float]:
    """
    How long the statement sat in a warehouse queue before compiling.

    Databricks reports this as epoch stamps rather than a duration. The window
    ends at queue_end_time_ms -- not at query_compilation_start_timestamp,
    which can be several hundred ms later and would count warehouse setup as
    queueing. It starts at whichever queue the statement entered, falling back
    to the start of the query for one that was never parked in a named queue
    but still shows a queue end.

    Measured this way the parts reconcile: queue + compilation + execution
    lands within ~20ms of total_time_ms, on both a cold provisioning query and
    a warm one.
    """
    ended = _as_ms(metrics.get("queue_end_time_ms"))
    if ended is None:
        return None
    started = None
    for key in ("provisioning_queue_start_timestamp",
                "overloading_queue_start_timestamp"):
        stamp = _as_ms(metrics.get(key))
        if stamp and (started is None or stamp < started):
            started = stamp
    if started is None:
        started = _as_ms(info.get("query_start_time_ms"))
    if started is None or ended < started:
        return None
    return ended - started


def _dbx_metrics(info: dict) -> dict:
    metrics = info.get("metrics") or {}
    cached = metrics.get("result_from_cache")
    return {
        "engine_queue_ms": _dbx_queue_ms(metrics, info),
        "engine_planning_ms": _as_ms(metrics.get("compilation_time_ms")),
        "engine_exec_ms": _as_ms(metrics.get("execution_time_ms")),
        "engine_total_ms": _as_ms(metrics.get("total_time_ms")),
        "engine_cached": bool(cached) if cached is not None else None,
    }


def _dbx_history_batch(requests, url: str, headers: dict,
                       statement_ids: Sequence[str]) -> dict:
    """Return {query_id: query_info} for the given statement ids."""
    found: dict = {}
    params = [("include_metrics", "true"),
              ("max_results", str(min(len(statement_ids), 999)))]
    params += [("filter_by.statement_ids", sid) for sid in statement_ids]
    token = None
    while True:
        page = list(params)
        if token:
            page.append(("page_token", token))
        response = requests.get(url, headers=headers, params=page,
                                timeout=_DBX_HTTP_TIMEOUT)
        response.raise_for_status()
        payload = response.json() or {}
        for info in payload.get("res") or []:
            query_id = info.get("query_id")
            if query_id:
                found[query_id] = info
        token = payload.get("next_page_token") if payload.get("has_next_page") else None
        if not token:
            return found


def fetch_databricks_metrics(config: DatabricksConfig, results: List[Result],
                             attempts: int = 3,
                             wait: float = 3.0) -> Tuple[int, int, str]:
    """
    Fill in engine-side timings from the workspace query history.

    Returns (filled, wanted, problem). Nothing here can fail the run: the
    queries have already been measured, and a history lookup that does not
    work just leaves those columns empty.
    """
    try:
        import requests  # noqa: PLC0415 - only needed for this one lookup
    except ImportError:
        return 0, 0, "the requests package is not installed"

    wanted = {r.query_id: r for r in results if r.query_id and r.status == "ok"}
    if not wanted:
        return 0, 0, ("the driver reported no query ids -- a 3.x or newer "
                      "databricks-sql-connector exposes cursor.query_id")

    url = "https://%s%s" % (config.host, _DBX_HISTORY_PATH)
    headers = {"Authorization": "Bearer %s" % config.token}
    pending = list(wanted)
    filled = 0
    problem = ""
    for attempt in range(max(1, attempts)):
        if not pending:
            break
        if attempt:
            # The history service is eventually consistent: a query that has
            # only just finished can take a few seconds to show up there.
            time.sleep(wait)
        missing: List[str] = []
        for start in range(0, len(pending), _DBX_BATCH):
            batch = pending[start:start + _DBX_BATCH]
            try:
                found = _dbx_history_batch(requests, url, headers, batch)
            except Exception as exc:  # noqa: BLE001 - reported, never raised
                problem = ("%s: %s" % (type(exc).__name__, exc)).replace("\n", " ")[:200]
                missing.extend(batch)
                continue
            for query_id in batch:
                info = found.get(query_id)
                if info is None:
                    missing.append(query_id)
                    continue
                wanted[query_id].apply_metrics(_dbx_metrics(info))
                filled += 1
        pending = missing
    if pending and not problem:
        problem = "%d quer%s missing from the query history" % (
            len(pending), "y" if len(pending) == 1 else "ies")
    return filled, len(wanted), problem


# --------------------------------------------------------------------------- #
# Snowflake engine-side metrics (post-run)
# --------------------------------------------------------------------------- #

# Snowflake keeps its per-query timings in the account's query history rather
# than returning them with the result, so like Databricks they are collected
# once the run is over. The lookup goes through INFORMATION_SCHEMA.QUERY_HISTORY,
# which is current within seconds; ACCOUNT_USAGE.QUERY_HISTORY carries the same
# columns but can lag by 45 minutes, which is no use at the end of a run.

_SF_HISTORY_LIMIT = 10000     # the table function's own ceiling
_SF_MAX_PAGES = 20            # backstop: 200k queries of history is plenty

_SF_HISTORY_COLUMNS = (
    "QUERY_ID, END_TIME, QUEUED_OVERLOAD_TIME, QUEUED_PROVISIONING_TIME, "
    "QUEUED_REPAIR_TIME, COMPILATION_TIME, EXECUTION_TIME, TOTAL_ELAPSED_TIME"
)

# No WHERE on query id: RESULT_LIMIT caps the table function *before* any
# filter is applied, so filtering in SQL would silently drop rows on a long
# run. The window is walked backwards instead and matched client-side.
_SF_HISTORY_SQL = (
    "SELECT %s FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY("
    "RESULT_LIMIT => %d))" % (_SF_HISTORY_COLUMNS, _SF_HISTORY_LIMIT)
)
_SF_HISTORY_SQL_BEFORE = (
    "SELECT %s FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY("
    "END_TIME_RANGE_END => %%s, RESULT_LIMIT => %d))"
    % (_SF_HISTORY_COLUMNS, _SF_HISTORY_LIMIT)
)


def _sf_metrics(row: dict) -> dict:
    """
    Map one query-history row onto the shared metric fields.

    Snowflake reports queueing as three separate waits -- provisioning a
    warehouse, an overloaded warehouse, and repair -- and they are summed,
    since from the query's side all three are time spent not running. A wait
    that never happened comes back NULL, so the sum skips None rather than
    reading it as a measured zero.
    """
    queued = [_as_ms(row.get(name)) for name in ("QUEUED_PROVISIONING_TIME",
                                                 "QUEUED_OVERLOAD_TIME",
                                                 "QUEUED_REPAIR_TIME")]
    reported = [value for value in queued if value is not None]
    return {
        "engine_queue_ms": sum(reported) if reported else None,
        "engine_planning_ms": _as_ms(row.get("COMPILATION_TIME")),
        "engine_exec_ms": _as_ms(row.get("EXECUTION_TIME")),
        "engine_total_ms": _as_ms(row.get("TOTAL_ELAPSED_TIME")),
        # The query history carries no result-cache flag -- a hit shows up only
        # indirectly, and every indirect signal also fires on an ordinary
        # metadata-only query. Nothing honest can go here, so the column stays
        # empty; use --sf-use-cached-result to control the behaviour instead of
        # trying to infer it afterwards.
        "engine_cached": None,
    }


def _sf_history_page(cursor, before) -> list:
    """One page of query history, newest first, as dicts keyed by column name."""
    if before is None:
        cursor.execute(_SF_HISTORY_SQL)
    else:
        cursor.execute(_SF_HISTORY_SQL_BEFORE, (before,))
    names = [d[0].upper() for d in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _sf_history_rows(conn, query_ids: Sequence[str]) -> dict:
    """
    Return {query_id: row} for the ids that are still in the history.

    Pages backwards from the newest query until every id is accounted for, the
    history runs out, or the page backstop trips.
    """
    outstanding = set(query_ids)
    found: dict = {}
    before = None
    cursor = conn.cursor()
    try:
        for _ in range(_SF_MAX_PAGES):
            if not outstanding:
                break
            page = _sf_history_page(cursor, before)
            if not page:
                break
            for row in page:
                query_id = row.get("QUERY_ID")
                if query_id in outstanding:
                    outstanding.discard(query_id)
                    found[query_id] = row
            if len(page) < _SF_HISTORY_LIMIT:
                break   # that was the end of the history, not a full page
            oldest = min((row.get("END_TIME") for row in page
                          if row.get("END_TIME") is not None), default=None)
            if oldest is None or oldest == before:
                break   # cannot advance the window; stop rather than spin
            before = oldest
    finally:
        try:
            cursor.close()
        except Exception:
            pass
    return found


def fetch_snowflake_metrics(config: SnowflakeConfig, results: List[Result],
                            attempts: int = 3, wait: float = 3.0,
                            connect=None) -> Tuple[int, int, str]:
    """
    Fill in engine-side timings from INFORMATION_SCHEMA.QUERY_HISTORY.

    Returns (filled, wanted, problem), on the same contract as the other two
    lookups: best effort, never fatal. The queries have already been measured,
    so a history lookup that does not work just leaves those columns empty.
    """
    wanted = {r.query_id: r for r in results if r.query_id and r.status == "ok"}
    if not wanted:
        return 0, 0, "the driver reported no query ids"

    if connect is None:
        try:
            import snowflake.connector  # noqa: PLC0415
        except ImportError:
            return 0, 0, "the snowflake-connector-python package is not installed"
        connect = snowflake.connector.connect

    filled = 0
    problem = ""
    pending = list(wanted)
    conn = None
    try:
        conn = connect(**config.connect_kwargs())
        for attempt in range(max(1, attempts)):
            if not pending:
                break
            if attempt:
                # The history view is current within seconds rather than
                # instantly: a query that has only just finished can miss the
                # first look.
                time.sleep(wait)
            found = _sf_history_rows(conn, pending)
            missing: List[str] = []
            for query_id in pending:
                row = found.get(query_id)
                if row is None:
                    missing.append(query_id)
                    continue
                wanted[query_id].apply_metrics(_sf_metrics(row))
                filled += 1
            pending = missing
    except Exception as exc:  # noqa: BLE001 - reported, never raised
        problem = ("%s: %s" % (type(exc).__name__, exc)).replace("\n", " ")[:200]
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    if pending and not problem:
        problem = "%d quer%s missing from the query history" % (
            len(pending), "y" if len(pending) == 1 else "ies")
    return filled, len(wanted), problem


# --------------------------------------------------------------------------- #
# Runner
# --------------------------------------------------------------------------- #


@dataclass
class Stats:
    submitted: int = 0        # handed to the pool by the scheduler, on pattern
    started: int = 0          # a worker actually began executing
    completed: int = 0
    failed: int = 0
    dropped: int = 0
    inflight: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


_DURATION_UNITS = {"s": 1, "m": 60, "h": 3600}


def parse_duration(text: str) -> float:
    """Parse a run length: '300' (seconds), '90s', '5m', '1h30m'."""
    raw = str(text).strip().lower()
    if not raw:
        raise argparse.ArgumentTypeError(
            "empty duration; use 300, 90s, 5m or 1h30m"
        )
    try:
        seconds = float(raw)  # a bare number is seconds
    except ValueError:
        seconds, digits = 0.0, ""
        for ch in raw:
            if ch.isdigit() or ch == ".":
                digits += ch
                continue
            if ch not in _DURATION_UNITS or not digits:
                raise argparse.ArgumentTypeError(
                    "cannot parse '%s' as a duration; use 300, 90s, 5m or 1h30m"
                    % text
                )
            seconds += float(digits) * _DURATION_UNITS[ch]
            digits = ""
        if digits:
            raise argparse.ArgumentTypeError(
                "'%s' ends in a number with no unit; use s, m or h" % text
            )
    if seconds < 0:
        raise argparse.ArgumentTypeError("duration cannot be negative")
    return seconds


def format_duration(seconds: float) -> str:
    if seconds >= 3600:
        return "%gh%02dm" % (seconds // 3600, (seconds % 3600) // 60)
    if seconds >= 60:
        return "%gm%02ds" % (seconds // 60, seconds % 60)
    return "%gs" % seconds


def _clock(ts: Optional[float] = None) -> str:
    """Local wall-clock stamp, for correlating a run with engine-side history."""
    return time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(ts))


class WorkloadRunner:
    def __init__(self, engine, queries: List[Query], timeline, args) -> None:
        self.engine = engine
        self.queries = queries
        self.timeline = timeline
        self.args = args
        self.results: List[Result] = []
        self.stats = Stats()
        self._results_lock = threading.Lock()
        self._stop = threading.Event()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._fired = 0  # only touched by the scheduler thread
        self._rand = random.Random(args.seed)
        self.t0 = 0.0
        # Kept for the per-second log, so each tick can show what the pattern
        # asked for next to what actually happened. None in sequential mode,
        # where there is no arrival pattern to compare against.
        if timeline:
            self._base_second = timeline[0][0]
            self._cycle_len = timeline[-1][0] - timeline[0][0] + 1
            self._timeline_map = dict(timeline)
        else:
            self._base_second = 0
            self._cycle_len = 1
            self._timeline_map = {}
        self._log_fh = None
        self._wall_start: Optional[float] = None
        self._futures: List = []
        self.abandoned = 0
        self._issued = 0                      # closed-loop: queries handed out
        self._issue_lock = threading.Lock()
        # Set by the second Ctrl-C: give up on the drain immediately.
        self._stop_hard = threading.Event()

    # -- scheduling --------------------------------------------------------- #

    def _arrival_offsets(self, count: int) -> List[float]:
        """Sub-second offsets at which the `count` queries of a second fire."""
        if count <= 0:
            return []
        mode = self.args.arrival
        if mode == "burst":
            return [0.0] * count
        if mode == "poisson":
            offsets, clock = [], 0.0
            for _ in range(count):
                clock += self._rand.expovariate(count)
                if clock >= 1.0:
                    break
                offsets.append(clock)
            # Keep the count exact: any tail that overflowed the second is
            # spread over the remainder rather than dropped.
            while len(offsets) < count:
                offsets.append(self._rand.uniform(0.0, 1.0))
            return sorted(offsets)
        return [i / count for i in range(count)]  # even

    def _out_of_time(self) -> bool:
        """
        True once --duration has elapsed.

        The deadline gates the *start* of a query: whatever is already running
        is left to finish, so the last measurement is a whole query rather than
        a truncated one.
        """
        if not self.args.duration:
            return False
        return (time.monotonic() - self.t0) >= self.args.duration

    def _next_query(self) -> Query:
        if self.args.order == "random":
            return self._rand.choice(self.queries)
        with self._seq_lock:
            idx = self._seq
            self._seq += 1
        return self.queries[idx % len(self.queries)]

    def _sleep_until(self, offset: float) -> bool:
        """Sleep until t0+offset. Returns False if the run was stopped."""
        while not self._stop.is_set():
            remaining = (self.t0 + offset) - time.monotonic()
            if remaining <= 0:
                return True
            self._stop.wait(min(remaining, 0.25))
        return False

    # -- execution ---------------------------------------------------------- #

    def _execute(self, result: Result, query: Query) -> None:
        result.started = time.monotonic() - self.t0
        finished: Optional[float] = None
        with self.stats.lock:
            self.stats.started += 1
        try:
            payload = self.engine.run(query, self.args.fetch, self.args.timeout)
            result.status = "ok"
            result.rows = payload.get("rows", 0)
            result.query_id = payload.get("query_id", "")
            # Engines report when execution actually began, i.e. after a
            # connection was in hand. Waiting for one is real delay, so it
            # stays in `lag` -- it just isn't query time.
            exec_started = payload.get("exec_started")
            if exec_started is not None:
                result.started = exec_started - self.t0
            # Drivers that go back for engine-side metrics stamp the end of
            # the query itself, so that extra round trip stays out of latency.
            exec_finished = payload.get("exec_finished")
            if exec_finished is not None:
                finished = exec_finished - self.t0
            result.apply_metrics(payload.get("metrics"))
        except BaseException as exc:  # noqa: BLE001 - recorded per query
            result.status = "error"
            result.error = ("%s: %s" % (type(exc).__name__, exc)).replace("\n", " ")[:300]
        finally:
            if finished is None:
                finished = time.monotonic() - self.t0
            result.finished = finished
            with self.stats.lock:
                self.stats.inflight -= 1
                self.stats.completed += 1
                if result.status != "ok":
                    self.stats.failed += 1
            with self._results_lock:
                self.results.append(result)

    def _submit(self, pool: ThreadPoolExecutor, result: Result, query: Query) -> None:
        with self.stats.lock:
            if self.args.max_inflight and self.stats.inflight >= self.args.max_inflight:
                self.stats.dropped += 1
                result.status = "dropped"
                result.started = result.finished = result.submitted
                with self._results_lock:
                    self.results.append(result)
                return
            self.stats.inflight += 1
            self.stats.submitted += 1
        self._futures.append(pool.submit(self._execute, result, query))

    # -- reporting ---------------------------------------------------------- #

    def _emit(self, line: str) -> None:
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
        if self._log_fh is not None:
            self._log_fh.write(line + "\n")
            self._log_fh.flush()

    def _emit_run_start(self, mode: str) -> None:
        """Stamp the log with when the run began, in wall-clock time."""
        self._wall_start = time.time()
        self._emit("# run start : %s | mode=%s | engine=%s | queries=%d"
                   % (_clock(self._wall_start), mode, self.engine.name,
                      len(self.queries)))

    def _emit_run_end(self) -> None:
        end = time.time()
        self._emit("# run end   : %s | elapsed %.1fs"
                   % (_clock(end), end - (self._wall_start or end)))

    def _pattern_target(self, tick: int) -> Optional[int]:
        """What the pattern asked for in the tick-th second (1-based) of the run."""
        if not self._timeline_map:
            return None
        idx = tick - 1
        if self.args.repeat and idx >= self._cycle_len * self.args.repeat:
            return None
        return self._timeline_map.get(self._base_second + (idx % self._cycle_len), 0)

    def _sleep_until_tick(self, tick: int) -> bool:
        """Sleep to t0+tick seconds so the buckets don't drift. False if stopped."""
        while True:
            remaining = (self.t0 + tick) - time.monotonic()
            if remaining <= 0:
                return True
            if self._stop.wait(min(remaining, 0.25)):
                return False

    def _reporter(self) -> None:
        # Per-second log. `fired` is what the scheduler put on the wire on
        # pattern; `started` is what a worker actually began. The two diverge
        # exactly when the worker pool is the bottleneck rather than the engine.
        self._emit(
            "   t  target   fired  started    done  inflight  fail  drop   avg_ms"
        )
        prev_fired = prev_started = prev_done = 0
        seen = 0
        tick = 0
        while not self._stop.is_set():
            tick += 1
            if not self._sleep_until_tick(tick):
                return
            with self.stats.lock:
                fired, started = self.stats.submitted + self.stats.dropped, self.stats.started
                done, failed = self.stats.completed, self.stats.failed
                inflight, dropped = self.stats.inflight, self.stats.dropped
            with self._results_lock:
                fresh = self.results[seen:]
                seen = len(self.results)
            lat = [r.latency * 1000 for r in fresh if r.status == "ok"]
            target = self._pattern_target(tick)
            self._emit(
                "%4d  %6s  %6d  %7d  %6d  %8d  %4d  %4d  %7.0f"
                % (
                    tick,
                    "-" if target is None else target,
                    fired - prev_fired,
                    started - prev_started,
                    done - prev_done,
                    inflight,
                    failed,
                    dropped,
                    sum(lat) / len(lat) if lat else 0.0,
                )
            )
            prev_fired, prev_started, prev_done = fired, started, done

    def _drain(self, pool: ThreadPoolExecutor) -> None:
        """
        Wait for in-flight queries -- but not forever.

        A query wedged in the driver would otherwise hang the process for good:
        the pool's threads are non-daemon, so `pool.shutdown(wait=True)` ignores
        Ctrl-C and even interpreter exit blocks on them. Past the deadline the
        engine is asked to cancel what is still running, the stragglers are
        recorded as `abandoned`, and main() exits without joining them.
        """
        limit = self.args.drain_timeout or 0
        if not limit:
            pool.shutdown(wait=True)
            return

        deadline = time.monotonic() + limit
        pending = [f for f in self._futures if not f.done()]
        while pending and time.monotonic() < deadline:
            if self._stop_hard.wait(0.25):
                break
            pending = [f for f in pending if not f.done()]

        if not pending:
            pool.shutdown(wait=True)
            return

        self.abandoned = len(pending)
        self._emit(
            "! %d quer%s still running after %s -- cancelling and abandoning"
            % (self.abandoned, "y" if self.abandoned == 1 else "ies",
               format_duration(limit))
        )
        cancelled = self.engine.cancel_all()
        if cancelled:
            self._emit("! asked the engine to cancel %d query/queries" % cancelled)
        for future in pending:
            future.cancel()
        # wait=False: the stuck threads are left where they are. main() exits
        # the process outright rather than waiting on them.
        pool.shutdown(wait=False)

    # -- main loop ---------------------------------------------------------- #

    def _run_concurrency(self) -> None:
        """
        Closed loop: hold exactly N queries in flight until the pool is spent.

        Each slot runs a query start to finish and immediately takes the next
        one from a shared cursor, so what triggers a query is a slot coming
        free rather than a clock. Two finishing together start two.

        The difference from pattern mode is which side is fixed. Open-loop
        fixes the rate and lets the backlog grow when the engine can't keep up;
        here concurrency is fixed and throughput is the measurement -- N over
        latency -- so a slow engine shows up as fewer queries per second, never
        as a pile-up.
        """
        args = self.args
        slots = max(1, args.concurrency)
        passes = args.repeat or 0
        # 0 = keep going until --duration or Ctrl-C stops it.
        total = len(self.queries) * passes if passes else 0

        print(
            "Concurrency: %d slot(s), %d quer%s in the pool, %s%s"
            % (slots, len(self.queries),
               "y" if len(self.queries) == 1 else "ies",
               "%d pass(es) = %d quer%s"
               % (passes, total, "y" if total == 1 else "ies")
               if total else "unlimited passes",
               ", stopping after %s" % format_duration(args.duration)
               if args.duration else "")
        )
        print("Engine: %s | order=%s | fetch=%s"
              % (self.engine.name, args.order, args.fetch))
        if args.fetch != "all":
            print("  ! --fetch %s returns before the result set is drained, so "
                  "a slot takes its next query while this one is still "
                  "streaming. Use --fetch all to hold exactly %d in flight."
                  % (args.fetch, slots))

        # One connection per slot, opened up front: a slot that has to build a
        # connection mid-run is a slot not running a query, which would dent
        # both the concurrency and the latency it reports.
        if self.engine.name != "dry-run":
            print("Opening %d connection(s)..." % slots)
            opened = time.monotonic()
            self.engine.warmup(slots)
            print("Connections ready in %.1fs" % (time.monotonic() - opened))

        def _slot(slot_id: int) -> None:
            while not self._stop.is_set() and not self._out_of_time():
                with self._issue_lock:
                    if total and self._issued >= total:
                        return
                    issued = self._issued
                    self._issued += 1
                    if args.order == "random":
                        query = self._rand.choice(self.queries)
                    else:
                        query = self.queries[issued % len(self.queries)]
                now = time.monotonic() - self.t0
                result = Result(
                    seq=issued + 1,
                    cycle=issued // len(self.queries),
                    second=issued % len(self.queries),
                    query_index=query.index,
                    query_name=query.name,
                    # Nothing was scheduled: the slot came free, so lag is 0
                    # by construction, as in sequential mode.
                    scheduled=now,
                    submitted=now,
                    started=now,
                    finished=now,
                )
                with self.stats.lock:
                    self.stats.inflight += 1
                    self.stats.submitted += 1
                self._execute(result, query)

        reporter = threading.Thread(target=self._reporter, daemon=True)
        self._emit_run_start("concurrency=%d" % slots)
        self.t0 = time.monotonic()
        reporter.start()
        print("Starting closed-loop run. Ctrl-C to stop early.\n")

        # Daemon threads: a slot wedged in the driver must not keep the
        # process alive, same reasoning as the pattern-mode drain.
        threads = [
            threading.Thread(target=_slot, args=(i,), name="slot%d" % i,
                             daemon=True)
            for i in range(slots)
        ]
        limit = args.drain_timeout or 0
        deadline = None
        try:
            for thread in threads:
                thread.start()
            while any(thread.is_alive() for thread in threads):
                if self._stop_hard.is_set():
                    break
                # Slots run as long as there is work, so the drain clock only
                # starts once the pool is spent or the run was stopped --
                # otherwise a legitimately long run would be cut off.
                finishing = (self._stop.is_set() or self._out_of_time()
                             or (total and self._issued >= total))
                if finishing and limit:
                    if deadline is None:
                        deadline = time.monotonic() + limit
                    elif time.monotonic() >= deadline:
                        self._emit(
                            "! slot(s) still running %s after the pool was "
                            "spent -- abandoning" % format_duration(limit))
                        break
                time.sleep(0.1)
        except KeyboardInterrupt:
            self._stop.set()
            print("\nInterrupted -- waiting for in-flight queries...")

        alive = [t for t in threads if t.is_alive()]
        if alive:
            self.abandoned = len(alive)
            self._emit("! %d slot(s) still running -- cancelling and abandoning"
                       % self.abandoned)
            self.engine.cancel_all()

        self._stop.set()
        reporter.join(timeout=2)
        self._emit_run_end()
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def _run_sequential(self) -> None:
        """
        One query at a time, start to finish, no arrival pattern and no pool.

        This is the baseline the pattern runs should be read against: with a
        single query in flight there is no queueing on either side, so the
        latency recorded here is the engine's actual service time.
        """
        args = self.args
        passes = args.repeat or 0
        print(
            "Sequential: %d quer%s in the pool, %s pass(es), concurrency 1%s"
            % (len(self.queries), "y" if len(self.queries) == 1 else "ies",
               passes if passes else "unlimited",
               ", stopping after %s" % format_duration(args.duration)
               if args.duration else "")
        )
        print("Engine: %s | order=%s | fetch=%s"
              % (self.engine.name, args.order, args.fetch))
        if args.fetch != "all":
            print("  ! --fetch %s returns before the result set is drained, so "
                  "the next query can start while this one is still streaming. "
                  "Use --fetch all for a true one-at-a-time run." % args.fetch)

        # The connection is opened before the clock starts: with one query in
        # flight there is nothing to hide setup behind, so an unwarmed pool
        # would charge connection time to the first query's latency.
        if self.engine.name != "dry-run":
            print("Opening 1 connection...")
            opened = time.monotonic()
            self.engine.warmup(1)
            print("Connection ready in %.1fs" % (time.monotonic() - opened))

        reporter = threading.Thread(target=self._reporter, daemon=True)
        self._emit_run_start("sequential")
        self.t0 = time.monotonic()
        reporter.start()
        print("Starting sequential run. Ctrl-C to stop early.\n")

        cycle = 0
        try:
            while not self._stop.is_set():
                if passes and cycle >= passes:
                    break
                for position in range(len(self.queries)):
                    if self._stop.is_set() or self._out_of_time():
                        break
                    query = self._next_query()
                    now = time.monotonic() - self.t0
                    self._fired += 1
                    result = Result(
                        seq=self._fired,
                        cycle=cycle,
                        second=position,
                        query_index=query.index,
                        query_name=query.name,
                        scheduled=now,   # no schedule to miss: lag is 0 by construction
                        submitted=now,
                        started=now,
                        finished=now,
                    )
                    with self.stats.lock:
                        self.stats.inflight += 1
                        self.stats.submitted += 1
                    self._execute(result, query)
                if self._out_of_time():
                    print("\nReached --duration %s after %d quer%s."
                          % (format_duration(args.duration), self._fired,
                             "y" if self._fired == 1 else "ies"))
                    break
                cycle += 1
        except KeyboardInterrupt:
            self._stop.set()
            print("\nInterrupted.")

        self._stop.set()
        reporter.join(timeout=2)
        self._emit_run_end()
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def run(self) -> None:
        args = self.args

        if args.log_file:
            self._log_fh = open(args.log_file, "w", encoding="utf-8")
            print("Per-second log: %s" % args.log_file)

        if args.concurrency:
            self._run_concurrency()
            return

        if args.sequential:
            self._run_sequential()
            return

        cycle_len = self.timeline[-1][0] - self.timeline[0][0] + 1
        base_second = self.timeline[0][0]
        total_per_cycle = sum(c for _, c in self.timeline)

        print(
            "Pattern: %d second(s)/cycle, %d queries/cycle, peak %d qps, "
            "%d SQL statement(s) in pool"
            % (
                cycle_len,
                total_per_cycle,
                max(c for _, c in self.timeline),
                len(self.queries),
            )
        )
        print(
            "Engine: %s | arrival=%s | order=%s | fetch=%s | workers=%d"
            % (self.engine.name, args.arrival, args.order, args.fetch, args.workers)
        )

        if args.prewarm:
            print("Opening %d connection(s)..." % args.prewarm)
            started = time.monotonic()
            self.engine.warmup(args.prewarm)
            print("Connections ready in %.1fs" % (time.monotonic() - started))

        pool = ThreadPoolExecutor(max_workers=args.workers, thread_name_prefix="wl")
        reporter = threading.Thread(target=self._reporter, daemon=True)

        self._emit_run_start("pattern")
        self.t0 = time.monotonic()
        reporter.start()
        print("Starting workload. Ctrl-C to stop early.\n")

        cycle = 0
        try:
            while not self._stop.is_set():
                if args.repeat and cycle >= args.repeat:
                    break
                cycle_start = cycle * cycle_len
                for second, count in self.timeline:
                    if self._stop.is_set() or self._out_of_time():
                        break
                    sec_offset = cycle_start + (second - base_second)
                    for frac in self._arrival_offsets(count):
                        scheduled = sec_offset + frac
                        if not self._sleep_until(scheduled):
                            break
                        if self._out_of_time():
                            break
                        query = self._next_query()
                        now = time.monotonic() - self.t0
                        self._fired += 1
                        self._submit(
                            pool,
                            Result(
                                seq=self._fired,
                                cycle=cycle,
                                second=second,
                                query_index=query.index,
                                query_name=query.name,
                                scheduled=scheduled,
                                submitted=now,
                                started=now,
                                finished=now,
                            ),
                            query,
                        )
                    if count == 0 and not self._sleep_until(sec_offset + 1):
                        break
                if self._out_of_time():
                    print("\nReached --duration %s after %d quer%s."
                          % (format_duration(args.duration), self._fired,
                             "y" if self._fired == 1 else "ies"))
                    break
                cycle += 1
        except KeyboardInterrupt:
            self._stop.set()
            print("\nInterrupted -- waiting for in-flight queries...")

        if not self._stop.is_set():
            print("\nPattern complete -- draining %d in-flight quer%s..."
                  % (self.stats.inflight, "y" if self.stats.inflight == 1 else "ies"))
        self._drain(pool)
        self._stop.set()
        reporter.join(timeout=2)
        self._emit_run_end()
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None


# --------------------------------------------------------------------------- #
# Output
# --------------------------------------------------------------------------- #


def percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * pct / 100.0
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def _cell(value: Optional[float]) -> str:
    """An unreported engine metric is blank, never 0."""
    return "" if value is None else "%.1f" % value


def write_results(path: str, results: List[Result]) -> None:
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "seq", "cycle", "second", "query_index", "query_name",
                "scheduled_s", "submitted_s", "started_s", "finished_s",
                "lag_ms", "latency_ms", "status", "rows", "query_id",
                "engine_queue_ms", "engine_planning_ms", "engine_exec_ms",
                "engine_total_ms", "engine_cached", "error",
            ]
        )
        for i, r in enumerate(sorted(results, key=lambda r: r.scheduled)):
            writer.writerow(
                [
                    i, r.cycle, r.second, r.query_index, r.query_name,
                    "%.4f" % r.scheduled, "%.4f" % r.submitted,
                    "%.4f" % r.started, "%.4f" % r.finished,
                    "%.1f" % (r.lag * 1000), "%.1f" % (r.latency * 1000),
                    r.status, r.rows, r.query_id,
                    _cell(r.engine_queue_ms), _cell(r.engine_planning_ms),
                    _cell(r.engine_exec_ms), _cell(r.engine_total_ms),
                    "" if r.engine_cached is None else int(r.engine_cached),
                    r.error,
                ]
            )


def print_summary(results: List[Result], wall: float,
                  workers: int = 0, target_qps: float = 0.0) -> None:
    total = len(results)
    ok = [r for r in results if r.status == "ok"]
    failed = [r for r in results if r.status == "error"]
    dropped = [r for r in results if r.status == "dropped"]
    latencies = [r.latency * 1000 for r in ok]
    lags = [r.lag * 1000 for r in ok]

    print("=" * 68)
    print("SUMMARY")
    print("=" * 68)
    print("Wall clock          : %.1fs" % wall)
    print("Queries fired       : %d" % total)
    print("  succeeded         : %d (%.1f%%)"
          % (len(ok), 100.0 * len(ok) / total if total else 0.0))
    print("  failed            : %d" % len(failed))
    if dropped:
        print("  dropped (backlog) : %d" % len(dropped))
    print("Throughput          : %.2f queries/s completed" % (len(ok) / wall if wall else 0))

    # Little's law: the queries in flight on average are what the rate and the
    # latency together demand. Comparing that with --workers says whether the
    # run measured the engine or measured the client's own ceiling.
    if latencies and wall:
        concurrency = sum(l / 1000.0 for l in latencies) / wall
        print("Mean concurrency    : %.1f queries in flight" % concurrency)
        if workers and concurrency >= 0.9 * workers:
            print("  ! at the --workers ceiling (%d) -- the client shaped this "
                  "run, not the engine. Re-run with --workers %d or more."
                  % (workers, int(concurrency * 2) + 1))
    # Whether the *generator* held the pattern is a question about when queries
    # went on the wire, not about how long the run took: a slow engine stretches
    # the wall clock through the drain while the schedule was kept perfectly.
    fire_lags = [(r.submitted - r.scheduled) * 1000 for r in results]
    if target_qps and fire_lags:
        p95 = percentile(fire_lags, 95)
        print("Submit lag (ms)     : p50 %.0f | p95 %.0f | max %.0f"
              % (percentile(fire_lags, 50), p95, max(fire_lags)))
        if p95 > 1000:
            print("  ! the generator itself fell behind the pattern -- this run "
                  "did not put %.0f q/s on the wire. Fewer queries per "
                  "process, or a lower rate." % target_qps)

    if latencies:
        print("\nLatency (ms)        : min %.0f | p50 %.0f | p90 %.0f | p95 %.0f | "
              "p99 %.0f | max %.0f"
              % (min(latencies), percentile(latencies, 50), percentile(latencies, 90),
                 percentile(latencies, 95), percentile(latencies, 99), max(latencies)))
        print("Mean / stdev        : %.0f / %.0f"
              % (statistics.mean(latencies),
                 statistics.pstdev(latencies) if len(latencies) > 1 else 0.0))
        print("Schedule lag (ms)   : p50 %.0f | p95 %.0f | max %.0f"
              % (percentile(lags, 50), percentile(lags, 95), max(lags)))
        if percentile(lags, 95) > 1000:
            print("  ! p95 lag > 1s -- the engine or worker pool could not keep up "
                  "with the requested rate; raise --workers or lower the pattern.")

    def _values(rows: Sequence[Result], attr: str) -> List[float]:
        return [getattr(r, attr) for r in rows if getattr(r, attr) is not None]

    # Everything above is client-perceived: measured in this process, from the
    # call into the driver to the last row. What follows is the engine's own
    # account of the same queries, so the two can be read against each other.
    timed = [r for r in ok if any(getattr(r, f) is not None
                                  for f in ENGINE_METRIC_FIELDS)]
    if timed:
        print("\nEngine-reported (ms)  -- %d of %d queries"
              % (len(timed), len(ok)))
        print("  %-20s %8s %8s %8s" % ("", "p50", "p95", "max"))
        for label, attr in (("queueing", "engine_queue_ms"),
                            ("planning", "engine_planning_ms"),
                            ("execution", "engine_exec_ms"),
                            ("engine total", "engine_total_ms")):
            values = _values(ok, attr)
            if values:
                print("  %-20s %8.0f %8.0f %8.0f"
                      % (label, percentile(values, 50), percentile(values, 95),
                         max(values)))
        outside = [r.latency * 1000 - r.engine_total_ms
                   for r in ok if r.engine_total_ms is not None]
        if outside:
            print("  %-20s %8.0f %8.0f %8.0f"
                  % ("outside the engine", percentile(outside, 50),
                     percentile(outside, 95), max(outside)))
            print("    (client-perceived latency minus the engine's own total: "
                  "transport,\n     result fetch and driver time. A negative "
                  "p50 means the two clocks\n     do not cover the same span, "
                  "not that the query was faster than itself.)")
        cached = [r for r in ok if r.engine_cached]
        if cached:
            print("  ! %d quer%s served from the engine's result cache"
                  % (len(cached), "y" if len(cached) == 1 else "ies"))
        if len(timed) < len(ok):
            print("  ! %d quer%s no engine timings -- see the notes above"
                  % (len(ok) - len(timed),
                     "y has" if len(ok) - len(timed) == 1 else "ies have"))

    if ok:
        print("\nPer-query breakdown")
        header = "  %-28s %6s %8s %8s %8s" % ("query", "count", "p50 ms",
                                              "p95 ms", "max ms")
        if timed:
            header += " %8s %8s" % ("plan p50", "eng p50")
        print(header)
        by_query: dict = {}
        for r in ok:
            by_query.setdefault((r.query_index, r.query_name), []).append(r)
        for (idx, name), group in sorted(by_query.items()):
            lat = [r.latency * 1000 for r in group]
            label = ("[%d] %s" % (idx, name))[:28]
            line = ("  %-28s %6d %8.0f %8.0f %8.0f"
                    % (label, len(lat), percentile(lat, 50),
                       percentile(lat, 95), max(lat)))
            if timed:
                for attr in ("engine_planning_ms", "engine_total_ms"):
                    values = _values(group, attr)
                    line += (" %8.0f" % percentile(values, 50)) if values else " %8s" % "-"
            print(line)

    if failed:
        print("\nTop errors")
        counts: dict = {}
        for r in failed:
            counts[r.error[:120]] = counts.get(r.error[:120], 0) + 1
        for msg, n in sorted(counts.items(), key=lambda kv: -kv[1])[:5]:
            print("  %4dx %s" % (n, msg))
    print("=" * 68)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run SQL queries against an engine following a "
                    "second-by-second arrival pattern.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--concurrency", type=int, default=0, metavar="N",
                   help="Closed loop: hold exactly N queries in flight, each "
                        "slot starting its next query the moment the previous "
                        "one finishes. --workload is ignored and the run ends "
                        "when the query pool is spent. Throughput is measured, "
                        "not requested")
    p.add_argument("--sequential", action="store_true",
                   help="Run the queries one at a time instead of following an "
                        "arrival pattern; --workload is ignored. Concurrency 1, "
                        "so latency is the engine's service time with no queueing")
    p.add_argument("-w", "--workload", default="workload.csv",
                   help="CSV of 'second,queries' rows (ignored with --sequential)")
    p.add_argument("-q", "--queries", default="queries.csv",
                   help="CSV of 'query_alias,query' rows")
    p.add_argument("--repeat", type=int, default=None,
                   help="Repeat the whole pattern N times (0 = forever). "
                        "Default 1, or unlimited when --duration is set")
    p.add_argument("--duration", type=parse_duration, default=0,
                   help="Stop starting new queries after this long -- 300, 90s, "
                        "5m, 1h30m (0 = no limit). Whatever is already running "
                        "is allowed to finish")
    p.add_argument("--arrival", choices=("even", "burst", "poisson"), default="even",
                   help="How the queries of a second are spread within it")
    p.add_argument("--order", choices=("round-robin", "random"), default="round-robin",
                   help="How queries are picked from the pool")
    p.add_argument("--fetch", choices=("all", "one", "none"), default="all",
                   help="How much of the result set to drain")
    p.add_argument("--workers", type=int, default=128,
                   help="Max concurrent queries (thread pool size)")
    p.add_argument("--prewarm", type=int, default=0,
                   help="Open this many connections before starting")
    p.add_argument("--max-inflight", type=int, default=0,
                   help="Drop queries when this many are in flight (0 = never drop)")
    p.add_argument("--timeout", type=float, default=0,
                   help="Cancel a query after N seconds (0 = no timeout)")
    p.add_argument("--drain-timeout", type=parse_duration, default=120,
                   help="How long to wait for in-flight queries once the "
                        "pattern is done or the run is stopped, e.g. 60s, 5m. "
                        "Past this they are cancelled and recorded as "
                        "abandoned, so a query wedged in the driver cannot "
                        "hang the process (0 = wait forever)")
    p.add_argument("--seed", type=int, default=42, help="RNG seed")
    p.add_argument("-o", "--out", default="results.csv", help="Per-query results CSV")
    p.add_argument("--log-file", help="Also write the per-second log to this file")
    p.add_argument("--engine",
                   choices=("e6data", "databricks", "starburst", "snowflake", "dry-run"),
                   default="e6data", help="Which engine to run the workload against")
    p.add_argument("--engine-metrics", action="store_true",
                   help="Also record what the engine says it spent per query "
                        "-- queueing, planning, execution -- next to the "
                        "client-perceived latency. On e6data this is one extra "
                        "round trip per query, taken after the latency clock "
                        "has stopped; on Databricks and Snowflake the numbers "
                        "are read from the query history once the run is over")
    p.add_argument("--dry-run", action="store_true",
                   help="Shorthand for --engine dry-run (no connection, no credentials)")
    p.add_argument("--env-file", default=".env", help="File to load env vars from")

    g = p.add_argument_group("e6data connection (falls back to env vars)")
    g.add_argument("--host", help="E6_HOST")
    g.add_argument("--port", type=int, help="E6_PORT (default 443)")
    g.add_argument("--user", help="E6_USER")
    g.add_argument("--token", help="E6_TOKEN")
    g.add_argument("--catalog", help="E6_CATALOG")
    g.add_argument("--database", help="E6_DATABASE")
    g.add_argument("--cluster", help="E6_CLUSTER")
    g.add_argument("--insecure", action="store_true", help="Disable TLS")

    d = p.add_argument_group("Databricks connection (falls back to env vars)")
    d.add_argument("--dbx-host", help="DATABRICKS_HOST (server hostname, no scheme)")
    d.add_argument("--dbx-http-path", help="DATABRICKS_HTTP_PATH")
    d.add_argument("--dbx-token", help="DATABRICKS_TOKEN")
    d.add_argument("--dbx-catalog", help="DATABRICKS_CATALOG")
    d.add_argument("--dbx-schema", help="DATABRICKS_SCHEMA")
    d.add_argument("--dbx-use-cached-result", action="store_true",
                   help="Allow Databricks result caching (off by default, since "
                        "cached results bypass the warehouse entirely)")

    s = p.add_argument_group("Starburst connection (falls back to env vars)")
    s.add_argument("--sb-host", help="STARBURST_HOST (coordinator hostname)")
    s.add_argument("--sb-port", type=int, help="STARBURST_PORT (default 443)")
    s.add_argument("--sb-user", help="STARBURST_USER")
    s.add_argument("--sb-password", help="STARBURST_PASSWORD (Galaxy token)")
    s.add_argument("--sb-jwt", help="STARBURST_JWT (used instead of a password)")
    s.add_argument("--sb-catalog", help="STARBURST_CATALOG")
    s.add_argument("--sb-schema", help="STARBURST_SCHEMA")
    s.add_argument("--sb-role", help="STARBURST_ROLE (Galaxy role name)")
    s.add_argument("--sb-insecure", action="store_true",
                   help="Talk plain HTTP with no auth (local Trino only)")

    f = p.add_argument_group("Snowflake connection (falls back to env vars)")
    f.add_argument("--sf-account", help="SNOWFLAKE_ACCOUNT (orgname-account_name)")
    f.add_argument("--sf-user", help="SNOWFLAKE_USER")
    f.add_argument("--sf-pat",
                   help="SNOWFLAKE_PAT (programmatic access token -- preferred, "
                        "since Snowflake is retiring password sign-in)")
    f.add_argument("--sf-password",
                   help="SNOWFLAKE_PASSWORD (single-factor sign-in, being "
                        "retired by Snowflake; use --sf-pat instead)")
    f.add_argument("--sf-private-key",
                   help="SNOWFLAKE_PRIVATE_KEY_PATH (PEM file for key-pair "
                        "auth, used instead of a password)")
    f.add_argument("--sf-private-key-passphrase",
                   help="SNOWFLAKE_PRIVATE_KEY_PASSPHRASE (for an encrypted key)")
    f.add_argument("--sf-warehouse", help="SNOWFLAKE_WAREHOUSE")
    f.add_argument("--sf-database", help="SNOWFLAKE_DATABASE")
    f.add_argument("--sf-schema", help="SNOWFLAKE_SCHEMA")
    f.add_argument("--sf-role", help="SNOWFLAKE_ROLE")
    f.add_argument("--sf-use-cached-result", action="store_true",
                   help="Allow Snowflake's result cache (off by default, since "
                        "a cached result never reaches the warehouse)")
    return p


def _pick(cli, env, default=None):
    return cli if cli not in (None, "") else os.getenv(env, default)


def databricks_config_from(args) -> DatabricksConfig:
    host = _pick(args.dbx_host, "DATABRICKS_HOST", "") or ""
    # Tolerate a pasted URL -- the connector wants a bare hostname.
    host = host.replace("https://", "").replace("http://", "").rstrip("/")
    return DatabricksConfig(
        host=host,
        http_path=_pick(args.dbx_http_path, "DATABRICKS_HTTP_PATH", "") or "",
        token=_pick(args.dbx_token, "DATABRICKS_TOKEN", "") or "",
        catalog=_pick(args.dbx_catalog, "DATABRICKS_CATALOG") or None,
        schema=_pick(args.dbx_schema, "DATABRICKS_SCHEMA") or None,
        use_cached_result=args.dbx_use_cached_result,
    )


def starburst_config_from(args) -> StarburstConfig:
    host = _pick(args.sb_host, "STARBURST_HOST", "") or ""
    host = host.replace("https://", "").replace("http://", "").rstrip("/")
    return StarburstConfig(
        host=host,
        port=int(_pick(args.sb_port, "STARBURST_PORT", 443) or 443),
        user=_pick(args.sb_user, "STARBURST_USER", "") or "",
        password=_pick(args.sb_password, "STARBURST_PASSWORD", "") or "",
        jwt=_pick(args.sb_jwt, "STARBURST_JWT", "") or "",
        catalog=_pick(args.sb_catalog, "STARBURST_CATALOG") or None,
        schema=_pick(args.sb_schema, "STARBURST_SCHEMA") or None,
        role=_pick(args.sb_role, "STARBURST_ROLE") or None,
        secure=not args.sb_insecure,
    )


def snowflake_config_from(args) -> SnowflakeConfig:
    account = _pick(args.sf_account, "SNOWFLAKE_ACCOUNT", "") or ""
    # Tolerate a pasted account URL -- the connector wants the bare identifier.
    account = account.replace("https://", "").replace("http://", "").rstrip("/")
    account = account.split(".snowflakecomputing.com")[0]
    return SnowflakeConfig(
        account=account,
        user=_pick(args.sf_user, "SNOWFLAKE_USER", "") or "",
        pat=_pick(args.sf_pat, "SNOWFLAKE_PAT", "") or "",
        password=_pick(args.sf_password, "SNOWFLAKE_PASSWORD", "") or "",
        private_key_path=_pick(args.sf_private_key,
                               "SNOWFLAKE_PRIVATE_KEY_PATH", "") or "",
        private_key_passphrase=_pick(args.sf_private_key_passphrase,
                                     "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "") or "",
        warehouse=_pick(args.sf_warehouse, "SNOWFLAKE_WAREHOUSE") or None,
        database=_pick(args.sf_database, "SNOWFLAKE_DATABASE") or None,
        schema=_pick(args.sf_schema, "SNOWFLAKE_SCHEMA") or None,
        role=_pick(args.sf_role, "SNOWFLAKE_ROLE") or None,
        use_cached_result=args.sf_use_cached_result,
    )


def engine_config_from(args) -> EngineConfig:
    pick = _pick

    return EngineConfig(
        host=pick(args.host, "E6_HOST", "") or "",
        port=int(pick(args.port, "E6_PORT", 443) or 443),
        username=pick(args.user, "E6_USER", "") or "",
        password=pick(args.token, "E6_TOKEN", "") or "",
        catalog=pick(args.catalog, "E6_CATALOG") or None,
        database=pick(args.database, "E6_DATABASE") or None,
        cluster_name=pick(args.cluster, "E6_CLUSTER") or None,
        secure=not args.insecure,
    )


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    load_env_file(args.env_file)

    if args.concurrency and args.sequential:
        raise SystemExit(
            "--concurrency and --sequential are different modes; pass one. "
            "(--concurrency 1 is the sequential case.)"
        )
    if args.concurrency < 0:
        raise SystemExit("--concurrency cannot be negative")

    # Both closed-loop modes drive themselves; there is no arrival pattern.
    patternless = args.sequential or args.concurrency
    timeline = None if patternless else parse_workload_csv(args.workload)
    queries = load_queries(args.queries)
    args.timeout = args.timeout or None
    if args.repeat is None:
        # A duration-bounded run loops the pool until the clock stops it; the
        # default single pass would otherwise end the run long before that.
        args.repeat = 0 if args.duration else 1

    if args.sequential:
        # One in flight at a time -- a bigger pool would just idle.
        args.workers = 1
    elif args.concurrency:
        # One connection per slot; anything more would sit unused.
        args.workers = args.concurrency

    if args.dry_run:
        args.engine = "dry-run"

    if args.engine_metrics and args.engine == "dry-run":
        print("! --engine-metrics needs a real engine; ignoring it.")
        args.engine_metrics = False

    if args.engine == "dry-run":
        engine = DryRunEngine()
    elif args.engine == "starburst":
        config = starburst_config_from(args)
        if config.secure:
            config.validate()
        engine = StarburstEngine(config, max_connections=args.workers,
                                 collect_metrics=args.engine_metrics)
        print("Connecting to starburst %s:%d (catalog=%s, schema=%s, role=%s)"
              % (config.host, config.port, config.catalog, config.schema,
                 config.role))
    elif args.engine == "databricks":
        config = databricks_config_from(args)
        config.validate()
        engine = DatabricksEngine(config, max_connections=args.workers)
        print("Connecting to databricks %s%s (catalog=%s, schema=%s, "
              "use_cached_result=%s)"
              % (config.host, config.http_path, config.catalog, config.schema,
                 config.session_configuration()["use_cached_result"]))
    elif args.engine == "snowflake":
        config = snowflake_config_from(args)
        config.validate()
        engine = SnowflakeEngine(config, max_connections=args.workers)
        print("Connecting to snowflake %s (warehouse=%s, database=%s, schema=%s, "
              "role=%s, auth=%s, use_cached_result=%s)"
              % (config.account, config.warehouse, config.database, config.schema,
                 config.role, config.auth_method(),
                 config.session_parameters()["USE_CACHED_RESULT"].lower()))
    else:
        config = engine_config_from(args)
        config.validate()
        engine = E6DataEngine(config, max_connections=args.workers,
                              collect_metrics=args.engine_metrics)
        print("Connecting to e6data %s:%d (catalog=%s, database=%s, cluster=%s)"
              % (config.host, config.port, config.catalog, config.database,
                 config.cluster_name))

    runner = WorkloadRunner(engine, queries, timeline, args)

    interrupts = {"count": 0}

    def _handle_signal(signum, frame):  # noqa: ARG001
        interrupts["count"] += 1
        if interrupts["count"] == 1:
            runner._stop.set()
            sys.stderr.write(
                "\n! stopping -- no new queries will be fired. In-flight "
                "queries get up to %s to finish; Ctrl-C again to abandon them "
                "now.\n" % format_duration(args.drain_timeout or 0)
            )
            sys.stderr.flush()
            return
        if interrupts["count"] == 2:
            # The first one did not get us out, which means a query is wedged
            # in the driver. Stop waiting on it and let main() write what it
            # has; the engine is asked to cancel on the way past.
            runner._stop_hard.set()
            sys.stderr.write("\n! abandoning in-flight queries.\n")
            sys.stderr.flush()
            return
        # Third: leave now, results or not.
        sys.stderr.write("\n! forced exit.\n")
        sys.stderr.flush()
        os._exit(130)

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    started = time.monotonic()
    try:
        runner.run()
    finally:
        engine.close()
    wall = time.monotonic() - started

    if args.engine_metrics and args.engine == "starburst" and runner.results:
        print("Reading planning times from the Starburst coordinator...")
        filled, wanted, problem = fetch_starburst_metrics(config, runner.results)
        print("  got timings for %d of %d quer%s"
              % (filled, wanted, "y" if wanted == 1 else "ies"))
        if problem:
            print("  ! %s" % problem)

    if args.engine_metrics and args.engine == "databricks" and runner.results:
        print("Reading engine-side metrics from the Databricks query history...")
        filled, wanted, problem = fetch_databricks_metrics(config, runner.results)
        print("  got timings for %d of %d quer%s"
              % (filled, wanted, "y" if wanted == 1 else "ies"))
        if problem:
            print("  ! %s" % problem)

    if args.engine_metrics and args.engine == "snowflake" and runner.results:
        print("Reading engine-side metrics from the Snowflake query history...")
        filled, wanted, problem = fetch_snowflake_metrics(config, runner.results)
        print("  got timings for %d of %d quer%s"
              % (filled, wanted, "y" if wanted == 1 else "ies"))
        if problem:
            print("  ! %s" % problem)

    if runner.results:
        write_results(args.out, runner.results)
        print_summary(runner.results, wall, workers=args.workers,
                      target_qps=max((c for _, c in timeline), default=0)
                      if timeline else 0)
        print("Per-query results written to %s" % args.out)
    else:
        print("No queries were executed.")

    exit_code = 1 if any(r.status != "ok" for r in runner.results) else 0
    if runner.abandoned:
        print("! %d quer%s abandoned mid-flight -- exiting without waiting."
              % (runner.abandoned, "y" if runner.abandoned == 1 else "ies"))
        sys.stdout.flush()
        sys.stderr.flush()
        # Those worker threads are non-daemon and still parked in the driver.
        # A normal return would let the interpreter join them on the way out
        # and hang the process, which is the failure this whole path exists
        # to prevent.
        os._exit(exit_code or 1)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
