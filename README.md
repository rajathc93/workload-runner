# Variable-rate SQL workload runner

Fires SQL at an engine following a second-by-second arrival pattern you define in
a CSV. Queries come from a second CSV and are looped when the pattern asks for
more queries than the file holds.

Supported engines, selected with `--engine`:

| `--engine` | Driver | Credentials |
|---|---|---|
| `e6data` (default) | `e6data-python-connector` | `E6_*` |
| `databricks` | `databricks-sql-connector` | `DATABRICKS_*` |
| `dry-run` | none — simulated | none |

Running the same `workload.csv` and `queries.csv` against both is the point: the
per-query CSV and summary are identical in shape, so the two are directly
comparable.

Databricks sessions are opened with **`use_cached_result=false`**. A cached
result returns in milliseconds without touching the warehouse, so leaving it on
would measure the result cache rather than the engine — and because the runner
loops a small query pool, nearly every query after the first cycle would hit it.
Pass `--dbx-use-cached-result` to allow caching if that is what you want to
measure.

## Setup

```bash
cd workload-runner
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env      # fill in your e6data host / user / token
```

## Inputs

**`workload.csv`** — the arrival pattern. Column 1 is the second, column 2 is how
many queries to fire in that second. Header optional; comma- or
whitespace-separated both work.

```csv
second,queries
1,10
2,20
3,5
```

Gaps and zeros are honoured as idle seconds. Seconds are normalised, so a file
starting at second 1 starts firing immediately. Duplicate seconds are summed.

**`queries.csv`** — the query pool, one query per row, with `query_alias` and
`query` columns. The alias is the query's label in the report.

```csv
query_alias,query
daily_revenue,"SELECT o_orderdate, SUM(o_totalprice) FROM orders GROUP BY o_orderdate"
```

The header names the columns, so their order doesn't matter and extra columns are
ignored. SQL almost always contains commas, so the `query` cell needs quoting —
any spreadsheet or `csv` writer does that for you. Tab-separated files are
detected automatically, which is the easier route for a hand-maintained file.
Multi-line SQL works inside a quoted cell; a trailing `;` is stripped.

## Three modes

**Pattern mode** (default) drives the arrival pattern in `workload.csv` open-loop,
with up to `--workers` queries in flight.

**Sequential mode** (`--sequential`) runs the pool one query at a time, start to
finish. `--workload` is ignored and concurrency is forced to 1, so nothing queues
on either side and the recorded latency is the engine's actual service time. This
is the baseline a pattern run should be read against — if pattern-mode latency is
several times the sequential figure, the difference is queueing, not the engine.
The one connection is opened before the clock starts, so connection setup isn't
charged to the first query.

```bash
.venv/bin/python run_workload.py --engine e6data --sequential
.venv/bin/python run_workload.py --engine e6data --sequential --repeat 3
```

`--repeat N` sets how many passes over the pool (0 = forever). `--order random`
shuffles instead of running in file order.

`--duration T` bounds the run by the clock instead of by passes — `--duration 5m`
loops the pool for five minutes and stops. The deadline gates the *start* of a
query, so the one in flight when time runs out is allowed to finish and the last
measurement is a whole query rather than a truncated one. `--repeat` defaults to
unlimited when a duration is given; pass both and whichever limit comes first
ends the run. It works in pattern mode too.

```bash
.venv/bin/python run_workload.py --engine e6data --sequential --duration 5m
```

**Closed-loop mode** (`--concurrency N`) holds exactly N queries in flight. Each
slot runs a query start to finish and takes the next one from the pool the
moment it is free, so a slot coming free — not a clock — is what triggers a
query. Two finishing together start two. `--workload` is ignored, and the run
ends when the pool is spent: every query in `queries.csv` runs once, spread
across the slots.

```bash
.venv/bin/python run_workload.py --engine e6data --concurrency 2
```

The difference from pattern mode is which side is fixed. Open-loop fixes the
rate and lets a backlog build when the engine cannot keep up; closed-loop fixes
concurrency and **measures** throughput — N / latency — so a slow engine returns
fewer queries per second rather than piling up work. It cannot wedge the way a
rate that outruns the engine can.

Note that N is concurrency, not a rate: `--concurrency 2` against 2s queries is
about 1 q/s, and the rate moves as the engine does. `--duration` loops the pool
until the clock stops it; `--repeat N` covers the pool N times.

## Running

```bash
# Verify the pattern with no engine and no credentials
.venv/bin/python run_workload.py --dry-run

# Against e6data (the default engine)
.venv/bin/python run_workload.py -w workload.csv -q queries.csv

# Against Databricks -- same pattern, same queries, directly comparable
.venv/bin/python run_workload.py --engine databricks -o results_dbx.csv

# Against Snowflake -- likewise
.venv/bin/python run_workload.py --engine snowflake -o results_sf.csv

# Loop the pattern 10 times, pre-open 40 connections, cap concurrency
.venv/bin/python run_workload.py --repeat 10 --prewarm 40 --workers 64

# Run the pattern forever until Ctrl-C, bursty arrivals, random query pick
.venv/bin/python run_workload.py --repeat 0 --arrival burst --order random
```

Credentials come from `--host/--user/--token/...` or, failing that, `.env` /
environment (`E6_HOST`, `E6_PORT`, `E6_USER`, `E6_TOKEN`, `E6_CATALOG`,
`E6_DATABASE`, `E6_CLUSTER`).

### Options that matter

| Flag | Meaning |
|---|---|
| `--repeat N` | Loop the whole pattern N times; `0` = until Ctrl-C. Defaults to 1, or unlimited when `--duration` is set |
| `--duration T` | Stop starting new queries after `T` — `300`, `90s`, `5m`, `1h30m`. The query already running is allowed to finish |
| `--arrival even\|burst\|poisson` | How a second's queries are spread inside it. `even` = 1/N apart, `burst` = all at the top of the second, `poisson` = exponential inter-arrivals |
| `--order round-robin\|random` | How queries are drawn from the pool |
| `--workers N` | Max concurrent queries, and the connection-pool ceiling |
| `--prewarm N` | Open N connections before the clock starts |
| `--fetch all\|one\|none` | How much of each result set to drain. `all` is the honest default — `none` measures submission, not query time |
| `--max-inflight N` | Shed load instead of queueing once N queries are in flight; shed queries are recorded as `dropped` |
| `--engine-metrics` | Also record what the engine says it spent per query — queueing, planning, execution — beside the client-perceived latency. See [Engine-side timings](#engine-side-timings) |
| `--log-file PATH` | Tee the per-second log to a file as well as stderr |
| `--timeout S` | Cancel a query after S seconds |
| `--drain-timeout T` | How long to wait for in-flight queries once the pattern ends or the run is stopped (default `120`). Past it they are cancelled and recorded as `abandoned`; `0` waits forever |

### Stopping a run

First Ctrl-C stops firing new queries and lets the in-flight ones finish, up to
`--drain-timeout`. Second Ctrl-C abandons them immediately and still writes the
results CSV. Third exits on the spot.

This matters because the worker pool's threads are not daemons: a query wedged
in the driver would otherwise hang the process through Ctrl-C and through
interpreter exit alike, which is why the drain is bounded rather than a plain
`shutdown(wait=True)`.

Sequential mode is the exception. It executes on the main thread, so a query
stuck in the driver blocks signal handling entirely and no amount of Ctrl-C will
land. Give sequential runs a `--timeout` so the watchdog can cancel the cursor,
or kill the process from another shell (`pkill -9 -f run_workload.py`).

## Command cheat sheet

All from the `workload-runner` directory. Credentials come from `.env`; add
`--host/--user/--token` to override.

### Sequential (concurrency 1, `--workload` ignored)

```bash
# single pass, e6data
.venv/bin/python run_workload.py --engine e6data --sequential -o results_e6_seq.csv --log-file e6_seq.log

# 3 passes -- read passes 2-3, discard the cold first one
.venv/bin/python run_workload.py --engine e6data --sequential --repeat 3 -o results_e6_seq3.csv --log-file e6_seq3.log

# run for 5 minutes, looping the pool -- soak / steady-state baseline
.venv/bin/python run_workload.py --engine e6data --sequential --duration 5m -o results_e6_seq_5m.csv --log-file e6_seq_5m.log

# forever until Ctrl-C, random draw order
.venv/bin/python run_workload.py --engine e6data --sequential --repeat 0 --order random -o results_e6_seq_loop.csv

# with a per-query timeout, don't drain result sets
.venv/bin/python run_workload.py --engine e6data --sequential --timeout 120 --fetch one -o results_e6_seq_fast.csv

# with the engine's own planning/execution split beside the client number
.venv/bin/python run_workload.py --engine e6data --sequential --engine-metrics -o results_e6_seq.csv

# same baseline on Databricks -- directly comparable output
.venv/bin/python run_workload.py --engine databricks --sequential -o results_dbx_seq.csv --log-file dbx_seq.log

# same baseline on Snowflake, with its compile/execute split
.venv/bin/python run_workload.py --engine snowflake --sequential --engine-metrics -o results_sf_seq.csv

# no engine, no credentials -- sanity-check the pool
.venv/bin/python run_workload.py --dry-run --sequential
```

A single pass mixes cold and warm behaviour: the first pass over the pool pays
for cold caches, later passes don't. Use `--repeat 3` and read the later passes
when you want a stable service-time number.

### Closed loop (exactly N in flight)

```bash
# 2 queries in flight at all times, one pass over the pool
.venv/bin/python run_workload.py --engine e6data --concurrency 2 -o results_e6_c2.csv --log-file e6_c2.log

# 8 in flight, looping the pool for 5 minutes
.venv/bin/python run_workload.py --engine e6data --concurrency 8 --duration 5m -o results_e6_c8.csv

# sweep concurrency to find where throughput stops improving
for n in 1 2 4 8 16 32; do
  .venv/bin/python run_workload.py --engine e6data --concurrency $n -o results_c$n.csv
done
```

### Pattern mode (concurrent)

```bash
# the pattern in workload.csv, e6data
.venv/bin/python run_workload.py --engine e6data -w workload.csv -q queries.csv -o results_e6.csv --log-file e6.log

# 10 cycles, 40 connections pre-opened, capped concurrency
.venv/bin/python run_workload.py --engine e6data --repeat 10 --prewarm 40 --workers 64 -o results_e6_p10.csv

# bursty arrivals, shed load past 200 in flight
.venv/bin/python run_workload.py --engine e6data --arrival burst --max-inflight 200 -o results_e6_burst.csv

# Databricks, same pattern
.venv/bin/python run_workload.py --engine databricks -o results_dbx.csv --log-file dbx.log

# Snowflake, same pattern
.venv/bin/python run_workload.py --engine snowflake -o results_sf.csv --log-file sf.log
```

### Compare two result CSVs

```bash
.venv/bin/python -c "import csv,statistics as s;f=lambda p:[float(r['latency_ms']) for r in csv.DictReader(open(p)) if r['status']=='ok'];a,b=f('results_e6_seq2.csv'),f('results_e6.csv');print('seq p50 %.0f | conc p50 %.0f | %.1fx'%(s.median(a),s.median(b),s.median(b)/s.median(a)))"
```

Compare like with like — a warm sequential baseline against a cold pattern run
overstates the queueing penalty.

## Output

A per-second log on stderr while the run is in flight (also written to
`--log-file` if given):

```
   t  target   fired  started    done  inflight  fail  drop   avg_ms
   5      40      40       40      36         9     0     0      203
  10      60      60       41      38        27     0     0      197
```

`target` is what the pattern asked for that second and `fired` is what the
scheduler actually put on the wire — these should match. `started` is how many a
worker began executing. **When `started` falls behind `fired`, the bottleneck is
the worker pool, not the engine**, and the arrival pattern the engine sees is no
longer the one you asked for.

Then a summary and a per-query CSV (`results.csv`):

```
seq, cycle, second, query_index, query_name, scheduled_s, submitted_s,
started_s, finished_s, lag_ms, latency_ms, status, rows, query_id,
engine_queue_ms, engine_planning_ms, engine_exec_ms, engine_total_ms,
engine_cached, error
```

`scheduled_s` is when the pattern wanted the query to fire; `started_s` is when a
worker actually picked it up. **`lag_ms` is the gap between them** — the number
that tells you whether the run was valid.

**`latency_ms` is the end-to-end, client-perceived query time**: submit →
execute → drain the result set, measured in this process. It excludes the wait
for a pooled connection (that is in `lag_ms`) and, with `--fetch one|none`,
excludes the part of the result set never read. The `engine_*` columns are empty
unless `--engine-metrics` was passed.

### Engine-side timings

`--engine-metrics` adds the engine's own account of each query next to the
client's, so a slow query can be attributed rather than guessed at:

| Column | e6data | Databricks | Starburst | Snowflake |
|---|---|---|---|---|
| `engine_queue_ms` | `executionQueueingTime` | `queue_end_time_ms` minus the queue start; empty when no queue end is reported | `queuedTime` | `QUEUED_PROVISIONING_TIME` + `QUEUED_OVERLOAD_TIME` + `QUEUED_REPAIR_TIME` |
| `engine_planning_ms` | `parsing_time` | `compilation_time_ms` | `analysisTime` + `planningTime` | `COMPILATION_TIME` |
| `engine_exec_ms` | `total_query_time` | `execution_time_ms` | `executionTime` | `EXECUTION_TIME` |
| `engine_total_ms` | `totalClientQueryTime` | `total_time_ms` | `elapsedTime` | `TOTAL_ELAPSED_TIME` |
| `engine_cached` | `is_cached` | `result_from_cache` | *not reported* | *not reported* |

Two e6data field names are counterintuitive and worth knowing before you read
the CSV. **`total_query_time` is the execution slice, not the total** — it comes
back smaller than `parsingTime` on a query that plans slowly and runs fast, so
it cannot be a total. The engine's own end-to-end figure is
`totalClientQueryTime`, and the parts reconcile:

```
parsingTime + executionQueueingTime + total_query_time + ~250ms
    = totalClientQueryTime
```

measured across queries from 0.8s to 8s, with that last term constant to within
11ms — it is polling granularity, not error. `queuing_time` on the response is a
different wait from the planner's `executionQueueingTime` and reads 0 on a
cluster that is not queueing, so the planner value is the one recorded.

The columns line up one for one with the e6data console's query history, so a
row in the CSV can be checked against the UI:

| console column | CSV column |
|---|---|
| Duration | `engine_exec_ms` |
| Planning Time | `engine_planning_ms` |
| Queue Time | `engine_queue_ms` |
| Client Time | `engine_total_ms` |
| Cached | `engine_cached` |

Note that the console's **Duration is execution only**. A cold query can show a
2.9s Duration against a 22.5s Planning Time and a 26.0s Client Time — which is
the case the split exists to make visible, since `latency_ms` alone would report
that as a 26-second query.

On the Databricks side, `compilation_time_ms` and `execution_time_ms` are given
directly but queueing is not, so it is derived. The window **ends at
`queue_end_time_ms`, not at `query_compilation_start_timestamp`** — the latter
can be several hundred ms later, and using it counts warehouse setup as
queueing. It starts at `provisioning_queue_start_timestamp` (or
`overloading_queue_start_timestamp`), falling back to `query_start_time_ms` for
a warm query that entered no named queue but still reports a queue end. Derived
that way the parts reconcile against the engine's own total:

```
queue + compilation + execution  ≈  total_time_ms     (within ~20ms)
```

on a cold provisioning query (2273 + 2910 + 5392 vs 10593) and a warm one
(28 + 1082 + 2069 vs 3179) alike.

An empty cell means the engine did not report that number — it is never written
as a zero, so a blank is never mistaken for a measurement.

Where they come from differs by engine, and so does the cost:

- **e6data** — one `explain_analyse()` round trip per query, on the same cursor,
  taken *after* the latency clock has stopped. Asking for the split does not
  inflate the number being split, but it is an extra call per query: at high
  rates it is load the engine would not otherwise see.
- **Starburst** — queue and elapsed time ride along with the query responses
  in the Trino client protocol, so they cost nothing. Planning and execution
  are not in that payload and are read afterwards from the coordinator's
  `GET /v1/query/{queryId}`, one request per query. A coordinator that has
  already aged the query out of memory returns 404, and those rows keep only
  the free stats. Trino splits the planning phase into `analysisTime` (parse,
  resolve, check) and `planningTime` (optimise); neither alone is what the
  other engines call planning, so the column carries their sum.
- **Databricks** — nothing is asked during the run. Once it is over, the
  statement ids are looked up in the workspace query history
  (`GET /api/2.0/sql/history/queries`, `include_metrics=true`, 100 ids per
  request), using the same `DATABRICKS_HOST` / `DATABRICKS_TOKEN`. The history
  is eventually consistent, so the lookup retries a few times for queries that
  have not appeared yet. Requires a connector new enough to expose
  `cursor.query_id` (3.x+).
- **Snowflake** — also nothing during the run. Afterwards the query ids
  (`cursor.sfqid`) are matched against `INFORMATION_SCHEMA.QUERY_HISTORY`,
  which is current within seconds; `ACCOUNT_USAGE.QUERY_HISTORY` carries the
  same columns but can lag 45 minutes, which is no use at the end of a run.
  The table function's `RESULT_LIMIT` caps at 10000 rows *before* any `WHERE`
  is applied, so the lookup pages backwards through the history window and
  matches ids client-side rather than filtering in SQL — filtering there would
  silently drop rows on a run longer than the cap. Queueing is reported as
  three separate waits (provisioning, overloaded, repair) and the column
  carries their sum, since from the query's side all three are time spent not
  running.

No lookup path can fail a run: the queries have already been measured, and a
lookup that does not work just leaves those columns empty.

The summary gains a matching block, plus `outside the engine` — client-perceived
latency minus the engine's own total, i.e. transport, result fetch and driver
time:

```
Engine-reported (ms)  -- 25 of 25 queries
                            p50      p95      max
  queueing                    6       11       12
  planning                   22       38       39
  execution                  29       66       67
  engine total               50       80       82
  outside the engine          6        8       10
```

and two extra columns in the per-query breakdown (`plan p50`, `eng p50`).

## How the load is generated

Open-loop: queries fire on schedule whether or not earlier ones have finished, so
a slow engine shows up as rising latency and backlog rather than a silently
reduced request rate. Connections are pooled and reused across queries, so
latency reflects query execution rather than connection setup.

### Sizing the client for a rate

The queries in flight at a given rate are fixed by arithmetic, not by choice:
`concurrency = rate x latency`. 50 qps against 2s queries needs ~100 in flight;
if the engine slows to 10s under that load, it needs ~500. `--workers` caps both
the thread pool and the connection pool, so when it is below that number the run
silently becomes a `--workers`-concurrency test instead of the rate you asked
for.

The summary prints `Mean concurrency` for exactly this reason, and warns when the
run sat at the `--workers` ceiling or fired less than the pattern asked for. A
result with either warning describes the client, not the engine.

Latency is measured from the moment a connection is in hand, so an unwarmed pool
no longer charges connection setup to query time — verified at 50 qps against a
simulated 1.2s connect: measured p95 2005ms against a true query time of 2000ms.
Connection waits still show up in `lag_ms`, where they belong.

Two things to check before trusting a result:

- **Schedule lag.** If p95 lag climbs past a second, the requested rate was not
  actually delivered — you were bounded by `--workers` or by the engine, not by
  the pattern. The summary warns when this happens. Raise `--workers`, `--prewarm`
  enough connections, or lower the pattern.
- **The client.** At high rates a single Python process is itself a bottleneck
  (GIL, one thread parked per in-flight query). For very high QPS, run several
  processes with the same CSV rather than one with a huge `--workers`.

## Other engines

Four engines ship: `--engine e6data` (default), `--engine databricks`,
`--engine starburst` and `--engine snowflake`. Each is a `PooledEngine`
subclass supplying `_connect` and `run`; adding another means writing a
sibling class with the same two methods, a config dataclass, and a branch in
`main()`.

Starburst Galaxy and Enterprise are both driven through the Trino client.
Galaxy scopes privileges by role, so `STARBURST_ROLE` is passed through as
Trino's `system=ROLE{name}`, and Galaxy usernames often already carry the role
after a slash (`you@company.com/accountadmin`). Authenticate with either
`STARBURST_PASSWORD` (the Galaxy token) or `STARBURST_JWT`; `--sb-insecure`
drops TLS and auth entirely for a local Trino.

Snowflake takes the `orgname-account_name` identifier in `SNOWFLAKE_ACCOUNT`; a
pasted console URL is trimmed down to it, so `https://acme-prod.snowflakecomputing.com/`
works too. Snowflake is retiring single-factor password sign-in, so there are three ways
in and the password is the last resort: `SNOWFLAKE_PAT` (a programmatic access
token — handed to the connector as `token` under the
`PROGRAMMATIC_ACCESS_TOKEN` authenticator, *not* as a password),
`SNOWFLAKE_PRIVATE_KEY_PATH` pointing at a PEM key for key-pair auth (plus
`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` if it is encrypted — the connector already
depends on `cryptography`, so this needs no extra install), or
`SNOWFLAKE_PASSWORD` on an account that still permits it. Set more than one and
the token wins, then the key, then the password, so dropping a token into an
existing `.env` switches auth without having to clear the old value first. The
connection banner prints which one was used. **The result
cache is disabled by default**, as on Databricks: Snowflake answers a repeated
query from cache in milliseconds without waking the warehouse, which would hide
the thing a load test is measuring. Pass `--sf-use-cached-result` if you
specifically want to measure that path.
