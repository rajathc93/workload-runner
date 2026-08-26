"""
Intensive test suite for run_workload.py -- all three modes plus robustness.

In-process tests drive WorkloadRunner with simulated engines (fast, and they
exercise the real pooling/scheduling code). Subprocess tests cover argument
handling, exit codes, and whether the process actually terminates.

No real engine is contacted.
"""
import csv, io, os, subprocess, sys, tempfile, threading, time
import statistics as st

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRATCH = tempfile.mkdtemp(prefix="workload-runner-tests-")
sys.path.insert(0, REPO)
import run_workload as rw

PY = sys.executable
QUERIES = "%s/queries.csv" % REPO

PASS, FAIL = [], []


def check(name, ok, detail=""):
    (PASS if ok else FAIL).append(name)
    print("  %s %-58s %s" % ("PASS" if ok else "FAIL", name, detail))


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


class SimEngine:
    """Fixed-latency engine. Optionally fails or wedges on selected queries."""
    name = "sim"

    def __init__(self, seconds=0.05, fail_every=0, wedge=False):
        self.seconds, self.fail_every, self.wedge = seconds, fail_every, wedge
        self.n = 0
        self._lock = threading.Lock()

    def warmup(self, count): pass
    def cancel_all(self): return 0
    def close(self): pass

    def run(self, query, fetch, timeout):
        with self._lock:
            self.n += 1
            n = self.n
        if self.wedge:
            time.sleep(300)
        # Stamp before the work, exactly as the real drivers do. Deriving it
        # afterwards (now - seconds) shifts every start later by this method's
        # own overhead and invents gaps between queries that never happened.
        exec_started = time.monotonic()
        time.sleep(self.seconds)
        if self.fail_every and n % self.fail_every == 0:
            raise RuntimeError("simulated engine failure")
        return {"rows": 7, "query_id": "q%d" % n, "exec_started": exec_started}


def make_args(extra):
    args = rw.build_parser().parse_args(["--dry-run", "-o", "/dev/null"] + extra)
    if args.repeat is None:
        args.repeat = 0 if args.duration else 1
    args.timeout = args.timeout or None
    return args


def run_mode(extra, engine=None, timeline_path=None):
    args = make_args(extra)
    timeline = rw.parse_workload_csv(timeline_path) if timeline_path else None
    runner = rw.WorkloadRunner(engine or SimEngine(), rw.load_queries(QUERIES),
                               timeline, args)
    runner.run()
    return runner


def write_pattern(path, qps, seconds):
    with open(path, "w") as fh:
        fh.write("second,queries\n")
        for i in range(1, seconds + 1):
            fh.write("%d,%d\n" % (i, qps))
    return path


def inflight_profile(results, steady_for=0):
    """
    Exact time-weighted distribution of how many queries were in flight.

    steady_for=N measures the steady state only, trimming both ends: the run
    up to the moment the Nth slot has started its first query (slots come up
    one at a time) and the tail after the last query is handed out (nothing
    left to keep every slot busy). Neither says anything about whether the
    mode holds N while there is work.
    """
    iv = [(r.started, r.finished) for r in results if r.status == "ok"]
    if not iv:
        return {}, 0
    if steady_for:
        starts = sorted(s for s, _ in iv)
        if len(starts) <= steady_for:
            return {}, 0
        lo, hi = starts[steady_for - 1], starts[-1]
        iv = [(max(s, lo), min(f, hi)) for s, f in iv if s < hi and f > lo]
        if not iv or hi <= lo:
            return {}, 0
    ev = sorted([(s, 1) for s, _ in iv] + [(f, -1) for _, f in iv])
    cur, prev, at = 0, ev[0][0], {}
    for t, d in ev:
        if t > prev:
            at[cur] = at.get(cur, 0) + (t - prev)
        cur += d
        prev = t
    return at, max(at) if at else 0


def cli(extra, timeout=90):
    """Run the real CLI, return (exit code, stdout, stderr, seconds)."""
    t = time.monotonic()
    p = subprocess.run([PY, "%s/run_workload.py" % REPO] + extra,
                       capture_output=True, text=True, timeout=timeout, cwd=REPO)
    return p.returncode, p.stdout, p.stderr, time.monotonic() - t


# --------------------------------------------------------------------------- #
print("\n== 1. duration parsing ==")
# --------------------------------------------------------------------------- #
for text, want in [("300", 300), ("90s", 90), ("5m", 300), ("1h30m", 5400),
                   ("0.5m", 30), ("2h", 7200), ("0", 0)]:
    check("parse %-6s = %ss" % (text, want), rw.parse_duration(text) == want)
for bad in ["5x", "abc", "1h30", "", "-5s"]:
    try:
        rw.parse_duration(bad)
        check("reject %r" % bad, False, "accepted a bad value")
    except Exception:
        check("reject %r" % bad, True)

# --------------------------------------------------------------------------- #
print("\n== 2. input parsing ==")
# --------------------------------------------------------------------------- #
p = "%s/wl_variants.csv" % SCRATCH
open(p, "w").write("second,queries\n1,10\n2,20\n2,5\n5,3\n")
tl = rw.parse_workload_csv(p)
check("duplicate seconds summed", dict(tl).get(2) == 25, "second 2 -> %s" % dict(tl).get(2))
check("gaps preserved as idle", dict(tl).get(3) is None and dict(tl).get(5) == 3)

open(p, "w").write("1 10\n2 20\n")
check("whitespace-separated pattern", dict(rw.parse_workload_csv(p)) == {1: 10, 2: 20})

qp = "%s/q_variants.csv" % SCRATCH
open(qp, "w").write('query_alias,query\na,"SELECT 1;"\nb,"SELECT\n  2"\n')
qs = rw.load_queries(qp)
check("trailing semicolon stripped", qs[0].sql == "SELECT 1")
check("multi-line SQL in quoted cell", "\n" in qs[1].sql)

open(qp, "w").write("name\tsql\na\tSELECT 1, 2\n")
check("tab-separated detected", rw.load_queries(qp)[0].sql == "SELECT 1, 2")

# --------------------------------------------------------------------------- #
print("\n== 3. sequential mode ==")
# --------------------------------------------------------------------------- #
r = run_mode(["--sequential"])
pool = len(rw.load_queries(QUERIES))
check("one pass runs the pool exactly once", len(r.results) == pool,
      "%d results" % len(r.results))
check("all succeeded", all(x.status == "ok" for x in r.results))
at, mx = inflight_profile(r.results)
check("never more than 1 in flight", mx == 1, "max=%d" % mx)
ordered = sorted(r.results, key=lambda x: x.started)
overlaps = sum(1 for a, b in zip(ordered, ordered[1:]) if b.started < a.finished - 1e-6)
check("strictly serial, no overlap", overlaps == 0, "%d overlaps" % overlaps)
check("round-robin covered every query once",
      sorted(x.query_index for x in r.results) == list(range(pool)))

r = run_mode(["--sequential", "--repeat", "3"])
check("--repeat 3 runs the pool 3x", len(r.results) == 3 * pool, "%d" % len(r.results))

t = time.monotonic()
r = run_mode(["--sequential", "--duration", "3s"])
el = time.monotonic() - t
check("--duration stops on the clock", 2.5 < el < 6.0, "%.1fs" % el)
check("--duration let the last query finish",
      all(x.finished > 0 for x in r.results))

r = run_mode(["--sequential", "--order", "random"])
check("--order random still runs a full pass", len(r.results) == pool)

# --------------------------------------------------------------------------- #
print("\n== 4. closed-loop mode (--concurrency N) ==")
# --------------------------------------------------------------------------- #
for n in (1, 2, 4, 8, 16):
    # Enough passes that every slot runs several queries: with 25 queries and
    # 16 slots a single pass is barely one query each, which measures slot
    # start-up stagger rather than whether the mode holds N.
    passes = max(1, (4 * n) // len(rw.load_queries(QUERIES)) + 1)
    r = run_mode(["--concurrency", str(n), "--repeat", str(passes)],
                 engine=SimEngine(seconds=0.08))
    at, mx = inflight_profile(r.results)
    total = sum(at.values())
    held = at.get(n, 0) / total * 100 if total else 0
    check("N=%-2d never exceeds N in flight" % n, mx <= n, "max=%d" % mx)
    counts = {}
    for x in r.results:
        counts[x.query_index] = counts.get(x.query_index, 0) + 1
    check("N=%-2d every query run an equal number of times" % n,
          len(counts) == pool and len(set(counts.values())) == 1,
          "%d queries, %sx each" % (len(r.results), set(counts.values())))
    # Measure only while there was still work to hand out; after the last
    # query is issued the slots legitimately drain.
    at2, _ = inflight_profile(r.results, steady_for=n)
    total2 = sum(at2.values())
    held2 = at2.get(n, 0) / total2 * 100 if total2 else 0
    check("N=%-2d holds exactly N in steady state" % n, held2 > 98,
          "%.1f%% of the time at exactly %d" % (held2, n))

r = run_mode(["--concurrency", "4", "--repeat", "2"], engine=SimEngine(seconds=0.05))
counts = {}
for x in r.results:
    counts[x.query_index] = counts.get(x.query_index, 0) + 1
check("--repeat 2 runs every query exactly twice",
      len(r.results) == 2 * pool and set(counts.values()) == {2},
      "%d results" % len(r.results))

t = time.monotonic()
r = run_mode(["--concurrency", "4", "--duration", "3s"], engine=SimEngine(seconds=0.05))
el = time.monotonic() - t
check("--concurrency + --duration stops on the clock", 2.5 < el < 6.0, "%.1fs" % el)
check("--concurrency + --duration loops the pool", len(r.results) > pool,
      "%d queries" % len(r.results))

r = run_mode(["--concurrency", "3", "--order", "random"], engine=SimEngine(seconds=0.02))
check("--order random works in closed loop", len(r.results) == pool)

# throughput should track N / latency
lat = 0.1
for n in (2, 5):
    r = run_mode(["--concurrency", str(n), "--repeat", "2"],
                 engine=SimEngine(seconds=lat))
    wall = max(x.finished for x in r.results) - min(x.started for x in r.results)
    qps = len(r.results) / wall
    check("N=%d throughput ~ N/latency (%.0f q/s)" % (n, n / lat),
          abs(qps - n / lat) / (n / lat) < 0.35, "measured %.1f q/s" % qps)

# --------------------------------------------------------------------------- #
print("\n== 5. pattern mode ==")
# --------------------------------------------------------------------------- #
for qps, secs in [(1, 5), (5, 5), (50, 5)]:
    path = write_pattern("%s/wl_%d.csv" % (SCRATCH, qps), qps, secs)
    r = run_mode(["--workers", "512"], engine=SimEngine(seconds=0.2),
                 timeline_path=path)
    fire = [(x.submitted - x.scheduled) * 1000 for x in r.results]
    check("%2d qps fires the exact query count" % qps,
          len(r.results) == qps * secs, "%d of %d" % (len(r.results), qps * secs))
    check("%2d qps holds the schedule (fire lag p95)" % qps,
          rw.percentile(fire, 95) < 150,
          "p95 %.0fms" % rw.percentile(fire, 95))

path = write_pattern("%s/wl_arr.csv" % SCRATCH, 20, 3)
for mode in ("even", "burst", "poisson"):
    r = run_mode(["--arrival", mode, "--workers", "256"],
                 engine=SimEngine(seconds=0.05), timeline_path=path)
    check("arrival=%-7s fires the exact count" % mode, len(r.results) == 60,
          "%d" % len(r.results))

r = run_mode(["--workers", "256", "--repeat", "2"], engine=SimEngine(seconds=0.05),
             timeline_path=path)
check("--repeat 2 doubles the cycle", len(r.results) == 120, "%d" % len(r.results))

r = run_mode(["--workers", "256", "--max-inflight", "5"],
             engine=SimEngine(seconds=0.5), timeline_path=path)
dropped = [x for x in r.results if x.status == "dropped"]
check("--max-inflight sheds load", len(dropped) > 0, "%d dropped" % len(dropped))
at, mx = inflight_profile(r.results)
check("--max-inflight caps queries in flight", mx <= 5, "max=%d" % mx)

# --------------------------------------------------------------------------- #
print("\n== 6. measurement correctness ==")
# --------------------------------------------------------------------------- #


class SlowConnectEngine(rw.PooledEngine):
    """Real pooling path with an expensive connect, like e6data auth."""
    name = "slow-connect"

    class _Cur:
        def __init__(self, q): self.q = q
        def execute(self, sql): time.sleep(self.q); return "id"
        def fetchall_buffer(self): return []
        def fetchone(self): return None
        def clear(self): pass
        def cancel(self): pass
        rowcount = 1

    class _Conn:
        def close(self): pass

    def __init__(self, max_connections, connect_s, query_s):
        super().__init__(max_connections)
        self.connect_s, self.query_s = connect_s, query_s

    def _connect(self):
        time.sleep(self.connect_s)
        return self._Conn(), self._Cur(self.query_s)

    def run(self, query, fetch, timeout):
        conn, cursor = handle = self._acquire()
        exec_started = time.monotonic()
        self._begin(cursor)
        try:
            cursor.execute(query.sql)
            return {"rows": 1, "query_id": "x", "exec_started": exec_started}
        finally:
            self._end(cursor)
            self._release(handle, True)


path = write_pattern("%s/wl_conn.csv" % SCRATCH, 20, 3)
eng = SlowConnectEngine(64, connect_s=0.8, query_s=0.3)
r = run_mode(["--workers", "64"], engine=eng, timeline_path=path)
lats = [x.latency * 1000 for x in r.results if x.status == "ok"]
check("latency excludes connection setup",
      rw.percentile(lats, 95) < 450,
      "p95 %.0fms against a 300ms query + 800ms connect" % rw.percentile(lats, 95))
lags = [x.lag * 1000 for x in r.results if x.status == "ok"]
check("connection wait shows up in lag instead", max(lags) > 200,
      "max lag %.0fms" % max(lags))

r = run_mode(["--sequential"], engine=SimEngine(seconds=0.05, fail_every=5))
errs = [x for x in r.results if x.status == "error"]
check("engine errors recorded per query", len(errs) == 5, "%d errors" % len(errs))
check("error text captured", all(x.error for x in errs))

# --------------------------------------------------------------------------- #
print("\n== 7. CLI, output files, exit codes ==")
# --------------------------------------------------------------------------- #
out, log = "%s/cli.csv" % SCRATCH, "%s/cli.log" % SCRATCH
code, so, se, el = cli(["--dry-run", "--sequential", "-o", out, "--log-file", log])
check("exit 0 when everything succeeds", code == 0, "exit=%d" % code)
rows = list(csv.DictReader(open(out)))
check("results CSV row count matches", len(rows) == pool, "%d rows" % len(rows))
expect = ["seq", "cycle", "second", "query_index", "query_name", "scheduled_s",
          "submitted_s", "started_s", "finished_s", "lag_ms", "latency_ms",
          "status", "rows", "query_id", "engine_queue_ms", "engine_planning_ms",
          "engine_exec_ms", "engine_total_ms", "engine_cached", "error"]
check("results CSV header unchanged", list(rows[0].keys()) == expect)
check("statuses are valid", set(r["status"] for r in rows) <= {"ok", "error", "dropped"})
check("engine metric cells blank when not collected",
      all(r["engine_planning_ms"] == "" and r["engine_cached"] == "" for r in rows))

code, so, se, el = cli(["--dry-run", "--sequential", "--engine-metrics", "-o", out])
check("--engine-metrics ignored on dry-run", code == 0 and "needs a real engine" in so)
text = open(log).read()
check("log has run start stamp", "# run start" in text)
check("log has run end stamp", "# run end" in text)
check("summary reports mean concurrency", "Mean concurrency" in so)

code, so, se, el = cli(["--dry-run", "--concurrency", "3", "-o", out, "--log-file", log])
check("closed loop exits 0", code == 0, "exit=%d" % code)
check("closed loop log stamped with mode", "concurrency=3" in open(log).read())

code, so, se, el = cli(["--dry-run", "--sequential", "--concurrency", "2"])
check("--sequential + --concurrency rejected", code != 0 and "different modes" in (so + se))

code, so, se, el = cli(["--dry-run", "--concurrency", "-1"])
check("negative --concurrency rejected", code != 0)

code, so, se, el = cli(["--dry-run", "--duration", "bogus"])
check("bad --duration rejected", code != 0)

path = write_pattern("%s/wl_warn.csv" % SCRATCH, 50, 4)
code, so, se, el = cli(["--dry-run", "-w", path, "--workers", "6", "-o", out])
check("warns when --workers shaped the run", "--workers ceiling" in so)
# A starved worker pool does NOT stop the generator: pool.submit() never
# blocks, so queries go on the wire on time and then queue. The tells are the
# workers ceiling and the schedule lag, not the submit lag.
check("starved client still fired on schedule (submit lag small)",
      "Submit lag" in so and "generator itself fell behind" not in so)
check("starved client flagged by schedule lag", "p95 lag > 1s" in so)

code, so, se, el = cli(["--dry-run", "-w", path, "--workers", "512", "-o", out])
check("no false warning when the client kept up",
      "--workers ceiling" not in so and "generator itself fell behind" not in so,
      "warnings: %s" % [l.strip() for l in so.splitlines() if l.strip().startswith("!")])
check("submit lag reported and small when the schedule was held",
      "Submit lag" in so)

# --------------------------------------------------------------------------- #
print("\n== 7b. engine-reported metrics ==")
# --------------------------------------------------------------------------- #


class MetricEngine(SimEngine):
    """Engine that reports its own timings, as the e6data driver does."""
    name = "metric-sim"

    def __init__(self, seconds=0.05, extra=0.05):
        super().__init__(seconds=seconds)
        self.extra = extra   # cost of the metrics round trip itself

    def run(self, query, fetch, timeout):
        exec_started = time.monotonic()
        time.sleep(self.seconds)
        exec_finished = time.monotonic()
        time.sleep(self.extra)   # the explain_analyse() round trip
        return {"rows": 7, "query_id": "q", "exec_started": exec_started,
                "exec_finished": exec_finished,
                "metrics": {"engine_queue_ms": 5.0, "engine_planning_ms": 12.0,
                            "engine_exec_ms": None, "engine_total_ms": 30.0,
                            "engine_cached": False}}


r = run_mode(["--sequential"], engine=MetricEngine(seconds=0.05, extra=0.05))
check("engine metrics land on the result",
      all(x.engine_planning_ms == 12.0 and x.engine_total_ms == 30.0
          for x in r.results))
lats = [x.latency * 1000 for x in r.results]
check("metrics round trip stays out of latency", max(lats) < 90,
      "max %.0fms against a 50ms query + 50ms metrics call" % max(lats))

mout = "%s/metrics.csv" % SCRATCH
rw.write_results(mout, r.results)
mrows = list(csv.DictReader(open(mout)))
check("engine columns written", mrows[0]["engine_planning_ms"] == "12.0"
      and mrows[0]["engine_queue_ms"] == "5.0" and mrows[0]["engine_cached"] == "0")
check("unreported metric stays blank, not zero", mrows[0]["engine_exec_ms"] == "")

buf = io.StringIO()
_stdout = sys.stdout
sys.stdout = buf
try:
    rw.print_summary(r.results, wall=5.0)
finally:
    sys.stdout = _stdout
text = buf.getvalue()
check("summary prints the engine split", "Engine-reported" in text
      and "planning" in text and "outside the engine" in text)
check("per-query table gains engine columns", "plan p50" in text
      and "eng p50" in text)

# Databricks history mapping, without touching a workspace.
info = {"query_id": "abc", "query_start_time_ms": 999_000, "metrics": {
    "total_time_ms": 900, "compilation_time_ms": 300, "execution_time_ms": 500,
    "result_from_cache": False, "provisioning_queue_start_timestamp": 1_000_000,
    "queue_end_time_ms": 1_000_400,
    # Later than the queue end by design: compilation start would overstate
    # the queue by counting warehouse setup, which is the bug this pins.
    "query_compilation_start_timestamp": 1_000_950}}
m = rw._dbx_metrics(info)
check("databricks metrics mapped", m["engine_planning_ms"] == 300.0
      and m["engine_exec_ms"] == 500.0 and m["engine_total_ms"] == 900.0
      and m["engine_queue_ms"] == 400.0,
      "queue=%r" % m["engine_queue_ms"])
m2 = rw._dbx_metrics({"query_id": "x", "metrics": {"total_time_ms": 10}})
check("no queue stamps means no queue time", m2["engine_queue_ms"] is None
      and m2["engine_cached"] is None)
# A warm query parks in no named queue but still reports a queue end.
m3 = rw._dbx_metrics({"query_id": "y", "query_start_time_ms": 500_000,
                      "metrics": {"total_time_ms": 60, "queue_end_time_ms": 500_028}})
check("queue measured from query start when no queue was named",
      m3["engine_queue_ms"] == 28.0, "queue=%r" % m3["engine_queue_ms"])


# The history lookup itself, against a stand-in workspace: one query is only
# published on the second attempt, which is the eventual-consistency case.
class FakeResponse:
    def __init__(self, payload): self.payload = payload
    def raise_for_status(self): pass
    def json(self): return self.payload


class FakeRequests:
    def __init__(self, late): self.late, self.calls = late, 0
    def get(self, url, headers=None, params=None, timeout=None):
        self.calls += 1
        asked = [v for k, v in params if k == "filter_by.statement_ids"]
        rows = [{"query_id": q, "metrics": {"total_time_ms": 100,
                                            "compilation_time_ms": 20,
                                            "execution_time_ms": 70}}
                for q in asked if not (q == self.late and self.calls == 1)]
        return FakeResponse({"res": rows, "has_next_page": False})


fake = FakeRequests(late="qid-2")
sys.modules["requests"] = fake
try:
    res = [rw.Result(seq=i, cycle=0, second=0, query_index=i, query_name="q%d" % i,
                     scheduled=0, submitted=0, started=0, finished=0.1,
                     status="ok", query_id="qid-%d" % i) for i in range(3)]
    res.append(rw.Result(seq=9, cycle=0, second=0, query_index=9, query_name="bad",
                         scheduled=0, submitted=0, started=0, finished=0.1,
                         status="error", query_id="qid-9"))
    cfg = rw.DatabricksConfig(host="example.cloud.databricks.com",
                              http_path="/sql/1.0/warehouses/x", token="t")
    filled, wanted, problem = rw.fetch_databricks_metrics(cfg, res, attempts=2, wait=0)
finally:
    del sys.modules["requests"]
check("databricks history fills every successful query",
      filled == 3 and wanted == 3 and not problem,
      "filled=%d wanted=%d problem=%r" % (filled, wanted, problem))
check("history retried for the query that lagged",
      res[2].engine_exec_ms == 70.0 and fake.calls == 2, "%d calls" % fake.calls)
check("failed queries are not looked up", res[3].engine_total_ms is None)

sys.modules["requests"] = FakeRequests(late="qid-0")
try:
    res2 = [rw.Result(seq=0, cycle=0, second=0, query_index=0, query_name="q",
                      scheduled=0, submitted=0, started=0, finished=0.1,
                      status="ok", query_id="qid-0")]
    filled2, wanted2, problem2 = rw.fetch_databricks_metrics(cfg, res2, attempts=1, wait=0)
finally:
    del sys.modules["requests"]
check("missing history reported, never raised",
      filled2 == 0 and "missing from the query history" in problem2, problem2)

# --------------------------------------------------------------------------- #
print("\n== 8. robustness: wedged queries must not hang the process ==")
# --------------------------------------------------------------------------- #
wedge_script = "%s/wedge.py" % SCRATCH
open(wedge_script, "w").write('''
import sys, time
sys.path.insert(0, "%s")
import run_workload as rw
rw.DryRunEngine.run = lambda self, q, f, t: time.sleep(300)
sys.exit(rw.main(sys.argv[1:]))
''' % REPO)

for label, extra in [
    ("pattern", ["-w", "%s/wl_1.csv" % SCRATCH, "--duration", "2s"]),
    ("closed loop", ["--concurrency", "3", "--duration", "2s"]),
]:
    t = time.monotonic()
    try:
        p = subprocess.run([PY, wedge_script, "--dry-run", "--drain-timeout", "4s",
                            "-o", "/dev/null"] + extra,
                           capture_output=True, text=True, timeout=40, cwd=REPO)
        el = time.monotonic() - t
        check("%s exits despite wedged queries" % label, el < 20, "%.1fs" % el)
    except subprocess.TimeoutExpired:
        check("%s exits despite wedged queries" % label, False, "still hanging at 40s")

# --------------------------------------------------------------------------- #
print("\n" + "=" * 72)
print("%d passed, %d failed" % (len(PASS), len(FAIL)))
if FAIL:
    print("\nFAILURES:")
    for f in FAIL:
        print("  -", f)
print("=" * 72)
sys.exit(1 if FAIL else 0)
