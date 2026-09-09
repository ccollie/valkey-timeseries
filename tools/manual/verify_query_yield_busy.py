"""Manual verification for `ts-query-yield-interval-ms` (remediation plan §2.8a).

Not part of the pytest suite: making the -BUSY race reliable needs a query that runs for
hundreds of milliseconds, which needs a dataset far larger than the suite can seed (2000
series x 200 samples answers in ~4 ms). Run this by hand when touching the yield path or
when qualifying a new Valkey release.

What it establishes: while a yielding TS.MRANGE holds the main thread, a concurrent DEL is
refused with -BUSY rather than executing. That refusal is what makes yielding safe at all --
the materialization loop holds raw `*const TimeSeries` pointers into the keyspace (see
`SeriesGuard` in src/series/guard.rs), so a DEL that *did* execute would leave them dangling.

`busy-reply-threshold` is set to 1ms because RM_Yield only processes events once that
threshold has elapsed; at the 5s default a short query never reaches the yield at all.

The query runs inside MULTI/EXEC: outside one, a read this size is copied and decoded off the
main thread, where there is nothing to yield.

Expected output:
    yield= 0ms ... DEL EXECUTED              <- no yield, command merely queued
    yield= 1ms ... DEL -BUSY/REJECTED: BUSY TSDB: a time series query is in progress

Usage: python3 tools/manual/verify_query_yield_busy.py
(build the release module first: cargo build --release --features enable-system-alloc)
"""
import subprocess, time, threading
import valkey

import os, sys, glob

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SRV = os.environ.get("VALKEY_SERVER_PATH") or next(
    iter(sorted(glob.glob(f"{ROOT}/tests/build/binaries/*/valkey-server"), reverse=True)), None
)
MOD = os.environ.get("MODULE_PATH") or next(
    (m for ext in ("dylib", "so")
     for m in glob.glob(f"{ROOT}/target/release/libvalkey_timeseries.{ext}")),
    None,
)
if not SRV or not MOD:
    sys.exit("need a valkey-server and a built module (VALKEY_SERVER_PATH / MODULE_PATH)")
SERIES, SAMPLES = 600, 20000

def usec(c):
    info = c.execute_command("INFO", "commandstats")
    row = info.get("cmdstat_ts.mrange") if isinstance(info, dict) else None
    return row["usec"] if row else 0

def run(yield_ms):
    port = 7820 + yield_ms
    p = subprocess.Popen([SRV, "--port", str(port), "--save", "", "--loadmodule", MOD,
                          "--busy-reply-threshold", "1"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.5)
    try:
        c = valkey.Valkey(port=port); c.ping()
        print("  busy-reply-threshold =", c.execute_command("CONFIG","GET","busy-reply-threshold"))
        pipe = c.pipeline(transaction=False)
        for i in range(SERIES):
            pipe.execute_command("TS.CREATE", f"k{i}", "LABELS", "job", "api")
        pipe.execute()
        for i in range(SERIES):
            pipe = c.pipeline(transaction=False)
            for t in range(SAMPLES):
                pipe.execute_command("TS.ADD", f"k{i}", 1000 + t, float(t))
            pipe.execute()
        c.execute_command("CONFIG", "SET", "ts.ts-query-yield-interval-ms", yield_ms)

        QUERY = ("TS.MRANGE", "-", "+", "AGGREGATION", "avg", "100000000", "FILTER", "job=api")
        before = usec(c); res = {}
        t0 = time.time()
        def q():
            cc = valkey.Valkey(port=port)
            tx = cc.pipeline(transaction=True)
            tx.execute_command(*QUERY)
            r = tx.execute()[0]
            res["end"] = (time.time()-t0)*1000; res["n"] = len(r)
        th = threading.Thread(target=q); th.start()
        time.sleep(0.005)
        probe = valkey.Valkey(port=port)
        outs = []
        for cmd in [("DEL","k0"), ("FLUSHALL",)]:
            try:
                probe.execute_command(*cmd); outs.append((cmd[0], "EXECUTED"))
            except valkey.exceptions.ResponseError as e:
                outs.append((cmd[0], f"-BUSY/REJECTED: {str(e)[:50]}"))
            except Exception as e:
                outs.append((cmd[0], f"{type(e).__name__}: {str(e)[:40]}"))
        pend = (time.time()-t0)*1000
        th.join()
        server_ms = (usec(c)-before)/1000.0
        print(f"  yield={yield_ms:>2}ms | server {server_ms:6.0f}ms | probes done@{pend:6.0f}ms | series={res['n']}")
        for n,o in outs: print(f"      {n:9} {o}")
    finally:
        p.terminate(); p.wait()

print(f"{SERIES} series x {SAMPLES} samples, busy-reply-threshold=1ms")
for y in (0, 1):
    run(y)
