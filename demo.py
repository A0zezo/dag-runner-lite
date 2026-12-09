"""Run one pipeline sequentially and in parallel, with a flaky task and a broken branch."""
import time

from dagrunner import DAG, Task


def make_stage(name, seconds):
    def run(ctx):
        time.sleep(seconds)
        ctx[name] = True
    return run


pipeline = [
    Task("extract", make_stage("extract", 0.06)),
    Task("clean", make_stage("clean", 0.04), depends_on=("extract",)),
    Task("enrich", make_stage("enrich", 0.04), depends_on=("extract",)),
    Task("features", make_stage("features", 0.05), depends_on=("clean", "enrich")),
    Task("train", make_stage("train", 0.03), depends_on=("features",)),
]

dag = DAG([Task(t.name, t.fn, t.depends_on) for t in pipeline])
print("run order:", " -> ".join(dag.order))

t0 = time.perf_counter()
ctx, results = dag.run()
serial = time.perf_counter() - t0
print(f"\nsequential wall time: {serial * 1000:.0f} ms")
print(dag.report(results))

dag2 = DAG([Task(t.name, t.fn, t.depends_on) for t in pipeline])
t0 = time.perf_counter()
ctx, results = dag2.run(parallel=True, max_workers=4)
par = time.perf_counter() - t0
print(f"\nparallel wall time:   {par * 1000:.0f} ms  (speedup {serial / par:.2f}x)")

# ---- flaky task: two failures then success ----
attempts = {"n": 0}


def flaky(ctx):
    attempts["n"] += 1
    if attempts["n"] <= 2:
        raise ConnectionError("upstream 503")
    ctx["flaky_ok"] = True


dag3 = DAG([Task("fetch", flaky, retries=3, retry_delay=0.01, sleep=lambda s: None),
            Task("load", make_stage("load", 0.0), depends_on=("fetch",))])
ctx, results = dag3.run()
print("\n== retries")
print(dag3.report(results))

# ---- broken branch ----
def broken(ctx):
    raise ValueError("schema changed")


dag4 = DAG([Task("load", make_stage("load", 0.0)),
            Task("transform", broken, depends_on=("load",), retries=1, sleep=lambda s: None),
            Task("publish", make_stage("publish", 0.0), depends_on=("transform",))])
ctx, results = dag4.run()
print("\n== failure propagates")
print(dag4.report(results))
