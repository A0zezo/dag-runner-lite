# dag-runner-lite

A small DAG runner for data and build pipelines: tasks declare dependencies, the runner works out
the order, retries what it is told to retry, skips anything whose upstream failed, and can run
independent branches on a thread pool. It reports per-task status, attempts and wall time.

It is a runner, not a scheduler: one DAG, one process, no persistence, no cron.

## Layout

```
dagrunner/runner.py     Task, DAG, topological order, retries, sequential and parallel execution
tests/test_runner.py    9 tests, including cycle detection and a timing check that branches overlap
demo.py                 the runs whose output is below
```

## Run it

```
pip install -r requirements.txt
python demo.py
python -m pytest -q
```

## Real output

`python demo.py`:

```
run order: extract -> clean -> enrich -> features -> train

sequential wall time: 220 ms
5/5 tasks ok
extract      ok       attempts=1    60.0 ms
clean        ok       attempts=1    40.1 ms
enrich       ok       attempts=1    40.1 ms
features     ok       attempts=1    50.1 ms
train        ok       attempts=1    30.1 ms

parallel wall time:   189 ms  (speedup 1.17x)

== retries
2/2 tasks ok
fetch        ok       attempts=3     0.0 ms
load         ok       attempts=1     0.0 ms

== failure propagates
1/3 tasks ok
load         ok       attempts=1     0.0 ms
transform    failed   attempts=2     0.0 ms (ValueError: schema changed)
publish      skipped  attempts=0     0.0 ms (upstream failed: ['transform'])
```

`python -m pytest -q`:

```
9 passed in 0.06s
```

## What the numbers say

- The same five-stage pipeline takes 220 ms sequentially and 189 ms with `max_workers=4`, a 1.17x
  speedup. That is what the shape allows: `extract` (60 ms) then `features` (50 ms) then `train`
  (30 ms) are on the critical path and only `clean` and `enrich` can overlap.
- A task that fails twice and succeeds on the third attempt is recorded as `attempts=3`, and its
  downstream task still runs.
- When a task fails after its retries, the dependent task is marked `skipped` with the upstream
  name in the reason, and the run continues to a report instead of raising.

## Limits

- Threads, not processes: good for IO-bound stages, useless for CPU-bound numpy work because of the
  GIL. Swap the executor if you need processes.
- Parallel mode polls the futures every 1 ms, which is fine for a handful of tasks and wasteful for
  hundreds.
- No persistence, no resume, no task timeouts, no cancellation. A hung task hangs the run.
- Cycles are detected at construction time by the topological sort, not while running.
