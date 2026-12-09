import time

import pytest

from dagrunner import DAG, CycleError, Task


def recorder():
    calls = []

    def make(name, fail_times=0):
        state = {"n": 0}

        def fn(context):
            state["n"] += 1
            if state["n"] <= fail_times:
                raise RuntimeError(f"{name} not ready")
            calls.append(name)
            context[name] = state["n"]
            return state["n"]

        return fn

    return calls, make


def test_topological_order_respects_dependencies():
    calls, make = recorder()
    dag = DAG([
        Task("load", make("load")),
        Task("transform", make("transform"), depends_on=("load",)),
        Task("validate", make("validate"), depends_on=("load",)),
        Task("report", make("report"), depends_on=("transform", "validate")),
    ])
    context, results = dag.run()
    assert dag.order.index("load") < dag.order.index("transform")
    assert dag.order.index("transform") < dag.order.index("report")
    assert [r.status for r in results] == ["ok"] * 4
    assert set(context) == {"load", "transform", "validate", "report"}


def test_cycle_is_detected():
    _, make = recorder()
    with pytest.raises(CycleError):
        DAG([
            Task("a", make("a"), depends_on=("c",)),
            Task("b", make("b"), depends_on=("a",)),
            Task("c", make("c"), depends_on=("b",)),
        ])


def test_unknown_dependency_raises():
    _, make = recorder()
    with pytest.raises(KeyError):
        DAG([Task("a", make("a"), depends_on=("missing",))])


def test_duplicate_names_raise():
    _, make = recorder()
    with pytest.raises(ValueError):
        DAG([Task("a", make("a")), Task("a", make("a"))])


def test_retries_until_success():
    calls, make = recorder()
    dag = DAG([Task("flaky", make("flaky", fail_times=2), retries=3, retry_delay=0.0,
                    sleep=lambda s: None)])
    _, results = dag.run()
    assert results[0].status == "ok"
    assert results[0].attempts == 3


def test_failure_after_retries_skips_downstream():
    calls, make = recorder()
    dag = DAG([
        Task("bad", make("bad", fail_times=5), retries=2, sleep=lambda s: None),
        Task("after", make("after"), depends_on=("bad",)),
    ])
    _, results = dag.run()
    assert results[0].status == "failed"
    assert results[0].attempts == 3
    assert "not ready" in results[0].error
    assert results[1].status == "skipped"
    assert calls == []


def test_context_is_shared_between_tasks():
    def first(ctx):
        ctx["value"] = 21

    def second(ctx):
        ctx["doubled"] = ctx["value"] * 2

    dag = DAG([Task("first", first), Task("second", second, depends_on=("first",))])
    context, _ = dag.run()
    assert context == {"value": 21, "doubled": 42}


def test_parallel_run_keeps_dependencies_and_overlaps_independent_branches():
    timings = {}

    def slow_a(ctx):
        timings["a_start"] = time.perf_counter()
        time.sleep(0.05)
        timings["a_end"] = time.perf_counter()
        ctx["a"] = True

    def slow_b(ctx):
        timings["b_start"] = time.perf_counter()
        time.sleep(0.05)
        timings["b_end"] = time.perf_counter()
        ctx["b"] = True

    def join(ctx):
        assert ctx.get("a") and ctx.get("b")
        ctx["joined"] = True

    dag = DAG([Task("a", slow_a), Task("b", slow_b), Task("join", join, depends_on=("a", "b"))])
    t0 = time.perf_counter()
    context, results = dag.run(parallel=True, max_workers=2)
    wall = time.perf_counter() - t0
    assert [r.status for r in results] == ["ok", "ok", "ok"]
    assert context["joined"] is True
    assert wall < 0.095          # serial would be ~0.10 s of sleep alone
    assert timings["b_start"] < timings["a_end"]     # the two branches overlapped


def test_report_counts_successes():
    _, make = recorder()
    dag = DAG([Task("a", make("a")), Task("b", make("b"), depends_on=("a",))])
    _, results = dag.run()
    assert dag.report(results).startswith("2/2 tasks ok")
