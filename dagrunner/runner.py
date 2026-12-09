"""A tiny DAG runner: dependency order, retries, per-task status and a run report.

Not a scheduler: it runs one DAG to completion, in dependency order, with an
optional thread pool so independent branches overlap.
"""
from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field


class CycleError(ValueError):
    pass


class TaskFailed(RuntimeError):
    def __init__(self, name: str, attempts: int, last: BaseException):
        super().__init__(f"task {name!r} failed after {attempts} attempt(s): {last!r}")
        self.task = name
        self.attempts = attempts
        self.last = last


class TaskSkipped(RuntimeError):
    def __init__(self, name: str, reason: str):
        super().__init__(f"task {name!r} skipped: {reason}")
        self.task = name
        self.reason = reason


@dataclass
class Task:
    name: str
    fn: callable
    depends_on: tuple = ()
    retries: int = 0
    retry_delay: float = 0.0
    sleep: callable = time.sleep

    def __post_init__(self):
        if self.retries < 0:
            raise ValueError("retries must be >= 0")
        if self.retry_delay < 0:
            raise ValueError("retry_delay must be >= 0")
        self.depends_on = tuple(self.depends_on)


@dataclass
class TaskResult:
    name: str
    status: str                 # "ok" | "failed" | "skipped"
    attempts: int = 0
    seconds: float = 0.0
    error: str = ""

    def __str__(self):
        extra = f" ({self.error})" if self.error else ""
        return f"{self.name:<12} {self.status:<8} attempts={self.attempts} {self.seconds * 1000:>7.1f} ms{extra}"


class DAG:
    def __init__(self, tasks):
        self.tasks = {t.name: t for t in tasks}
        if len(self.tasks) != len(tasks):
            raise ValueError("duplicate task names")
        for task in tasks:
            for dep in task.depends_on:
                if dep not in self.tasks:
                    raise KeyError(f"task {task.name!r} depends on unknown task {dep!r}")
        self.order = self._topological_order()

    def _topological_order(self):
        indegree = {name: len(t.depends_on) for name, t in self.tasks.items()}
        ready = [name for name, d in indegree.items() if d == 0]
        order = []
        while ready:
            name = ready.pop(0)
            order.append(name)
            for other, task in self.tasks.items():
                if name in task.depends_on:
                    indegree[other] -= 1
                    if indegree[other] == 0:
                        ready.append(other)
        if len(order) != len(self.tasks):
            stuck = sorted(set(self.tasks) - set(order))
            raise CycleError(f"cycle among tasks: {stuck}")
        return order

    # ---------- execution ----------
    def run(self, context: dict | None = None, parallel: bool = False, max_workers: int = 4):
        """Execute every task. Returns (context, results) with results in run order."""
        context = {} if context is None else context
        results: dict[str, TaskResult] = {}
        if parallel:
            self._run_parallel(context, results, max_workers)
        else:
            self._run_sequential(context, results)
        return context, [results[name] for name in self.order]

    def _run_sequential(self, context, results):
        for name in self.order:
            task = self.tasks[name]
            blocked = [d for d in task.depends_on if results[d].status != "ok"]
            if blocked:
                results[name] = TaskResult(name, "skipped", error=f"upstream failed: {blocked}")
                continue
            results[name] = self._execute(task, context)

    def _run_parallel(self, context, results, max_workers):
        pending = list(self.order)
        running = {}
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            while pending or running:
                progressed = True
                while progressed:
                    progressed = False
                    for name in list(pending):
                        task = self.tasks[name]
                        if any(d not in results for d in task.depends_on):
                            continue
                        blocked = [d for d in task.depends_on if results[d].status != "ok"]
                        if blocked:
                            results[name] = TaskResult(name, "skipped",
                                                       error=f"upstream failed: {blocked}")
                            pending.remove(name)
                            progressed = True
                            continue
                        running[name] = pool.submit(self._execute, task, context)
                        pending.remove(name)
                        progressed = True
                if not running:
                    break
                for name in list(running):
                    fut = running[name]
                    if fut.done():
                        results[name] = fut.result()
                        del running[name]
                time.sleep(0.001)

    def _execute(self, task: Task, context) -> TaskResult:
        started = time.perf_counter()
        attempts = 0
        last = None
        for attempts in range(1, task.retries + 2):
            try:
                task.fn(context)
                return TaskResult(task.name, "ok", attempts, time.perf_counter() - started)
            except Exception as exc:          # noqa: BLE001 - the runner records any failure
                last = exc
                if attempts <= task.retries:
                    task.sleep(task.retry_delay)
        return TaskResult(task.name, "failed", attempts, time.perf_counter() - started,
                          error=f"{type(last).__name__}: {last}")

    def report(self, results) -> str:
        ok = sum(r.status == "ok" for r in results)
        return f"{ok}/{len(results)} tasks ok\n" + "\n".join(str(r) for r in results)
