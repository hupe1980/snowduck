"""Independent limits for statement identities and encoded SQL API results."""

import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from uuid import uuid4

DEFAULT_RESULT_CACHE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class Result:
    metadata: bytes
    pages: tuple[bytes, ...]

    @property
    def size(self) -> int:
        return len(self.metadata) + sum(map(len, self.pages))


@dataclass(frozen=True)
class Failure:
    message: str
    code: str = "422000"
    sql_state: str = "42000"


Run = Callable[[], Result | Failure | None]


@dataclass
class Statement:
    handle: str
    request_id: str | None
    identity: str
    sql: str
    retry_of: str | None
    future: Future[None] = field(init=False)
    retry: Run | None = None
    error: Failure | None = None
    result: Result | None = None
    oversized: bool = False

    @property
    def status(self) -> str:
        if self.future.cancelled():
            return "canceled"
        if not self.future.done():
            return "running" if self.future.running() else "queued"
        return "failed" if self.error else "success"


class StatementManager:
    def __init__(
        self,
        capacity: int = 128,
        workers: int = 4,
        *,
        result_cache_bytes: int = DEFAULT_RESULT_CACHE_BYTES,
    ):
        if type(result_cache_bytes) is not int or result_cache_bytes <= 0:
            raise ValueError("result_cache_bytes must be a positive integer")
        self.result_cache_bytes = result_cache_bytes
        self.retained_bytes = 0
        self.capacity = capacity
        self._pool = ThreadPoolExecutor(
            max_workers=workers, thread_name_prefix="snowduck"
        )
        self._jobs: dict[str, Statement] = {}
        # A long-running statement can finish after newer statements.
        self._completed: dict[str, Statement] = {}
        self._lock = threading.Lock()

    def _discard(self, handle: str) -> None:
        job = self._completed.pop(handle, None)
        if job is not None and job.result is not None:
            self.retained_bytes -= job.result.size
            job.result = None

    def _run(self, job: Statement, run: Run) -> None:
        # Publish before the future signals completion. The future itself must
        # never keep row data or traceback frames alive after eviction.
        try:
            outcome = run()
        except Exception:
            outcome = Failure("Statement execution failed")
        with self._lock:
            if isinstance(outcome, Failure):
                job.error = outcome
                job.retry = run
            elif outcome is None or outcome.size > self.result_cache_bytes:
                job.oversized = True
            else:
                size = outcome.size
                while self.retained_bytes + size > self.result_cache_bytes:
                    self._discard(next(iter(self._completed)))
                job.result = outcome
                self.retained_bytes += size
                self._completed[job.handle] = job

    def submit(
        self,
        request_id: str | None,
        identity: str,
        run: Run,
        sql: str = "",
        *,
        replay_only: bool = False,
        retry_of: str | None = None,
    ) -> Statement:
        with self._lock:
            if retry_of is not None and retry_of not in self._jobs:
                raise KeyError(retry_of)
            for job in self._jobs.values():
                if retry_of is not None and job.retry_of == retry_of:
                    return job
                if request_id is not None and job.request_id == request_id:
                    if job.identity != identity:
                        raise ValueError(
                            "Request ID is already in use for another statement"
                        )
                    return job
            if replay_only:
                raise KeyError(request_id)
            if len(self._jobs) >= self.capacity:
                expired = next(
                    (key for key, job in self._jobs.items() if job.future.done()), None
                )
                if expired is None:
                    raise OverflowError("All statement slots are busy")
                self._discard(expired)
                del self._jobs[expired]
            handle = str(uuid4())
            job = Statement(handle, request_id, identity, sql, retry_of)
            job.future = self._pool.submit(self._run, job, run)
            self._jobs[handle] = job
            return job

    def get(self, handle: str) -> Statement | None:
        with self._lock:
            return self._jobs.get(handle)

    def history(self) -> list[Statement]:
        with self._lock:
            return list(reversed(self._jobs.values()))

    def close(self) -> None:
        self._pool.shutdown(wait=True, cancel_futures=True)
        with self._lock:
            for handle in self._jobs:
                self._discard(handle)
            self._jobs.clear()
