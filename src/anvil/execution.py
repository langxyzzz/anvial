"""Shared worker and build quotas for concurrent project engines."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar

from anvil.models import ExecutionConfig


class ExecutionManager:
    """Share worker quotas across projects and guard the worker-to-build boundary.

    Worker ownership belongs to the acquiring asyncio task and this manager;
    inherited context alone does not grant a child task ownership of a slot.
    """

    def __init__(self, config: ExecutionConfig) -> None:
        self.config = config
        self._global_worker_sem = asyncio.Semaphore(config.global_max_workers)
        self._project_worker_sems: dict[str, asyncio.Semaphore] = {}
        self._build_sem = asyncio.Semaphore(config.max_concurrent_builds)
        # Child tasks inherit context variables, but do not own their parent's
        # slots. Keep the owning task alongside the depth to distinguish them.
        self._held_worker_depth: ContextVar[tuple[asyncio.Task | None, int]] = ContextVar(
            f"anvil_worker_depth_{id(self)}", default=(None, 0)
        )

    def project_semaphore(self, project_id: str) -> asyncio.Semaphore:
        """Return the lazily allocated worker quota for a nonempty project ID."""
        if not project_id:
            raise ValueError("project_id must not be empty")
        if project_id not in self._project_worker_sems:
            self._project_worker_sems[project_id] = asyncio.Semaphore(
                self.config.max_workers_per_project
            )
        return self._project_worker_sems[project_id]

    def _worker_depth(self) -> int:
        owner, depth = self._held_worker_depth.get()
        return depth if owner is asyncio.current_task() else 0

    @asynccontextmanager
    async def worker_slot(self, project_id: str) -> AsyncIterator[None]:
        """Acquire project then global capacity; always release in reverse order."""
        project_sem = self.project_semaphore(project_id)
        await project_sem.acquire()
        try:
            await self._global_worker_sem.acquire()
        except BaseException:
            # CancelledError also needs to return the already held project slot.
            project_sem.release()
            raise

        try:
            token = self._held_worker_depth.set(
                (asyncio.current_task(), self._worker_depth() + 1)
            )
            try:
                yield
            finally:
                self._held_worker_depth.reset(token)
        finally:
            self._global_worker_sem.release()
            project_sem.release()

    @asynccontextmanager
    async def build_slot(self) -> AsyncIterator[None]:
        """Acquire build capacity only after releasing this task's worker slots."""
        if self._worker_depth():
            raise RuntimeError(
                "Cannot acquire build_slot while holding worker_slot; "
                "release worker_slot first to prevent deadlock"
            )
        await self._build_sem.acquire()
        try:
            yield
        finally:
            self._build_sem.release()
