"""Isolated Git worktrees with safely detachable shared dependency directories."""

import os
import shutil
import stat
import subprocess
from collections.abc import Callable
from pathlib import Path, PurePosixPath, PureWindowsPath

from pydantic import BaseModel, Field

from anvil.git_ops import GitOps
from anvil.process import run_subprocess_streaming
from anvil.storage import _validate_filename

__all__ = ["WorktreeSlot", "WorktreeManager"]


class WorktreeSlot(BaseModel):
    """An isolated checkout and the dependency links owned by its lifecycle."""

    slot_name: str
    path: Path
    branch: str
    shared_mounts: list[Path] = Field(default_factory=list)


class WorktreeManager:
    """Callers serialize lifecycle operations and stop slot workers before cleanup."""

    def __init__(self, project_root: Path, git: GitOps | None = None) -> None:
        self.project_root = Path(project_root).resolve()
        self.git = git or GitOps(self.project_root)
        self.worktrees_root = self.project_root / ".pipeline_worktrees"

    @staticmethod
    def _is_link_or_junction(path: Path) -> bool:
        if os.path.islink(path):
            return True
        isjunction = getattr(os.path, "isjunction", None)
        if isjunction is not None and isjunction(path):
            return True
        try:
            attributes = getattr(os.lstat(path), "st_file_attributes", 0)
        except FileNotFoundError:
            return False
        return bool(attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT)

    def _check_worktrees_root(self) -> None:
        # Never enumerate or create slots through a redirected container directory.
        if self._is_link_or_junction(self.worktrees_root):
            raise ValueError(f"Worktree root must not be a link: {self.worktrees_root}")
        if self.worktrees_root.exists() and not self.worktrees_root.is_dir():
            raise ValueError(f"Worktree root must be a directory: {self.worktrees_root}")

    def _slot_path(self, path: Path, *, registered: bool = False) -> Path:
        self._check_worktrees_root()
        path = Path(os.path.abspath(path))
        if (
            self.project_root.is_relative_to(path)
            or path == self.worktrees_root
            or any(part.casefold() == ".git" for part in path.parts)
        ):
            raise ValueError(f"Unsafe worktree cleanup path: {path}")
        if not registered and path.parent != self.worktrees_root:
            raise ValueError(f"Slot is outside the worktree root: {path}")
        # The leaf may itself be a stale link, which cleanup must detach, not follow.
        if path.parent.resolve() != path.parent:
            raise ValueError(f"Worktree parent is redirected through a link: {path}")
        return path

    @staticmethod
    def _relative_path(value: str) -> Path:
        if not isinstance(value, str) or not value or "\0" in value:
            raise ValueError(f"Expected a repository-relative path: {value!r}")
        path = PurePosixPath(value.replace("\\", "/"))
        if (
            not path.parts
            or path.is_absolute()
            or PureWindowsPath(value).drive
            or ".." in path.parts
            or any(part.casefold() == ".git" for part in path.parts)
        ):
            raise ValueError(f"Expected a repository-relative path: {value!r}")
        for part in path.parts:
            # Also reject Windows aliases/ADS, even when running on Unix.
            _validate_filename(part, "path component")
        return Path(*path.parts)

    def _source_path(self, relative: Path) -> Path:
        source = (self.project_root / relative).resolve()
        if source == self.project_root or not source.is_relative_to(self.project_root):
            raise ValueError(f"Source path escapes the repository: {relative}")
        if any(
            part.casefold() == ".git"
            for part in source.relative_to(self.project_root).parts
        ):
            raise ValueError(f"Source path refers to Git metadata: {relative}")
        return source

    def _destination_path(self, slot_path: Path, relative: Path) -> Path:
        destination = slot_path / relative
        resolved = destination.resolve()
        if resolved == slot_path or not resolved.is_relative_to(slot_path):
            raise ValueError(f"Destination path escapes the slot: {relative}")
        if any(part.casefold() == ".git" for part in resolved.relative_to(slot_path).parts):
            raise ValueError(f"Destination path refers to Git metadata: {relative}")
        return destination

    def _validate_paths(self, values: list[str] | None) -> list[Path]:
        paths = list(dict.fromkeys(self._relative_path(value) for value in values or []))
        for relative in paths:
            self._source_path(relative)
        # Relative components are now safe to join to a fresh, empty slot directory.
        # Recheck resolved destinations after checkout, which can introduce links.
        return paths

    async def _unmount(self, mount: Path) -> None:
        if not self._is_link_or_junction(mount):
            if mount.exists():
                raise OSError(f"Refusing to unmount a real file or directory: {mount}")
            return
        if os.name == "nt":
            attributes = getattr(os.lstat(mount), "st_file_attributes", 0)
            if attributes & stat.FILE_ATTRIBUTE_DIRECTORY or mount.is_dir():
                try:
                    os.rmdir(mount)
                except OSError:
                    result = await run_subprocess_streaming(
                        [os.environ.get("COMSPEC", "cmd.exe"), "/d", "/c", "rmdir", str(mount)],
                        self.project_root,
                    )
                    if result.timed_out or result.exit_code != 0:
                        raise OSError(
                            f"Could not detach {mount}: {result.stdout}\n{result.stderr}"
                        )
            else:
                os.unlink(mount)
        else:
            os.unlink(mount)
        if mount.exists() or self._is_link_or_junction(mount):
            raise OSError(f"Mount still exists after detaching it: {mount}")

    def _find_mounts(self, directory: Path) -> list[Path]:
        """Enumerate links without ever descending into their targets."""
        if self._is_link_or_junction(directory):
            return [directory]
        if not directory.exists():
            return []
        mounts: list[Path] = []
        with os.scandir(directory) as entries:
            for entry in entries:
                path = directory / entry.name
                if self._is_link_or_junction(path):
                    mounts.append(path)
                elif entry.is_dir(follow_symlinks=False):
                    mounts.extend(self._find_mounts(path))
        return mounts

    def _assert_no_mounts(self, directory: Path) -> None:
        mounts = self._find_mounts(directory)
        if mounts:
            raise OSError(f"Refusing to remove a worktree with attached links: {mounts}")

    async def unmount_shared_dirs(self, slot: WorktreeSlot | Path) -> None:
        """Detach recorded mounts, or scan a directory for crash leftovers."""
        directory = self._slot_path(
            slot.path if isinstance(slot, WorktreeSlot) else slot, registered=True
        )
        if isinstance(slot, WorktreeSlot):
            recorded = [Path(os.path.abspath(mount)) for mount in slot.shared_mounts]
            for mount in recorded:
                if mount == directory or not mount.is_relative_to(directory):
                    raise ValueError(f"Recorded mount is outside its slot: {mount}")
            for mount in sorted(recorded, key=lambda path: len(path.parts), reverse=True):
                # A stale ancestor can itself be a link. Detach that ancestor
                # without inspecting any recorded descendants through its target.
                candidate = directory
                for part in mount.relative_to(directory).parts:
                    if self._is_link_or_junction(candidate):
                        break
                    candidate /= part
                await self._unmount(candidate)
                slot.shared_mounts[:] = [
                    path for path in slot.shared_mounts
                    if not Path(os.path.abspath(path)).is_relative_to(candidate)
                ]
        for mount in sorted(
            self._find_mounts(directory), key=lambda path: len(path.parts), reverse=True
        ):
            await self._unmount(mount)
        self._assert_no_mounts(directory)

    @staticmethod
    def _remove_readonly(
        function: Callable[..., object], filename: str, error: BaseException
    ) -> None:
        if not isinstance(error, PermissionError):
            raise error
        path = Path(filename)
        if WorktreeManager._is_link_or_junction(path):
            raise OSError(f"Refusing to change permissions on a link: {path}") from error
        os.chmod(path, os.stat(path).st_mode | stat.S_IWRITE)
        function(filename)

    def _remove_residual_directory(self, path: Path) -> None:
        self._assert_no_mounts(path)
        if path.exists():
            shutil.rmtree(path, onexc=self._remove_readonly)

    async def _registered_worktrees(self) -> list[tuple[Path, str]]:
        output = await self.git._git("worktree", "list", "--porcelain", "-z")
        records: list[tuple[Path, str]] = []
        path: Path | None = None
        branch = ""
        # -z preserves spaces, quotes and newlines in filesystem paths.
        for line in output.split("\0") if "\0" in output else output.splitlines():
            if line.startswith("worktree "):
                if path is not None:
                    records.append((path, branch))
                path, branch = Path(line[len("worktree "):]), ""
            elif line.startswith("branch "):
                branch = line[len("branch "):]
        if path is not None:
            records.append((path, branch))
        return records

    async def _delete_branch(self, branch: str) -> None:
        self.git._revision(branch)
        branches = await self.git._git(
            "for-each-ref", "--format=%(refname:short)", f"refs/heads/{branch}"
        )
        if branch in branches.splitlines():
            await self.git._git("branch", "-D", "--", branch)

    async def _remove_worktree(
        self, path: Path, *, is_repo: bool, prune: bool = False
    ) -> None:
        await self.unmount_shared_dirs(path)
        self._assert_no_mounts(path)
        if is_repo:
            try:
                await self.git._git("worktree", "remove", "--force", str(path))
            except subprocess.CalledProcessError as error:
                # A crash may already have removed the directory or registration.
                if error.returncode == 0:
                    raise
                if path.exists() and any(
                    Path(os.path.abspath(registered_path)) == path
                    for registered_path, _ in await self._registered_worktrees()
                ):
                    # In particular, do not bypass Git's refusal to remove a
                    # locked worktree by recursively deleting its directory.
                    raise
            if prune:
                await self.git._git("worktree", "prune")
        self._remove_residual_directory(path)

    def _remove_empty_root(self) -> None:
        self._check_worktrees_root()
        if self.worktrees_root.exists() and not any(self.worktrees_root.iterdir()):
            self.worktrees_root.rmdir()

    async def acquire_slot(
        self,
        task_id: str,
        slot_index: int,
        base_commit: str,
        shared_dirs: list[str] | None = None,
        copy_files: list[str] | None = None,
    ) -> WorktreeSlot:
        _validate_filename(task_id, "task_id")
        if isinstance(slot_index, bool) or not isinstance(slot_index, int) or slot_index < 1:
            raise ValueError("slot_index must be a positive integer")
        base_commit = self.git._revision(base_commit)
        slot_path = self._slot_path(self.worktrees_root / f"{task_id}_slot_{slot_index}")
        shared = self._validate_paths(shared_dirs)
        copies = self._validate_paths(copy_files)
        # A copy into a shared directory would overwrite the main checkout.
        mounted = [relative for relative in shared if self._source_path(relative).is_dir()]
        for relative in copies:
            if any(relative.is_relative_to(parent) for parent in mounted):
                raise ValueError(f"Copy destination is inside a shared directory: {relative}")
        branch = f"anvil-slots/{task_id}/slot_{slot_index}"
        await self.git.ensure_git_exclude()
        self.worktrees_root.mkdir(parents=True, exist_ok=True)
        await self.git._git("check-ref-format", "--branch", branch)
        stale_paths: set[Path] = set()
        if slot_path.exists() or self._is_link_or_junction(slot_path):
            stale_paths.add(slot_path)
        for path, ref in await self._registered_worktrees():
            if ref == f"refs/heads/{branch}" or Path(os.path.abspath(path)) == slot_path:
                stale_paths.add(self._slot_path(path, registered=True))
        for path in sorted(
            stale_paths, key=lambda path: (len(path.parts), str(path)), reverse=True
        ):
            await self._remove_worktree(path, is_repo=True)
        await self.git._git("worktree", "prune")
        await self._delete_branch(branch)

        slot = WorktreeSlot(slot_name=f"slot_{slot_index}", path=slot_path, branch=branch)
        try:
            await self.git._git("worktree", "add", "-B", branch, str(slot_path), base_commit)
            for relative in sorted(shared, key=lambda path: len(path.parts)):
                source = self._source_path(relative)
                if not source.is_dir():
                    continue
                destination = slot_path / relative
                if any(destination.is_relative_to(mount) for mount in slot.shared_mounts):
                    # Sharing a parent already exposes all of its descendants.
                    continue
                # Check parents before touching an old leaf link: it may point outside.
                if not destination.parent.resolve().is_relative_to(slot_path):
                    raise ValueError(f"Shared directory parent escapes the slot: {relative}")
                if self._is_link_or_junction(destination):
                    await self._unmount(destination)
                destination = self._destination_path(slot_path, relative)
                if destination.is_dir():
                    continue
                if destination.exists():
                    raise FileExistsError(f"Shared directory destination is a file: {destination}")
                destination.parent.mkdir(parents=True, exist_ok=True)
                if os.name == "nt":
                    # Record before spawning so even cancellation can detach a created junction.
                    slot.shared_mounts.append(destination)
                    cmd = [
                        os.environ.get("COMSPEC", "cmd.exe"), "/d", "/c", "mklink", "/J",
                        str(destination), str(source),
                    ]
                    result = await run_subprocess_streaming(cmd, self.project_root)
                    if result.timed_out or result.exit_code != 0:
                        raise subprocess.CalledProcessError(
                            result.exit_code, cmd, output=result.stdout, stderr=result.stderr
                        )
                else:
                    os.symlink(source, destination, target_is_directory=True)
                    slot.shared_mounts.append(destination)
            for relative in copies:
                source = self._source_path(relative)
                if not source.is_file():
                    continue
                destination = self._destination_path(slot_path, relative)
                destination.parent.mkdir(parents=True, exist_ok=True)
                if destination.is_dir():
                    raise IsADirectoryError(f"Copy destination is a directory: {destination}")
                shutil.copy2(source, destination)
        except BaseException:
            await self.release_slot(slot, delete_branch=True)
            raise
        return slot

    async def release_slot(self, slot: WorktreeSlot, *, delete_branch: bool = True) -> None:
        path = self._slot_path(slot.path)
        await self.unmount_shared_dirs(slot)
        is_repo = await self.git.is_git_repo()
        await self._remove_worktree(path, is_repo=is_repo, prune=True)
        if is_repo:
            if delete_branch:
                await self._delete_branch(slot.branch)
        self._remove_empty_root()

    async def cleanup_task(self, task_id: str) -> None:
        _validate_filename(task_id, "task_id")
        self._check_worktrees_root()
        prefix = f"{task_id}_slot_"
        branch_prefix = f"anvil-slots/{task_id}/slot_"
        paths: set[Path] = set()
        if self.worktrees_root.exists():
            with os.scandir(self.worktrees_root) as entries:
                for entry in entries:
                    path = self.worktrees_root / entry.name
                    if entry.name.startswith(prefix) and (
                        self._is_link_or_junction(path) or entry.is_dir(follow_symlinks=False)
                    ):
                        paths.add(self._slot_path(path))
        is_repo = await self.git.is_git_repo()
        if is_repo:
            for path, ref in await self._registered_worktrees():
                if ref.startswith(f"refs/heads/{branch_prefix}") or path.name.startswith(prefix):
                    paths.add(self._slot_path(path, registered=True))
        for path in sorted(paths, key=lambda path: (len(path.parts), str(path)), reverse=True):
            await self._remove_worktree(path, is_repo=is_repo)
        if is_repo:
            await self.git._git("worktree", "prune")
            branches = await self.git._git(
                "for-each-ref", "--format=%(refname:short)", f"refs/heads/anvil-slots/{task_id}/"
            )
            for branch in branches.splitlines():
                if branch.startswith(branch_prefix):
                    await self.git._git("branch", "-D", "--", branch)
        self._remove_empty_root()
