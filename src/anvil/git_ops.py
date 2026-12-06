"""Native asynchronous Git operations for an isolated Anvil task branch."""

import os
import subprocess
from pathlib import Path, PurePosixPath, PureWindowsPath

from anvil.guards import _matches_glob
from anvil.process import ProcessResult, run_subprocess_streaming


class GitOps:
    """Callers serialize mutations of a repository using the Stage 1 ProjectLock."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = Path(repo_root).resolve()

    async def _git(self, *args: str, allowed_codes: tuple[int, ...] = (0,)) -> str:
        return (await self._git_result(*args, allowed_codes=allowed_codes)).stdout

    async def _git_result(
        self, *args: str, allowed_codes: tuple[int, ...] = (0,)
    ) -> ProcessResult:
        # Literal pathspecs protect filenames containing Git glob/magic syntax.
        cmd = ["git", "--no-pager", "--literal-pathspecs", *args]
        result = await run_subprocess_streaming(cmd, self.repo_root)
        if result.timed_out or result.exit_code not in allowed_codes:
            raise subprocess.CalledProcessError(
                result.exit_code, cmd, output=result.stdout, stderr=result.stderr
            )
        return result

    async def is_git_repo(self) -> bool:
        """Return whether the current directory belongs to a Git repository."""
        result = await self._git_result("rev-parse", "--git-dir", allowed_codes=(0, 128))
        return result.exit_code == 0

    async def has_merge_head(self) -> bool:
        """Return whether an unfinished merge has recorded a MERGE_HEAD."""
        result = await self._git_result(
            "rev-parse", "-q", "--verify", "MERGE_HEAD", allowed_codes=(0, 1, 128)
        )
        return result.exit_code == 0 and bool(result.stdout.strip())

    async def merge_no_ff(self, branch: str, message: str | None = None) -> tuple[bool, str]:
        """Merge a revision, leaving conflicts for the caller to resolve or abort."""
        revision = self._revision(branch)
        args = ["merge", "--no-ff", "--no-edit"]
        if message is not None:
            args.extend(("-m", message))
        args.append(revision)
        try:
            await self._git(*args)
        except subprocess.CalledProcessError as error:
            if error.returncode == 0:
                raise
            try:
                conflicted = await self.has_merge_head() or bool(
                    (await self._git("diff", "--name-only", "--diff-filter=U", "-z")).strip()
                )
            except subprocess.CalledProcessError:
                # Probing an unavailable repository must not hide the merge error.
                raise error from None
            if conflicted:
                summary = "\n".join(
                    part.strip() for part in (error.stdout, error.stderr) if part
                )
                return False, (summary or str(error))[:4000]
            raise
        return True, await self.head_commit()

    async def merge_abort(self) -> None:
        """Abort an unfinished merge, tolerating an already clean merge state."""
        if await self.has_merge_head():
            await self._git("merge", "--abort")

    def _relative_path(self, value: str) -> str:
        path = PurePosixPath(value.replace("\\", "/"))
        if (
            not path.parts
            or path.is_absolute()
            or PureWindowsPath(value).drive
            or ".." in path.parts
            or any(part.casefold() == ".git" for part in path.parts)
        ):
            raise ValueError(f"Expected a repository-relative file path: {value!r}")
        # Do not follow the leaf: an untracked symlink itself can be unlinked.
        if not (self.repo_root / path).parent.resolve().is_relative_to(self.repo_root):
            raise ValueError(f"Path escapes the repository through a symlink: {value!r}")
        return path.as_posix()

    @staticmethod
    def _revision(value: str) -> str:
        if not value or value.startswith("-"):
            raise ValueError(f"Invalid Git revision: {value!r}")
        return value

    async def ensure_git_exclude(self) -> None:
        location = (await self._git("rev-parse", "--git-path", "info/exclude")).strip()
        exclude = Path(location)
        if not exclude.is_absolute():
            exclude = self.repo_root / exclude
        exclude.parent.mkdir(parents=True, exist_ok=True)
        content = exclude.read_text(encoding="utf-8", errors="replace") if exclude.exists() else ""
        missing = [
            pattern
            for pattern in (".pipeline/", ".pipeline_worktrees/")
            if pattern not in content.splitlines()
        ]
        if missing:
            with exclude.open("a", encoding="utf-8", newline="\n") as stream:
                if content and not content.endswith("\n"):
                    stream.write("\n")
                stream.write("\n".join(missing) + "\n")

    async def status_porcelain(self) -> list[tuple[str, str]]:
        """Return unquoted paths, including both endpoints of renames/copies."""
        entries = iter((await self._git("status", "--porcelain", "-uall", "-z")).split("\0"))
        result = []
        for entry in entries:
            if not entry:
                continue
            status = entry[:2]
            result.append((status, entry[3:].replace("\\", "/")))
            if "R" in status or "C" in status:
                result.append((status, next(entries).replace("\\", "/")))
        return result

    async def is_clean(self) -> bool:
        return not await self.status_porcelain()

    async def current_branch(self) -> str:
        return (await self._git("rev-parse", "--abbrev-ref", "HEAD")).strip()

    async def head_commit(self) -> str:
        return (await self._git("rev-parse", "HEAD")).strip()

    async def create_task_branch(self, task_id: str) -> str:
        branch = f"anvil/{task_id}"
        await self._git("check-ref-format", "--branch", branch)
        await self._git("checkout", "-b", branch)
        return branch

    async def commit_wip(self, message: str) -> str | None:
        await self.ensure_git_exclude()
        if await self.is_clean():
            return None
        await self._git("add", "-A")
        # Git may normalize away line-ending-only worktree changes during add.
        if not (await self._git("diff", "--cached", "--name-only", "-z")):
            return None
        await self._git("commit", "-m", message)
        return await self.head_commit()

    async def reset_hard_and_clean(self, commit_sha: str) -> None:
        revision = self._revision(commit_sha)
        await self.ensure_git_exclude()
        await self._git("reset", "--hard", revision)
        await self._git("clean", "-fd")

    async def restore_paths(self, paths: list[str]) -> None:
        selected = list(dict.fromkeys(self._relative_path(path) for path in paths))
        if not selected:
            return
        tracked = set(
            (await self._git("ls-tree", "-r", "--name-only", "-z", "HEAD", "--", *selected))
            .rstrip("\0")
            .split("\0")
        )
        # Undo staged tampering too, including staged additions and deletions.
        await self._git("reset", "-q", "HEAD", "--", *selected)
        restore = [path for path in selected if path in tracked]
        if restore:
            await self._git("checkout", "--", *restore)
        for path in selected:
            if path not in tracked:
                (self.repo_root / path).unlink(missing_ok=True)

    async def _untracked_paths(self) -> list[str]:
        output = await self._git("ls-files", "--others", "--exclude-standard", "-z")
        return [path.replace("\\", "/") for path in output.split("\0") if path]

    async def changed_files_since(self, base_commit: str, ignore_patterns: list[str]) -> list[str]:
        output = await self._git(
            "diff", "--name-only", "--no-renames", "-z", self._revision(base_commit), "--"
        )
        changed = [path.replace("\\", "/") for path in output.split("\0") if path]
        changed.extend(await self._untracked_paths())
        return [
            path
            for path in dict.fromkeys(changed)
            if not any(_matches_glob(path, pattern) for pattern in ignore_patterns)
        ]

    async def _diff_for_paths(self, base_commit: str, paths: list[str], *, stat: bool) -> str:
        revision = self._revision(base_commit)
        selected = list(dict.fromkeys(self._relative_path(path) for path in paths))
        if not selected:
            return ""
        untracked = set(await self._untracked_paths())
        tracked = [path for path in selected if path not in untracked]
        options = ["--no-ext-diff", "--no-textconv", "--no-renames"]
        if stat:
            options.append("--stat")
        diffs = []
        if tracked:
            diffs.append(await self._git("diff", *options, revision, "--", *tracked))
        # New QA tests need inspection before their first git add/commit.
        for path in selected:
            if path in untracked:
                diffs.append(
                    await self._git(
                        "diff",
                        "--no-index",
                        *options,
                        "--",
                        os.devnull,
                        path,
                        allowed_codes=(0, 1),
                    )
                )
        return "".join(diffs)

    async def diff_stat_filtered(self, base_commit: str, ignore_patterns: list[str]) -> str:
        paths = await self.changed_files_since(base_commit, ignore_patterns)
        return await self._diff_for_paths(base_commit, paths, stat=True)

    async def diff_content_for_paths(self, base_commit: str, paths: list[str]) -> str:
        return await self._diff_for_paths(base_commit, paths, stat=False)

    async def abort_task(self, original_branch: str, base_commit: str, task_branch: str) -> None:
        if original_branch == task_branch:
            raise ValueError("The original and task branches must differ")
        await self._git("check-ref-format", "--branch", original_branch)
        await self._git("check-ref-format", "--branch", task_branch)
        # Discard task edits first so a dirty tree cannot prevent the checkout.
        await self.reset_hard_and_clean(base_commit)
        await self._git("checkout", original_branch)
        await self.reset_hard_and_clean(base_commit)
        await self._git("branch", "-D", "--", task_branch)

    async def finish_squash(self, base_commit: str, commit_message: str) -> str:
        await self._git("reset", "--soft", self._revision(base_commit))
        await self._git("commit", "-m", commit_message)
        return await self.head_commit()
