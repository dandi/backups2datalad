"""
`AsyncDataset.lock` keeps git-annex's index updates apart from our `git rm`.

git-annex's batch processes stage the files they add by queueing index
updates, and flush the queue before answering an addition if it is full or
if the previous addition is over five minutes old.  A flush that finds
`.git/index.lock` taken is lost: the files are reported added and left
untracked (#72).  `addurl` held the lock while it had downloads in progress,
`fromkey` did not hold it at all.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import partial
import hashlib
from pathlib import Path
import subprocess
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import anyio
from dandi.consts import EmbargoStatus
from obscure import obscure_asset_path
import pytest

from backups2datalad.adataset import AsyncDataset
from backups2datalad.aioutil import TextProcess
from backups2datalad.annex import AsyncAnnex
from backups2datalad.asyncer import Downloader, ToDownload
from backups2datalad.blob import BlobBackup
from backups2datalad.config import BackupConfig
from backups2datalad.logging import log as plog
from backups2datalad.manager import Manager
from backups2datalad.util import AssetTracker

pytestmark = pytest.mark.anyio

CONTENT = b"content\n"


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, text=True, capture_output=True
    ).stdout


def make_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    git(repo, "commit", "-q", "--allow-empty", "-m", "Initial")
    return repo


def make_downloader(
    ds: AsyncDataset, tmp_path: Path, annex: AsyncAnnex | MagicMock
) -> Downloader:
    return Downloader(
        dandiset_id="000001",
        # Embargoed, so that no S3 bucket URL is looked up
        embargoed=True,
        embargo_status=EmbargoStatus.EMBARGOED,
        ds=ds,
        manager=Manager(
            config=BackupConfig(backup_root=tmp_path), gh=None, log=plog, token="token"
        ),
        tracker=MagicMock(spec=AssetTracker),
        s3client=MagicMock(),
        annex=annex,
    )


async def add_new_binary_asset(
    ds: AsyncDataset,
    tmp_path: Path,
    path: str,
    from_key: AsyncMock | None = None,
) -> None:
    """
    Run `process_blob()` for a new binary asset at ``path``; ``from_key``
    stands in for `AsyncAnnex.from_key()`.
    """
    blob = MagicMock(spec=BlobBackup)
    blob.path = path
    blob.asset = MagicMock(
        path=path,
        size=len(CONTENT),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        base_download_url="https://api.example/assets/1/download/",
    )
    blob.sha256_digest = hashlib.sha256(CONTENT).hexdigest()
    blob.is_binary.return_value = True
    blob.register_url = AsyncMock()
    blob.log = plog
    async with AsyncAnnex(ds.pathobj) as annex:
        if from_key is not None:
            annex.from_key = from_key  # type: ignore[method-assign]
        dm = make_downloader(ds, tmp_path, annex)
        dm.tracker.register_asset.return_value = "metadata diff"  # type: ignore[attr-defined]
        sender, receiver = anyio.create_memory_object_stream[ToDownload](1)
        async with receiver:
            await dm.process_blob(blob, sender)


@pytest.mark.ai_generated
async def test_fromkey_waits_for_dataset_lock(tmp_path: Path) -> None:
    """
    `fromkey` is not told of an asset while the dataset's lock is taken, as
    it is for the duration of a `git rm` of ours: git-annex may update the
    index before it answers, and an update that finds `.git/index.lock` in
    its way is lost, with the file reported as added all the same.
    """
    repo = make_repo(tmp_path)
    # Have git-annex flush its queue on every addition, which it otherwise
    # does only on one made over five minutes after the previous one
    git(repo, "config", "annex.queuesize", "1")
    path = obscure_asset_path("data.nwb")
    ds = AsyncDataset(repo)
    index_lock = repo / ".git" / "index.lock"
    # As `AsyncDataset.remove()` has things while its `git rm` runs
    await ds.lock.acquire()
    index_lock.touch()
    async with anyio.create_task_group() as tg:
        tg.start_soon(partial(add_new_binary_asset, ds, tmp_path, path))
        # Until `process_blob()` waits for the lock; unlocked, it never would
        with anyio.fail_after(30):
            while ds.lock.statistics().tasks_waiting != 1:
                await anyio.sleep(0.01)
        assert not (repo / path).is_symlink()
        index_lock.unlink()
        ds.lock.release()
    assert ds.lock.value == 1
    assert git(repo, "status", "--porcelain", "-z") == f"A  {path}\0"


@pytest.mark.ai_generated
async def test_dataset_lock_held_for_fromkey_request(tmp_path: Path) -> None:
    """
    The dataset's lock is held from before `fromkey` is sent its line until
    its answer is in: taking the lock and letting go of it before the
    request would not keep a `git rm` out of the flush.
    """
    repo = make_repo(tmp_path)
    ds = AsyncDataset(repo)
    seen: list[int] = []

    async def from_key(_key: str, _path: str) -> bool:
        seen.append(ds.lock.value)
        await anyio.sleep(0.01)
        seen.append(ds.lock.value)
        return True

    await add_new_binary_asset(
        ds,
        tmp_path,
        obscure_asset_path("data.nwb"),
        from_key=AsyncMock(side_effect=from_key),
    )
    assert seen == [0, 0]
    assert ds.lock.value == 1


class FakeAddurl:
    """Stands in for the `git annex addurl --batch` process: its output."""

    def __init__(self, *lines: str) -> None:
        self.lines = list(lines)

    def __aiter__(self) -> FakeAddurl:
        return self

    async def __anext__(self) -> str:
        if not self.lines:
            raise StopAsyncIteration
        return self.lines.pop(0)


@pytest.mark.ai_generated
async def test_read_addurl_unanswered(tmp_path: Path) -> None:
    """
    Downloads `addurl` exited without answering for are counted as failed,
    and the dataset's lock, taken while any download is in progress, is
    released: `fromkey` additions and `git rm` wait for it.
    """
    repo = make_repo(tmp_path)
    ds = AsyncDataset(repo)
    dm = make_downloader(ds, tmp_path, MagicMock(spec=AsyncAnnex))
    dm.nursery = MagicMock()
    dm.addurl = cast(TextProcess, FakeAddurl())
    paths = [obscure_asset_path(f"data{i}.json") for i in range(2)]
    # As `feed_addurl()` does on sending the first URL off
    await ds.lock.acquire()
    for p in paths:
        blob = MagicMock(spec=BlobBackup)
        blob.path = p
        dm.in_progress[p] = ToDownload(blob=blob, url="https://example.com/1")
    await dm.read_addurl()
    assert dm.in_progress == {}
    assert ds.lock.value == 1
    assert dm.report.failed == 2
    with pytest.raises(RuntimeError, match="2 assets failed to download"):
        dm.report.check()


@pytest.mark.ai_generated
async def test_dataset_lock_refuses_a_release_too_many(tmp_path: Path) -> None:
    """
    A release without a matching acquisition would let two holders in at
    once from then on, so it raises.
    """
    ds = AsyncDataset(make_repo(tmp_path))
    await ds.lock.acquire()
    ds.lock.release()
    with pytest.raises(ValueError):
        ds.lock.release()
