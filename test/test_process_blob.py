"""
`Downloader.process_blob()` runs `git rm` only for a file it replaces.

It used to run one before adding *every* asset, new ones included, each
holding `.git/index.lock` while reading the whole index: 000571's 177k new
files took 15.5 h of that (#62), and git-annex's own index updates, which are
not retried, left files unstaged while we held the lock, so the sync failed
"still dirty after committing" (#72).

It also adds a file again whose metadata is unchanged but which is missing
from the backup: such a file used to be skipped for good, until the server
deleted it and its metadata failed the sync as garbage (#153).  And it does
not record an asset `git annex fromkey` failed to add.
"""

from __future__ import annotations

from dataclasses import fields
from datetime import datetime, timezone
from functools import partial
import hashlib
import json
import logging
from pathlib import Path
import re
import subprocess
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import anyio
from dandi.consts import EmbargoStatus
from obscure import OBSCURE_NAMES, obscure_asset_path
import pytest

from backups2datalad.adataset import AsyncDataset
from backups2datalad.aioutil import TextProcess
from backups2datalad.annex import AsyncAnnex
from backups2datalad.asyncer import Downloader, Report, ToDownload
from backups2datalad.blob import BlobBackup
from backups2datalad.config import BackupConfig
from backups2datalad.logging import log as plog
from backups2datalad.manager import Manager
from backups2datalad.syncer import Syncer
from backups2datalad.util import AssetTracker, UnexpectedChangeError

pytestmark = pytest.mark.anyio


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, text=True, capture_output=True
    ).stdout


@pytest.mark.ai_generated
@pytest.mark.parametrize("case", ["new", "modified", "unchanged"])
@pytest.mark.parametrize("registered", [False, True])
async def test_process_blob_removes_only_replaced_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str, registered: bool
) -> None:
    """
    A new asset is registered without a `git rm` before it, a modified one
    with one, and an unchanged one is left alone -- in a real git-annex
    repository, so that the resulting index is checked too.  The file that is
    there has its content or, ``registered``, is but a link to its key, as
    `process_blob()` leaves a binary asset.
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    (repo / ".gitattributes").write_text("* annex.largefiles=anything\n")
    path = obscure_asset_path("data.nwb")
    content = b"new content\n"
    if case != "new":
        (repo / path).parent.mkdir(parents=True)
        was = content if case == "unchanged" else b"old content\n"
        if registered:
            key = f"SHA256E-s{len(was)}--{hashlib.sha256(was).hexdigest()}.nwb"
            git(repo, "annex", "fromkey", "--force", "--", key, path)
            assert (repo / path).is_symlink() and not (repo / path).exists()
        else:
            (repo / path).write_bytes(was)
    git(repo, "annex", "add", "-q", "--", ".")
    git(repo, "commit", "-q", "-m", "Initial")

    removed, _ = await run_process_blob(
        repo, path, content, monkeypatch, md_diff="metadata diff"
    )
    # `fromkey` stages its files when it exits, i.e. by here.
    assert removed == ([path] if case == "modified" else [])
    status = git(repo, "status", "--porcelain", "-z")
    assert (
        status
        == {"new": f"A  {path}\0", "modified": f"M  {path}\0", "unchanged": ""}[case]
    )
    if case != "unchanged":
        assert (
            (repo / path)
            .readlink()
            .name.endswith(hashlib.sha256(content).hexdigest() + ".nwb")
        )


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "case", ["present", "registered", "missing", "filtered", "verify"]
)
async def test_process_blob_unchanged_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """
    An asset whose metadata has not changed since the last backup is left
    alone if its file is in the backup -- be it only as a link to a key
    whose content is not here, as nearly every file of a mirror is -- or if
    the asset filter excludes it; but it is added again if the file is
    missing (#153), which verify mode reports as an incomplete backup.
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    (repo / ".gitattributes").write_text("* annex.largefiles=anything\n")
    path = obscure_asset_path("data.nwb")
    content = b"content\n"
    if case == "present":
        (repo / path).parent.mkdir(parents=True)
        (repo / path).write_bytes(content)
    elif case == "registered":
        # As `process_blob()` itself leaves a binary asset
        (repo / path).parent.mkdir(parents=True)
        key = f"SHA256E-s{len(content)}--{hashlib.sha256(content).hexdigest()}.nwb"
        git(repo, "annex", "fromkey", "--force", "--", key, path)
        assert (repo / path).is_symlink() and not (repo / path).exists()
    git(repo, "annex", "add", "-q", "--", ".")
    git(repo, "commit", "-q", "-m", "Initial")
    config = BackupConfig(
        backup_root=tmp_path,
        asset_filter=re.compile("^nomatch$") if case == "filtered" else None,
    )
    if case == "verify":
        with pytest.raises(UnexpectedChangeError, match="missing from the backup"):
            await run_process_blob(
                repo,
                path,
                content,
                monkeypatch,
                md_diff=None,
                config=config,
                error_on_change=True,
            )
        assert not (repo / path).is_symlink()
        assert git(repo, "status", "--porcelain", "-z") == ""
        return
    tracker = MagicMock(spec=AssetTracker)
    removed, report = await run_process_blob(
        repo,
        path,
        content,
        monkeypatch,
        md_diff=None,
        config=config,
        tracker=tracker,
        # A file that is there is nothing for verify to report
        error_on_change=case in ("present", "registered"),
    )
    assert removed == []
    tracker.finish_asset.assert_called_once_with(path)
    status = git(repo, "status", "--porcelain", "-z")
    assert status == (f"A  {path}\0" if case == "missing" else "")
    assert (report.readded, report.added, report.registered, report.failed) == (
        (1, 1, 1, 0) if case == "missing" else (0, 0, 0, 0)
    )
    if case == "missing":
        assert (
            (repo / path)
            .readlink()
            .name.endswith(hashlib.sha256(content).hexdigest() + ".nwb")
        )


@pytest.mark.ai_generated
async def test_process_blob_fromkey_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    An asset `git annex fromkey` did not add is counted as failed and is not
    recorded in assets.json: recorded, it used to pass for backed up, and
    was never tried again.
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    git(repo, "commit", "-q", "--allow-empty", "-m", "Initial")
    path = obscure_asset_path("data.nwb")
    content = b"content\n"
    tracker = MagicMock(spec=AssetTracker)
    register_url = AsyncMock()
    removed, report = await run_process_blob(
        repo,
        path,
        content,
        monkeypatch,
        md_diff="metadata diff",
        tracker=tracker,
        from_key=AsyncMock(return_value=False),
        register_url=register_url,
    )
    assert removed == []
    tracker.finish_asset.assert_not_called()
    tracker.fail_asset.assert_called_once_with(path)
    register_url.assert_not_called()
    assert (report.added, report.registered, report.failed) == (1, 0, 1)
    with pytest.raises(RuntimeError, match="1 asset failed to download"):
        report.check()


@pytest.mark.ai_generated
async def test_process_blob_fromkey_waits_for_dataset_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    `fromkey` is not told of an asset while the dataset's lock is taken, as
    it is for the duration of a `git rm` of ours: git-annex may update the
    index before it answers, and an update that finds `.git/index.lock` in
    its way is lost, with the file reported as added all the same (#72).
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    # Have git-annex flush its queue on every addition, which it otherwise
    # does only on one made over five minutes after the previous one
    git(repo, "config", "annex.queuesize", "1")
    git(repo, "commit", "-q", "--allow-empty", "-m", "Initial")
    path = obscure_asset_path("data.nwb")
    content = b"content\n"
    ds = AsyncDataset(repo)
    index_lock = repo / ".git" / "index.lock"
    # As `AsyncDataset.remove()` has things while its `git rm` runs
    await ds.lock.acquire()
    index_lock.touch()
    async with anyio.create_task_group() as tg:
        tg.start_soon(
            partial(
                run_process_blob,
                repo,
                path,
                content,
                monkeypatch,
                md_diff="metadata diff",
                ds=ds,
            )
        )
        await anyio.sleep(2)
        assert not (repo / path).is_symlink()
        index_lock.unlink()
        ds.lock.release()
    assert ds.lock.value == 1
    assert git(repo, "status", "--porcelain", "-z") == f"A  {path}\0"


@pytest.mark.ai_generated
async def test_read_addurl_unanswered(tmp_path: Path) -> None:
    """
    Downloads `addurl` exited without answering for are counted as failed,
    and the dataset's lock, taken while any download is in progress, is
    released: `fromkey` additions and `git rm` wait for it.
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    tracker = MagicMock(spec=AssetTracker)
    ds = AsyncDataset(repo)
    dm = Downloader(
        dandiset_id="000001",
        embargoed=True,
        embargo_status=EmbargoStatus.EMBARGOED,
        ds=ds,
        manager=Manager(
            config=BackupConfig(backup_root=tmp_path), gh=None, log=plog, token="token"
        ),
        tracker=tracker,
        s3client=MagicMock(),
        annex=MagicMock(spec=AsyncAnnex),
    )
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
    assert [c.args for c in tracker.fail_asset.call_args_list] == [(p,) for p in paths]
    tracker.finish_asset.assert_not_called()
    with pytest.raises(RuntimeError, match="2 assets failed to download"):
        dm.report.check()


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
@pytest.mark.parametrize("git_add_failed", [False, True])
async def test_read_addurl_failure(tmp_path: Path, git_add_failed: bool) -> None:
    """
    A download that failed is counted and its asset forgotten (see
    `test_fail_asset_drops_previous_metadata`), unless it was only git-annex's
    `git add` that failed: that file is there, and is added by us later.
    """
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    path = obscure_asset_path("data.json")
    tracker = MagicMock(spec=AssetTracker)
    blob = MagicMock(spec=BlobBackup)
    blob.path = path
    ds = AsyncDataset(repo)
    dm = Downloader(
        dandiset_id="000001",
        embargoed=True,
        embargo_status=EmbargoStatus.EMBARGOED,
        ds=ds,
        manager=Manager(
            config=BackupConfig(backup_root=tmp_path), gh=None, log=plog, token="token"
        ),
        tracker=tracker,
        s3client=MagicMock(),
        annex=MagicMock(spec=AsyncAnnex),
    )
    dm.nursery = MagicMock()
    dm.addurl = cast(
        TextProcess,
        FakeAddurl(
            json.dumps(
                {
                    "file": path,
                    "success": False,
                    "error-messages": [
                        "git add exited 123" if git_add_failed else "download failed"
                    ],
                }
            )
        ),
    )
    # As `feed_addurl()` does on sending the first URL off
    await ds.lock.acquire()
    dm.in_progress[path] = ToDownload(blob=blob, url="https://example.com/1")
    await dm.read_addurl()
    assert dm.in_progress == {}
    # Released, as no download is in progress any more
    assert ds.lock.value == 1
    tracker.finish_asset.assert_not_called()
    if git_add_failed:
        tracker.fail_asset.assert_not_called()
        assert (dm.need_add, dm.report.failed) == ([path], 0)
    else:
        tracker.fail_asset.assert_called_once_with(path)
        assert (dm.need_add, dm.report.failed) == ([], 1)


@pytest.mark.ai_generated
def test_fail_asset_drops_previous_metadata(tmp_path: Path) -> None:
    """
    An asset that could not be added is not in the backup: the file its new
    version was to replace is removed by then, so the metadata of the
    previous version must not stay in assets.json either.
    """
    old = {"path": "replaced.nwb", "modified": "2024-01-01T00:00:00Z"}
    kept = {"path": "kept.nwb", "modified": "2024-01-01T00:00:00Z"}
    tracker = AssetTracker(
        filepath=tmp_path / ".dandi" / "assets.json",
        local_assets={"replaced.nwb", "kept.nwb"},
        asset_metadata={"replaced.nwb": old, "kept.nwb": kept},
    )
    tracker.in_progress["replaced.nwb"] = {**old, "modified": "2024-02-02T00:00:00Z"}
    tracker.in_progress["new.nwb"] = {"path": "new.nwb"}
    tracker.fail_asset("replaced.nwb")
    tracker.fail_asset("new.nwb")
    tracker.fail_asset("never-registered.nwb")
    assert tracker.in_progress == {}
    assert tracker.asset_metadata == {"kept.nwb": kept}


@pytest.mark.ai_generated
async def test_from_key_reports_failure(tmp_path: Path) -> None:
    """`AsyncAnnex.from_key()` tells its caller what git-annex answered."""
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    path = OBSCURE_NAMES[1]
    (repo / path).write_bytes(b"something else\n")
    content = b"content\n"
    async with AsyncAnnex(repo) as annex:
        key = await annex.mkkey(
            "data.nwb", len(content), hashlib.sha256(content).hexdigest()
        )
        # "already exists with different content"
        assert not await annex.from_key(key, path)
        assert not (repo / path).is_symlink()
        (repo / path).unlink()
        assert await annex.from_key(key, path)
    assert (repo / path).readlink().name == key


@pytest.mark.ai_generated
def test_report_update_adds_every_field() -> None:
    """A count `Report.update()` left out would be lost between segments."""
    names = [f.name for f in fields(Report)]
    report = Report(**dict.fromkeys(names, 1))
    report.update(Report(**dict.fromkeys(names, 2)))
    assert report == Report(**dict.fromkeys(names, 3))


@pytest.mark.ai_generated
@pytest.mark.parametrize("readded", [0, 2])
async def test_sync_assets_warns_of_readded_assets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    readded: int,
) -> None:
    """
    Assets added again are logged at INFO each, so the one WARNING with their
    count is all that tells of them -- also when the sync then fails.
    """
    report = Report(added=readded, registered=readded, readded=readded, failed=1)
    monkeypatch.setattr(
        "backups2datalad.syncer.async_assets", AsyncMock(return_value=report)
    )
    manager = Manager(
        config=BackupConfig(backup_root=tmp_path), gh=None, log=plog, token="token"
    )
    syncer = Syncer(
        manager=manager,
        dandiset=MagicMock(),
        ds=MagicMock(),
        tracker=MagicMock(spec=AssetTracker),
        error_on_change=False,
    )
    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        with pytest.raises(RuntimeError, match="1 asset failed to download"):
            await syncer.sync_assets([])
    expected = (
        "2 assets recorded in .dandi/assets.json had no file in the backup"
        " and had to be added again"
    )
    warnings = [r.getMessage() for r in caplog.records]
    assert warnings == ([expected] if readded else [])


async def run_process_blob(
    repo: Path,
    path: str,
    content: bytes,
    monkeypatch: pytest.MonkeyPatch,
    md_diff: str | None,
    config: BackupConfig | None = None,
    tracker: MagicMock | None = None,
    error_on_change: bool = False,
    from_key: AsyncMock | None = None,
    register_url: AsyncMock | None = None,
    ds: AsyncDataset | None = None,
) -> tuple[list[str], Report]:
    """
    Run `process_blob()` on a binary asset at ``path`` with ``content``, the
    tracker reporting ``md_diff`` for its metadata, and return the paths it
    ran `git rm` on and its report.  ``from_key`` stands in for
    `AsyncAnnex.from_key()`; ``ds`` is the dataset at ``repo``, for a test
    that holds its lock.
    """
    if ds is None:
        ds = AsyncDataset(repo)
    real_remove = ds.remove
    removed: list[str] = []

    async def spy_remove(p: str) -> None:
        removed.append(p)
        await real_remove(p)

    monkeypatch.setattr(ds, "remove", spy_remove)
    if tracker is None:
        tracker = MagicMock(spec=AssetTracker)
    tracker.register_asset.return_value = md_diff
    blob = MagicMock(spec=BlobBackup)
    blob.path = path
    blob.asset = MagicMock(
        path=path,
        size=len(content),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        base_download_url="https://api.example/assets/1/download/",
    )
    blob.sha256_digest = hashlib.sha256(content).hexdigest()
    blob.is_binary.return_value = True
    blob.register_url = AsyncMock() if register_url is None else register_url
    blob.log = plog
    if config is None:
        config = BackupConfig(backup_root=repo.parent)
    manager = Manager(config=config, gh=None, log=plog, token="token")
    async with AsyncAnnex(repo) as annex:
        if from_key is not None:
            monkeypatch.setattr(annex, "from_key", from_key)
        dm = Downloader(
            dandiset_id="000001",
            # Embargoed, so that no S3 bucket URL is looked up
            embargoed=True,
            embargo_status=EmbargoStatus.EMBARGOED,
            ds=ds,
            manager=manager,
            tracker=tracker,
            s3client=MagicMock(),
            annex=annex,
            error_on_change=error_on_change,
        )
        sender, receiver = anyio.create_memory_object_stream[ToDownload](1)
        async with receiver:
            await dm.process_blob(blob, sender)
    return removed, dm.report
