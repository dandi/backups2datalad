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

from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
import subprocess
from unittest.mock import AsyncMock, MagicMock

import anyio
from dandi.consts import EmbargoStatus
from obscure import OBSCURE_NAMES, obscure_asset_path
import pytest

from backups2datalad.adataset import AsyncDataset
from backups2datalad.annex import AsyncAnnex
from backups2datalad.asyncer import Downloader, Report, ToDownload
from backups2datalad.blob import BlobBackup
from backups2datalad.config import BackupConfig
from backups2datalad.logging import log as plog
from backups2datalad.manager import Manager
from backups2datalad.util import AssetTracker, UnexpectedChangeError

pytestmark = pytest.mark.anyio


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, text=True, capture_output=True
    ).stdout


@pytest.mark.ai_generated
@pytest.mark.parametrize("case", ["new", "modified", "unchanged"])
async def test_process_blob_removes_only_replaced_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """
    A new asset is registered without a `git rm` before it, a modified one
    with one, and an unchanged one is left alone -- in a real git-annex
    repository, so that the resulting index is checked too.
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
        (repo / path).write_bytes(content if case == "unchanged" else b"old content\n")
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
    register_url.assert_not_called()
    assert (report.added, report.registered, report.failed) == (1, 0, 1)
    with pytest.raises(RuntimeError, match="1 asset failed to download"):
        report.check()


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
) -> tuple[list[str], Report]:
    """
    Run `process_blob()` on a binary asset at ``path`` with ``content``, the
    tracker reporting ``md_diff`` for its metadata, and return the paths it
    ran `git rm` on and its report.  ``from_key`` stands in for
    `AsyncAnnex.from_key()`.
    """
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
