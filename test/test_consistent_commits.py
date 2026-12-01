"""
A commit of a Dandiset's mirror is to agree with its `.dandi/assets.json`.

git-annex reports a file added before it updates the index, and does not
notice if that update then fails, as it does while `.git/index.lock` is taken
(#72).  Commits were made that recorded assets whose files were left
untracked, and once those were cleaned away nothing fetched them again (#153).
So: staging is checked and tried again, the record is checked against the
index before a commit, and a record already at odds with the index is put
right when it is loaded.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
import re
import subprocess

import anyio
from obscure import OBSCURE_NAMES, obscure_asset_path
import pytest

from backups2datalad import adataset
from backups2datalad.adataset import AsyncDataset
from backups2datalad.asyncer import stage_recorded_assets
from backups2datalad.config import BackupConfig
from backups2datalad.logging import log as plog
from backups2datalad.util import AssetTracker

pytestmark = pytest.mark.anyio

KEY = "SHA256E-s8--434728a410a78f56fc1b5899c3593436e61ab0c731e9072d95e96db290205e53.nwb"


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, text=True, capture_output=True
    ).stdout


def status(repo: Path) -> str:
    return git(repo, "status", "--porcelain", "-z", "--untracked-files=all")


def make_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "ds"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "annex", "init", "-q")
    git(repo, "commit", "-q", "--allow-empty", "-m", "Initial")
    return repo


def lose_fromkey(repo: Path, path: str) -> None:
    """
    Have `git annex fromkey` add a file at ``path`` and lose its update of
    the index, the way a sync does to one whose flush finds the index locked
    """
    index_lock = repo / ".git" / "index.lock"
    index_lock.touch()
    try:
        r = subprocess.run(
            ["git", "annex", "fromkey", "--force", "--json", "--", KEY, path],
            cwd=repo,
            check=True,
            text=True,
            capture_output=True,
        )
    finally:
        index_lock.unlink()
    # Reported as added all the same
    assert json.loads(r.stdout)["success"] is True
    assert (repo / path).is_symlink()
    assert f"?? {path}\0" in status(repo)


def ours(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """
    Our own WARNINGs among the records captured: with the root logger at
    DEBUG, as the full suite has it, asyncio's are among them too.
    """
    return [
        r
        for r in caplog.records
        if r.name.startswith("backups2datalad") and r.levelno >= logging.WARNING
    ]


def warned(record: logging.LogRecord) -> bool:
    return "1 asset reported added" in record.getMessage()


def make_tracker(repo: Path, *paths: str) -> AssetTracker:
    return AssetTracker(
        filepath=repo / ".dandi" / "assets.json",
        local_assets=set(),
        asset_metadata={p: {"path": p} for p in paths},
    )


@pytest.mark.ai_generated
async def test_get_asset_files(tmp_path: Path) -> None:
    """
    The assets of a mirror are what its index lists, less our own metadata
    files: files in Git, links into the annex, and Zarrs (submodules).  What
    is merely lying in the working tree is not among them.
    """
    repo = make_repo(tmp_path)
    text = obscure_asset_path("notes.tsv")
    annexed = obscure_asset_path("data.nwb")
    zarr = obscure_asset_path("sample.zarr")
    (repo / text).parent.mkdir(parents=True)
    (repo / text).write_text("a\tb\n")
    git(repo, "annex", "fromkey", "--force", "--", KEY, annexed)
    for meta in ("dandiset.yaml", ".gitattributes", ".dandi/assets.json"):
        (repo / meta).parent.mkdir(exist_ok=True)
        (repo / meta).write_text("x\n")
    git(repo, "add", "--", text, "dandiset.yaml", ".gitattributes", ".dandi")
    git(
        repo,
        "update-index",
        "--add",
        "--cacheinfo",
        f"160000,{git(repo, 'rev-parse', 'HEAD').strip()},{zarr}",
    )
    (repo / OBSCURE_NAMES[0]).write_text("untracked\n")
    assert await AsyncDataset(repo).get_asset_files() == {text, annexed, zarr}


@pytest.mark.ai_generated
@pytest.mark.parametrize("filtered", [False, True])
def test_drop_orphans(tmp_path: Path, filtered: bool) -> None:
    """
    A record of an asset that has no file in the backup is dropped when the
    record is loaded, so that the asset is added again like a new one --
    unless an asset filter leaves it out of this run.
    """
    kept, gone = obscure_asset_path("kept.nwb"), obscure_asset_path("gone.nwb")
    assets_json = tmp_path / ".dandi" / "assets.json"
    assets_json.parent.mkdir()
    assets_json.write_text(json.dumps([{"path": gone}, {"path": kept}]))
    tracker = AssetTracker.from_dataset(tmp_path, {kept})
    config = BackupConfig(
        backup_root=tmp_path,
        asset_filter=re.compile("kept") if filtered else None,
    )
    assert tracker.drop_orphans(config) == ([] if filtered else [gone])
    assert set(tracker.asset_metadata) == ({kept, gone} if filtered else {kept})
    assert tracker.local_assets == {kept}


@pytest.mark.ai_generated
@pytest.mark.parametrize("lock_goes", [True, False])
async def test_add_sees_to_staging(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    lock_goes: bool,
) -> None:
    """
    `git annex add` exits 0 having left the file unstaged if the index was
    locked when it came to update it.  `AsyncDataset.add()` asks Git whether
    the file got staged and tries again, a limited number of times.
    """
    repo = make_repo(tmp_path)
    monkeypatch.setattr(adataset, "STAGING_RETRY_DELAYS", (0.3, 0.3))
    path = OBSCURE_NAMES[1]
    (repo / path).write_text("text\n")
    ds = AsyncDataset(repo)
    index_lock = repo / ".git" / "index.lock"
    index_lock.touch()

    async def unlock() -> None:
        await anyio.sleep(0.1)
        index_lock.unlink()

    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        if lock_goes:
            async with anyio.create_task_group() as tg:
                tg.start_soon(unlock)
                await ds.add(path)
            assert status(repo) == f"A  {path}\0"
        else:
            with pytest.raises(RuntimeError, match="unstaged 3 times over"):
                await ds.add(path)
            index_lock.unlink()
            assert status(repo) == f"?? {path}\0"
    retries = [r for r in ours(caplog) if "unstaged" in r.getMessage()]
    assert len(retries) == (1 if lock_goes else 2)


@pytest.mark.ai_generated
async def test_stage_recorded_assets(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """
    A file git-annex reported added and then failed to stage (#72) is staged
    before the commit that records it, so that the commit has it.
    """
    repo = make_repo(tmp_path)
    lost = obscure_asset_path("lost.nwb")
    staged = obscure_asset_path("staged.nwb")
    git(repo, "annex", "fromkey", "--force", "--", KEY, staged)
    lose_fromkey(repo, lost)
    ds = AsyncDataset(repo)
    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        await stage_recorded_assets(
            ds,
            make_tracker(repo, staged, lost),
            BackupConfig(backup_root=tmp_path),
            plog,
        )
    assert status(repo) == "".join(f"A  {p}\0" for p in sorted([lost, staged]))
    assert [warned(r) for r in ours(caplog)] == [True]
    await ds.commit("Assets")
    assert status(repo) == ""
    assert git(repo, "ls-tree", "-r", "--name-only", "-z", "HEAD").split("\0")[
        :-1
    ] == sorted([lost, staged])


@pytest.mark.ai_generated
@pytest.mark.parametrize("filtered", [False, True])
async def test_stage_recorded_assets_refuses_missing(
    tmp_path: Path, filtered: bool
) -> None:
    """
    A recorded asset with no file to stage means the commit would list an
    asset the backup lacks: no commit is to be made of that -- unless an
    asset filter leaves the asset out of this run.
    """
    repo = make_repo(tmp_path)
    there, gone = obscure_asset_path("there.nwb"), obscure_asset_path("gone.nwb")
    git(repo, "annex", "fromkey", "--force", "--", KEY, there)
    ds = AsyncDataset(repo)
    tracker = make_tracker(repo, there, gone)
    config = BackupConfig(
        backup_root=tmp_path,
        asset_filter=re.compile("there") if filtered else None,
    )
    if filtered:
        await stage_recorded_assets(ds, tracker, config, plog)
    else:
        with pytest.raises(RuntimeError) as excinfo:
            await stage_recorded_assets(ds, tracker, config, plog)
        msg = str(excinfo.value)
        assert "1 asset recorded in .dandi/assets.json but not staged" in msg
        assert "not in the working tree; not committing" in msg
    assert status(repo) == f"A  {there}\0"


@pytest.mark.ai_generated
async def test_stage_retries_while_index_locked(tmp_path: Path) -> None:
    """`AsyncDataset.stage()` waits out a lock on the index, as `remove()` does."""
    repo = make_repo(tmp_path)
    path = obscure_asset_path("lost.nwb")
    lose_fromkey(repo, path)
    ds = AsyncDataset(repo)
    index_lock = repo / ".git" / "index.lock"
    index_lock.touch()

    async def unlock() -> None:
        await anyio.sleep(0.2)
        index_lock.unlink()

    async with anyio.create_task_group() as tg:
        tg.start_soon(unlock)
        await ds.stage([path])
    assert status(repo) == f"A  {path}\0"
    assert ds.lock.value == 1
