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

from collections.abc import AsyncIterator
from datetime import datetime, timezone
import hashlib
import json
import logging
from pathlib import Path
import re
import subprocess
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anyio
from dandi.consts import EmbargoStatus
from obscure import OBSCURE_NAMES, obscure_asset_path
import pytest

from backups2datalad import adataset, asyncer, datasetter
from backups2datalad.adataset import AsyncDataset
from backups2datalad.annex import AsyncAnnex
from backups2datalad.asyncer import (
    Downloader,
    ToDownload,
    abbreviate_paths,
    async_assets,
    stage_recorded_assets,
)
from backups2datalad.blob import BlobBackup
from backups2datalad.config import BackupConfig
from backups2datalad.datasetter import DandiDatasetter
from backups2datalad.logging import log as plog
from backups2datalad.manager import Manager
from backups2datalad.syncer import Syncer
from backups2datalad.util import AssetTracker, UnexpectedChangeError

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
    # A Zarr is recorded like any asset, and is no exception
    zarr = obscure_asset_path("gone.zarr")
    assets_json = tmp_path / ".dandi" / "assets.json"
    assets_json.parent.mkdir()
    assets_json.write_text(json.dumps([{"path": p} for p in (gone, kept, zarr)]))
    tracker = AssetTracker.from_dataset(tmp_path, {kept})
    config = BackupConfig(
        backup_root=tmp_path,
        asset_filter=re.compile("kept") if filtered else None,
    )
    assert tracker.drop_orphans(config) == ([] if filtered else sorted([gone, zarr]))
    assert set(tracker.asset_metadata) == ({kept, gone, zarr} if filtered else {kept})
    assert tracker.local_assets == {kept}


@pytest.mark.ai_generated
@pytest.mark.parametrize("lock_goes", [True, False])
@pytest.mark.parametrize("tracked", [False, True])
async def test_add_sees_to_staging(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    lock_goes: bool,
    tracked: bool,
) -> None:
    """
    `git annex add` exits 0 having left the file as it was if the index was
    locked when it came to update it.  `AsyncDataset.add()` asks Git whether
    the file got staged and tries again, a limited number of times -- for a
    new file and for a change to a tracked one, as `.dandi/assets.json` is.
    """
    repo = make_repo(tmp_path)
    # As for a mirror's small text files, which its policy keeps in Git
    git(repo, "config", "annex.largefiles", "nothing")
    monkeypatch.setattr(adataset, "STAGING_RETRY_DELAYS", (0.01, 0.01))
    path = OBSCURE_NAMES[1]
    if tracked:
        (repo / path).write_text("old\n")
        git(repo, "add", "--", path)
        git(repo, "commit", "-q", "-m", "Old")
    (repo / path).write_text("text\n")
    staged, unstaged = (
        (f"M  {path}\0", f" M {path}\0")
        if tracked
        else (
            f"A  {path}\0",
            f"?? {path}\0",
        )
    )
    ds = AsyncDataset(repo)
    index_lock = repo / ".git" / "index.lock"
    index_lock.touch()
    real_call_annex = ds.call_annex
    calls = 0

    async def call_annex(*args: str | Path, **kwargs: Any) -> None:
        # The lock goes once git-annex has lost its update to it, not after
        # some time git-annex may or may not have needed to get that far
        nonlocal calls
        calls += 1
        await real_call_annex(*args, **kwargs)
        if lock_goes and calls == 1:
            index_lock.unlink()

    monkeypatch.setattr(ds, "call_annex", call_annex)
    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        if lock_goes:
            await ds.add(path)
            assert calls == 2
            assert status(repo) == staged
        else:
            with pytest.raises(RuntimeError, match="unstaged 3 times over"):
                await ds.add(path)
            index_lock.unlink()
            assert calls == 3
            assert status(repo) == unstaged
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
    # As `addurl` leaves a file it took for Git's, with its update lost
    text = obscure_asset_path("lost.tsv")
    git(repo, "annex", "fromkey", "--force", "--", KEY, staged)
    lose_fromkey(repo, lost)
    (repo / text).write_text("a\tb\n")
    ds = AsyncDataset(repo)
    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        await stage_recorded_assets(
            ds,
            make_tracker(repo, staged, lost, text),
            BackupConfig(backup_root=tmp_path),
            plog,
        )
    assert status(repo) == "".join(f"A  {p}\0" for p in sorted([lost, staged, text]))
    assert ["2 assets reported added" in r.getMessage() for r in ours(caplog)] == [True]
    await ds.commit("Assets")
    assert status(repo) == ""
    modes = {}
    for entry in git(repo, "ls-tree", "-r", "-z", "HEAD").split("\0")[:-1]:
        info, _, name = entry.partition("\t")
        modes[name] = info.split()[0]
    assert modes == {lost: "120000", staged: "120000", text: "100644"}


@pytest.mark.ai_generated
@pytest.mark.parametrize(
    "case",
    ["missing", "one_staged", "none_staged", "present", "directory", "filtered"],
)
async def test_stage_recorded_assets_refuses_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """
    A recorded asset that is still not in the index after staging means the
    commit would list an asset it lacks: no commit is to be made of that --
    unless an asset filter leaves the asset out of this run.  What could be
    staged is, and the error says of the rest whether their files exist.  A
    directory -- a Zarr cloned but not added as a submodule -- is not staged:
    that would commit a submodule `.gitmodules` does not list.
    """
    repo = make_repo(tmp_path)
    # A Zarr without its submodule is as missing as a blob without its file
    there, gone = obscure_asset_path("there.nwb"), obscure_asset_path("gone.zarr")
    lost = obscure_asset_path("lost.nwb")
    git(repo, "annex", "fromkey", "--force", "--", KEY, there)
    paths = [there] if case == "present" else [there, gone]
    if case in ("one_staged", "none_staged", "present"):
        lose_fromkey(repo, lost)
        paths.append(lost)
    elif case == "directory":
        (repo / gone).mkdir(parents=True)
        git(repo / gone, "init", "-q")
        git(repo / gone, "commit", "-q", "--allow-empty", "-m", "A Zarr")
    ds = AsyncDataset(repo)
    if case in ("none_staged", "present"):
        # Staging that stages nothing, whatever the reason
        monkeypatch.setattr(ds, "stage", AsyncMock())
    tracker = make_tracker(repo, *paths)
    config = BackupConfig(
        backup_root=tmp_path,
        asset_filter=re.compile("there") if case == "filtered" else None,
    )
    if case == "filtered":
        await stage_recorded_assets(ds, tracker, config, plog)
    else:
        with pytest.raises(RuntimeError) as excinfo:
            await stage_recorded_assets(ds, tracker, config, plog)
        what, left = {
            "missing": ("1 asset", "not in the working tree"),
            "one_staged": ("1 asset", "not in the working tree"),
            "none_staged": ("2 assets", "1 of them not in the working tree"),
            "present": ("1 asset", "in the working tree"),
            "directory": ("1 asset", "in the working tree"),
        }[case]
        named = {
            "missing": [gone],
            "one_staged": [gone],
            "none_staged": sorted([gone, lost]),
            "present": [lost],
            "directory": [gone],
        }[case]
        assert str(excinfo.value) == (
            f"{repo}: {what} recorded in .dandi/assets.json but not staged,"
            f" and {left}; not committing: {abbreviate_paths(named)}"
        )
    in_index = [there, lost] if case == "one_staged" else [there]
    untracked = {"none_staged": [lost], "present": [lost], "directory": [f"{gone}/"]}
    assert status(repo) == "".join(
        [f"A  {p}\0" for p in sorted(in_index)]
        + [f"?? {p}\0" for p in untracked.get(case, [])]
    )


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


@pytest.mark.ai_generated
async def test_stage_takes_paths_literally(tmp_path: Path) -> None:
    """
    `AsyncDataset.stage()` stages the files named, not what their names
    match as patterns: "a[1].nwb" is not to take "a1.nwb" along.
    """
    repo = make_repo(tmp_path)
    for name in ("a[1].nwb", "a1.nwb", "-a.nwb"):
        (repo / name).write_text("x\n")
    await AsyncDataset(repo).stage(["a[1].nwb", "-a.nwb"])
    assert status(repo) == "A  -a.nwb\0A  a[1].nwb\0?? a1.nwb\0"


@pytest.mark.ai_generated
async def test_replaced_asset_is_forgotten_with_its_file(tmp_path: Path) -> None:
    """
    The record of an asset being replaced goes when its file is removed:
    should the new version then fail to arrive, the record would list an
    asset the backup no longer has, and the commit be refused for it.
    """
    repo = make_repo(tmp_path)
    path = obscure_asset_path("data.nwb")
    git(repo, "annex", "fromkey", "--force", "--", KEY, path)
    git(repo, "commit", "-q", "-m", "Old version")
    tracker = make_tracker(repo, path)
    content = b"new content\n"
    blob = MagicMock(spec=BlobBackup)
    blob.path = path
    blob.asset = MagicMock(
        path=path,
        size=len(content),
        created=datetime(2024, 1, 1, tzinfo=timezone.utc),
        base_download_url="https://api.example/assets/1/download/",
    )
    blob.asset.json_dict.return_value = {"path": path, "modified": "new"}
    blob.sha256_digest = hashlib.sha256(content).hexdigest()
    blob.is_binary.return_value = True
    blob.register_url = AsyncMock()
    blob.log = plog
    ds = AsyncDataset(repo)
    async with AsyncAnnex(repo) as annex:
        annex.from_key = AsyncMock(  # type: ignore[method-assign]
            side_effect=RuntimeError("no new version")
        )
        dm = Downloader(
            dandiset_id="000001",
            embargoed=True,
            embargo_status=EmbargoStatus.EMBARGOED,
            ds=ds,
            manager=make_manager(tmp_path),
            tracker=tracker,
            s3client=MagicMock(),
            annex=annex,
        )
        sender, receiver = anyio.create_memory_object_stream[ToDownload](1)
        async with receiver:
            with pytest.raises(RuntimeError, match="no new version"):
                await dm.process_blob(blob, sender)
    assert status(repo) == f"D  {path}\0"
    assert tracker.asset_metadata == {}
    # So that a commit of this state is one the check lets through
    await stage_recorded_assets(ds, tracker, BackupConfig(backup_root=tmp_path), plog)


def make_manager(tmp_path: Path) -> Manager:
    return Manager(
        config=BackupConfig(backup_root=tmp_path), gh=None, log=plog, token="token"
    )


async def run_sync_dataset(
    repo: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    in_archive: list[str],
    add: str | None = None,
    error_on_change: bool = False,
    stable: bool = True,
) -> bool:
    """
    Run the real `DandiDatasetter.sync_dataset()` on ``repo`` with the asset
    loop replaced: the archive has the assets ``in_archive``, all of them
    backed up already but for ``add``, which the loop adds the way git-annex
    does when it loses its update of the index.  The Dandiset's metadata has
    changed; unless ``stable``, so does its asset listing while we fetch it,
    so that the assets are not synced.
    """

    async def sync_assets(self: Syncer, _assets: list) -> None:
        if add is not None:
            lose_fromkey(repo, add)
            self.tracker.asset_metadata[add] = {"path": add}
        for p in in_archive:
            self.tracker.remote_assets.add(p)
            self.tracker.local_assets.discard(p)

    async def update_dandiset_metadata(*_args: Any, **_kwargs: Any) -> None:
        (repo / "dandiset.yaml").write_text("name: changed\n")
        git(repo, "add", "--", "dandiset.yaml")

    monkeypatch.setattr(Syncer, "sync_assets", sync_assets)
    monkeypatch.setattr(
        datasetter, "update_dandiset_metadata", update_dandiset_metadata
    )
    monkeypatch.setattr(
        datasetter,
        "fetch_stable_assets",
        AsyncMock(return_value=[] if stable else None),
    )
    dandiset = MagicMock()
    dandiset.identifier = "000001"
    dandiset.version_id = "draft"
    dandiset.version.modified = datetime(2024, 1, 1, tzinfo=timezone.utc)
    dandiset.embargo_status = EmbargoStatus.OPEN
    return await DandiDatasetter.sync_dataset(
        MagicMock(),
        dandiset,
        AsyncDataset(repo),
        make_manager(tmp_path),
        error_on_change,
    )


def make_mirror(tmp_path: Path, files: list[str], recorded: list[str]) -> Path:
    """A mirror with ``files`` committed and ``recorded`` in its assets.json"""
    repo = make_repo(tmp_path)
    for p in files:
        git(repo, "annex", "fromkey", "--force", "--", KEY, p)
    (repo / ".dandi").mkdir()
    (repo / ".dandi" / "assets.json").write_text(
        json.dumps([{"path": p} for p in sorted(recorded)])
    )
    git(repo, "add", "--", ".dandi/assets.json")
    git(repo, "commit", "-q", "-m", "Mirror")
    return repo


def recorded_in(repo: Path, commit: str = "HEAD") -> list[str]:
    return [
        md["path"]
        for md in json.loads(git(repo, "show", f"{commit}:.dandi/assets.json"))
    ]


def subject(repo: Path) -> str:
    return git(repo, "log", "-1", "--format=%s").strip()


def files_in(repo: Path, commit: str = "HEAD") -> list[str]:
    return [
        p
        for p in git(repo, "ls-tree", "-r", "--name-only", "-z", commit).split("\0")
        if p and not p.startswith(".dandi/") and p != "dandiset.yaml"
    ]


@pytest.mark.ai_generated
async def test_sync_commits_what_git_annex_left_unstaged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A sync whose asset loop had git-annex lose an update of the index (#72)
    ends in a commit that has the file, where it ended in one that recorded
    the asset without it, and in "still dirty after committing".
    """
    kept, lost = obscure_asset_path("kept.nwb"), obscure_asset_path("lost.nwb")
    repo = make_mirror(tmp_path, [kept], [kept])
    assert await run_sync_dataset(
        repo, tmp_path, monkeypatch, in_archive=[kept, lost], add=lost
    )
    assert status(repo) == ""
    assert recorded_in(repo) == files_in(repo) == sorted([kept, lost])


@pytest.mark.ai_generated
async def test_asset_loop_commits_what_git_annex_left_unstaged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    The commit `async_assets()` makes of the assets it synced has the file
    of one whose update of the index git-annex lost, like the final commit
    of the sync does.
    """
    kept, lost = obscure_asset_path("kept.nwb"), obscure_asset_path("lost.nwb")
    gone = obscure_asset_path("gone.nwb")
    repo = make_mirror(tmp_path, [kept], [kept, gone])
    when = datetime(2024, 1, 1, tzinfo=timezone.utc)
    manager = make_manager(tmp_path)
    tracker = AssetTracker.from_dataset(repo, {kept})
    assert tracker.drop_orphans(manager.config) == [gone]

    async def run_downloader(dm: Downloader, aia: AsyncIterator[Any]) -> None:
        async for _ in aia:
            pass
        lose_fromkey(repo, lost)
        dm.tracker.asset_metadata[lost] = {"path": lost}
        dm.report.registered += 1
        dm.report.added += 1
        dm.last_timestamp = when

    async def no_versions(**kwargs: bool) -> AsyncIterator[Any]:
        assert kwargs == {"include_draft": False}
        published: list[Any] = []
        for version in published:
            yield version

    monkeypatch.setattr(asyncer, "run_downloader", run_downloader)
    dandiset = MagicMock()
    dandiset.identifier = "000001"
    dandiset.version_id = "draft"
    dandiset.version.modified = when
    dandiset.embargo_status = EmbargoStatus.OPEN
    dandiset.aget_versions = no_versions
    report = await async_assets(dandiset, AsyncDataset(repo), manager, tracker, [])
    assert report.commits == 1
    assert status(repo) == ""
    assert recorded_in(repo) == files_in(repo) == sorted([kept, lost])
    # This commit took the dropped record out of assets.json, so it says so,
    # and the one `sync_dataset()` ends with will not say it again
    assert subject(repo) == (
        "[backups2datalad] 1 file added, 1 asset recorded without files"
        " dropped from .dandi/assets.json"
    )
    assert tracker.take_dropped() == 0


@pytest.mark.ai_generated
@pytest.mark.parametrize("verify", [False, True])
async def test_sync_drops_records_without_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    verify: bool,
) -> None:
    """
    A mirror whose assets.json records an asset it has no file for, as
    earlier commits left some (#153), has the record dropped by its next
    sync, and says so in the commit; verifying, the sync reports it as an
    incomplete backup and changes nothing.
    """
    kept, gone = obscure_asset_path("kept.nwb"), obscure_asset_path("gone.nwb")
    repo = make_mirror(tmp_path, [kept], [kept, gone])
    head = git(repo, "rev-parse", "HEAD")
    with caplog.at_level(logging.WARNING, logger="backups2datalad"):
        if verify:
            with pytest.raises(UnexpectedChangeError, match="backup is incomplete"):
                await run_sync_dataset(
                    repo, tmp_path, monkeypatch, in_archive=[kept], error_on_change=True
                )
            assert git(repo, "rev-parse", "HEAD") == head
            assert ours(caplog) == []
        else:
            assert await run_sync_dataset(
                repo, tmp_path, monkeypatch, in_archive=[kept]
            )
            assert recorded_in(repo) == files_in(repo) == [kept]
            assert subject(repo) == (
                "[backups2datalad] 1 asset recorded without files dropped from"
                " .dandi/assets.json"
            )
            assert [
                "1 asset recorded in .dandi/assets.json but missing" in r.getMessage()
                for r in ours(caplog)
            ] == [True]
    assert status(repo) == ""


@pytest.mark.ai_generated
async def test_unsynced_assets_leave_dropped_records_unmentioned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A run that does not sync the assets, their listing having changed while
    it was fetched, does not rewrite assets.json: its commit is not to say
    that records were dropped from it, which is for a later run to do.
    """
    kept, gone = obscure_asset_path("kept.nwb"), obscure_asset_path("gone.nwb")
    repo = make_mirror(tmp_path, [kept], [kept, gone])
    assert await run_sync_dataset(
        repo, tmp_path, monkeypatch, in_archive=[kept], stable=False
    )
    assert status(repo) == ""
    assert subject(repo) == "[backups2datalad] Only some metadata updates"
    assert recorded_in(repo) == sorted([kept, gone])
