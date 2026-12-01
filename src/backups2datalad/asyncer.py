from __future__ import annotations

from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from contextlib import aclosing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import partial
import hashlib
import json
from operator import attrgetter
import os
import os.path
from pathlib import Path, PurePosixPath
import shlex
import subprocess
from types import TracebackType

import anyio
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from dandi.consts import EmbargoStatus
from dandi.dandiapi import AssetType
from dandi.exceptions import NotFoundError
from dandischema.models import DigestType
import datalad
from datalad.api import clone
import httpx

from .adandi import RemoteAsset, RemoteBlobAsset, RemoteDandiset, RemoteZarrAsset
from .adataset import AssetsState, AsyncDataset
from .aioutil import TextProcess, aruncmd, open_git_annex
from .annex import AsyncAnnex
from .blob import BlobBackup
from .config import BackupConfig, ZarrMode
from .consts import GIT_OPTIONS, USER_AGENT
from .logging import PrefixedLogger, log
from .manager import Manager
from .procedures.cfg_dandiset import size_limit_bytes
from .util import (
    AssetTracker,
    MirrorMissingError,
    UnexpectedChangeError,
    describe_dropped,
    format_errors,
    key2hash,
    maxdatetime,
    quantify,
)
from .zarr import ZarrLink, sync_zarr


@dataclass
class ToDownload:
    blob: BlobBackup
    url: str


@dataclass
class Report:
    commits: int = 0
    added: int = 0
    updated: int = 0
    registered: int = 0
    downloaded: int = 0
    failed: int = 0
    hash_mismatches: int = 0
    old_unhashed: int = 0

    def update(self, other: Report) -> None:
        self.commits += other.commits
        self.added += other.added
        self.updated += other.updated
        self.registered += other.registered
        self.downloaded += other.downloaded
        self.failed += other.failed
        self.hash_mismatches += other.hash_mismatches
        self.old_unhashed += other.old_unhashed

    def get_commit_message(self, dropped: int = 0) -> str:
        msgparts = []
        if self.added:
            msgparts.append(f"{quantify(self.added, 'file')} added")
        if self.updated:
            msgparts.append(f"{quantify(self.updated, 'file')} updated")
        if dropped:
            msgparts.append(describe_dropped(dropped))
        if not msgparts:
            msgparts.append("Only some metadata updates")
        return f"[backups2datalad] {', '.join(msgparts)}"

    def check(self) -> None:
        errors: list[str] = []
        if self.failed:
            errors.append(f"{quantify(self.failed, 'asset')} failed to download")
        if self.hash_mismatches:
            errors.append(
                f"{quantify(self.hash_mismatches, 'asset')} had the wrong hash"
                " after downloading"
            )
        if self.old_unhashed:
            errors.append(
                f"{quantify(self.old_unhashed, 'asset')} on server had no"
                " SHA256 hash despite advanced age"
            )
        if errors:
            raise RuntimeError(
                f"Errors occurred while downloading: {'; '.join(errors)}"
            )


@dataclass
class Downloader:
    dandiset_id: str
    embargoed: bool
    embargo_status: EmbargoStatus
    ds: AsyncDataset
    manager: Manager
    tracker: AssetTracker
    s3client: httpx.AsyncClient
    annex: AsyncAnnex
    error_on_change: bool = False
    # Set after construction, once the task group it will run under exists --
    # see `async_assets()`, which enters `async with dm:` *around* the task
    # group so that `__aexit__` (which must force-close `addurl`) only runs
    # once every task in the group -- including `addurl`'s own feeder/reader
    # tasks -- has actually finished or been cancelled.
    nursery: anyio.abc.TaskGroup | None = None
    addurl: TextProcess | None = None
    addurl_lock: anyio.Lock = field(init=False, default_factory=anyio.Lock)
    last_timestamp: datetime | None = None
    report: Report = field(init=False, default_factory=Report)
    in_progress: dict[str, ToDownload] = field(init=False, default_factory=dict)
    download_sender: MemoryObjectSendStream[ToDownload] = field(init=False)
    download_receiver: MemoryObjectReceiveStream[ToDownload] = field(init=False)
    zarrs: dict[str, ZarrLink] = field(init=False, default_factory=dict)
    need_add: list[str] = field(init=False, default_factory=list)

    def __post_init__(self) -> None:
        (
            self.download_sender,
            self.download_receiver,
        ) = anyio.create_memory_object_stream(0)

    @property
    def config(self) -> BackupConfig:
        return self.manager.config

    @property
    def log(self) -> PrefixedLogger:
        return self.manager.log

    @property
    def repo(self) -> Path:
        return self.ds.pathobj

    async def __aenter__(self) -> Downloader:
        # Sample the keys missing from the backup remote before any asset is
        # registered, so that "Not in backup remote" means "missing when this
        # run started" rather than depending on which asset reaches the check
        # first.  Costs one `findkeys` per Dandiset per run, even on a no-op,
        # but only when a backup remote is configured; with none it is a
        # `None` short-circuit rather than a subprocess.
        remote = self.config.dandisets.remote
        await self.annex.get_keys_missing_from(
            remote.name if remote is not None else None
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        _exc_val: BaseException | None,
        _exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is None:
            if self.addurl is not None:
                await self.addurl.aclose()
        else:
            with anyio.CancelScope(shield=True):
                if self.addurl is not None:
                    await self.addurl.force_aclose()

    async def asset_loop(self, aia: AsyncIterator[RemoteAsset | None]) -> None:
        assert self.nursery is not None
        now = datetime.now(timezone.utc)
        downloading = True
        async with self.download_sender:
            async for asset in aia:
                if asset is None:
                    break
                self.tracker.remote_assets.add(asset.path)
                if downloading:
                    if asset.asset_type == AssetType.ZARR:
                        try:
                            zarr_digest = asset.get_digest_value()
                        except NotFoundError:
                            self.log.info(
                                "%s: Zarr checksum has not been computed yet;"
                                " not downloading any more assets",
                                asset.path,
                            )
                            downloading = False
                        else:
                            assert isinstance(asset, RemoteZarrAsset)
                            self.nursery.start_soon(
                                self.process_zarr,
                                asset,
                                zarr_digest,
                                name=f"process_zarr:{asset.path}",
                            )
                    else:
                        assert isinstance(asset, RemoteBlobAsset)
                        try:
                            sha256_digest = asset.get_digest_value(DigestType.sha2_256)
                            assert sha256_digest is not None
                        except NotFoundError:
                            self.log.info(
                                "%s: SHA256 has not been computed yet;"
                                " not downloading any more assets",
                                asset.path,
                            )
                            downloading = False
                        else:
                            blob = BlobBackup(
                                asset=asset,
                                sha256_digest=sha256_digest,
                                manager=self.manager.with_sublogger(
                                    f"Asset {asset.path}"
                                ),
                            )
                            self.nursery.start_soon(
                                self.process_blob,
                                blob,
                                self.download_sender.clone(),
                                name=f"process_blob:{asset.path}",
                            )
                # Not `else`, as we want to "fall through" if `downloading`
                # is negated above.
                if not downloading:
                    self.log.info("%s: Will download in a future run", asset.path)
                    self.tracker.mark_future(asset)
                    if (
                        asset.asset_type == AssetType.BLOB
                        and now - asset.created > timedelta(days=1)
                    ):
                        try:
                            asset.get_digest_value(DigestType.sha2_256)
                        except NotFoundError:
                            self.log.error(
                                "%s: Asset created more than a day ago"
                                " but SHA256 digest has not yet been computed",
                                asset.path,
                            )
                            self.report.old_unhashed += 1

    async def process_blob(
        self,
        blob: BlobBackup,
        sender: MemoryObjectSendStream[ToDownload],
    ) -> None:
        async with sender:
            self.last_timestamp = maxdatetime(self.last_timestamp, blob.asset.created)
            dest = self.repo / blob.path
            md_diff = self.tracker.register_asset(blob.asset, force=self.config.force)
            if md_diff is None:
                blob.log.debug("metadata unchanged; not taking any further action")
                self.tracker.finish_asset(blob.path)
                return
            if not self.config.match_asset(blob.path):
                blob.log.debug("Skipping asset")
                self.tracker.finish_asset(blob.path)
                return
            if self.error_on_change:
                raise UnexpectedChangeError(
                    f"Dandiset {self.dandiset_id}: Metadata for asset"
                    f" {blob.path} was changed/added but draft timestamp was"
                    f" not updated on server:\n\nMetadata diff:\n\n{md_diff}\n"
                )
            blob.log.info("Syncing")
            dest.parent.mkdir(parents=True, exist_ok=True)
            to_update = False
            if not (dest.exists() or dest.is_symlink()):
                blob.log.info("Not in dataset; will add")
                to_update = True
                self.report.added += 1
            else:
                blob.log.debug("About to fetch hash from annex")
                if blob.sha256_digest == await self.get_annex_hash(dest):
                    blob.log.info(
                        "Asset in dataset, and hash shows no modification;"
                        " will not update",
                    )
                    self.tracker.finish_asset(blob.path)
                else:
                    blob.log.info(
                        "Asset in dataset, and hash shows modification; will update",
                    )
                    to_update = True
                    self.report.updated += 1
                    # Only a file being replaced needs a `git rm`.  One per
                    # *new* file took `.git/index.lock` and read the whole
                    # index even with nothing to remove -- 177k of them took
                    # 000571 15.5 h -- and git-annex's own index updates,
                    # which are not retried, lose their files while we hold
                    # that lock (#72).
                    await self.ds.remove(blob.path)
                    # The record goes with the file it described: should the
                    # replacement then fail to arrive, a commit is not to list
                    # an asset whose file was just removed from it.
                    self.tracker.forget_asset(blob.path)
            if to_update:
                # Text files above the size limit are annexed as well; cf. the
                # `.gitattributes` policy set by `cfg_dandiset`.
                if blob.is_binary() or blob.asset.size > size_limit_bytes():
                    blob.log.info(
                        "File is binary or too large for Git;"
                        " registering key with git-annex"
                    )
                    key = await self.annex.mkkey(
                        PurePosixPath(blob.path).name,
                        blob.asset.size,
                        blob.sha256_digest,
                    )
                    await self.annex.from_key(key, blob.path)
                    if not self.embargoed:
                        bucket_url = await blob.get_file_bucket_url(self.s3client)
                        await blob.register_url(self.annex, key, bucket_url)
                    await blob.register_url(
                        self.annex, key, blob.asset.base_download_url
                    )
                    if (
                        remote := self.config.dandisets.remote
                    ) is not None and key in await self.annex.get_keys_missing_from(
                        remote.name
                    ):
                        blob.log.info("Not in backup remote %r", remote.name)
                    self.tracker.finish_asset(blob.path)
                    self.report.registered += 1
                else:
                    await self.ensure_addurl()
                    url = blob.asset.base_download_url
                    blob.log.info(
                        "File is text; sending off for download from %s",
                        url,
                    )
                    await sender.send(ToDownload(blob=blob, url=url))

    async def process_zarr(
        self, asset: RemoteZarrAsset, zarr_digest: str | None
    ) -> None:
        assert self.nursery is not None
        if self.manager.config.zarr_mode is ZarrMode.ASSET_CHECKSUM:
            if not self.tracker.register_asset_by_timestamp(
                asset, force=self.config.force
            ):
                self.log.info(
                    "Zarr %s: asset timestamp up to date; not syncing", asset.zarr
                )
                self.tracker.finish_asset(asset.path)
                return
        else:
            self.tracker.register_asset(asset, force=self.config.force)
        self.tracker.finish_asset(asset.path)
        # In case the Zarr is empty:
        self.last_timestamp = maxdatetime(self.last_timestamp, asset.created)
        if asset.zarr in self.zarrs:
            self.zarrs[asset.zarr].asset_paths.append(asset.path)
        elif self.config.zarr_root is None:
            raise RuntimeError(
                f"Zarr encountered in Dandiset {self.dandiset_id} but"
                " Zarr backups not configured in config file"
            )
        else:
            zarr_dspath = self.config.zarr_root / asset.zarr
            zl = ZarrLink(
                zarr_dspath=zarr_dspath,
                timestamp=None,
                asset_paths=[asset.path],
            )
            # Claim the Zarr before awaiting anything, so that another asset
            # of the same Zarr does not start a second sync of it
            self.zarrs[asset.zarr] = zl
            if not AsyncDataset(zarr_dspath).ds.is_installed():
                # Bounded: all uninstalled Zarrs get here at once (#133)
                async with self.config.zarr_limit:
                    await self.assert_zarr_mirror_is_new(asset, zarr_dspath)
            self.nursery.start_soon(
                partial(
                    sync_zarr,
                    link=zl,
                    error_on_change=self.error_on_change,
                    embargo_status=self.embargo_status,
                ),
                asset,
                zarr_digest,
                zarr_dspath,
                self.manager.with_sublogger(f"Zarr {asset.zarr}"),
            )

    async def assert_zarr_mirror_is_new(
        self, asset: RemoteZarrAsset, zarr_dspath: Path
    ) -> None:
        url = await self.ds.get_repo_config(
            f"submodule.{asset.path}.url", file=".gitmodules"
        )
        if url is not None and PurePosixPath(url).name.removesuffix(".git") == (
            asset.zarr
        ):
            raise MirrorMissingError(
                f"Zarr {asset.zarr} is a submodule of Dandiset"
                f" {self.dandiset_id} at {asset.path} (url: {url}) but not"
                f" installed at {zarr_dspath}; clone it there rather than"
                " having it created anew"
            )

    async def get_annex_hash(self, filepath: Path) -> str:
        # OPT: do not bother checking or talking to annex --
        # shaves off about 20% of runtime on 000003, so let's just
        # not bother checking etc but judge from the resolved path to be
        # under (some) annex
        realpath = os.path.realpath(filepath)
        if os.path.islink(filepath) and ".git/annex/object" in realpath:
            return key2hash(os.path.basename(realpath))
        else:
            self.log.debug(
                "%s: Not under annex; calculating sha256 digest ourselves", filepath
            )
            return await self.asha256(filepath)

    async def ensure_addurl(self) -> None:
        assert self.nursery is not None
        async with self.addurl_lock:
            if self.addurl is None:
                env = os.environ.copy()
                if self.embargoed:
                    env["DATALAD_dandi_token"] = self.manager.token
                    opts = ["--raw-except=datalad"]
                else:
                    opts = ["--raw"]
                self.addurl = await open_git_annex(
                    "addurl",
                    "-c",
                    "annex.alwayscompact=false",
                    "--batch",
                    "--with-files",
                    "--jobs",
                    str(self.manager.config.jobs),
                    "--json",
                    "--json-error-messages",
                    "--json-progress",
                    *opts,
                    path=self.ds.pathobj,
                    env=env,
                )
                self.nursery.start_soon(self.feed_addurl)
                self.nursery.start_soon(self.read_addurl)

    async def feed_addurl(self) -> None:
        assert self.addurl is not None
        assert self.addurl.p.stdin is not None
        async with self.addurl.p.stdin:
            async with self.download_receiver:
                async for td in self.download_receiver:
                    if not self.in_progress:
                        # Lock dataset while there are any downloads in
                        # progress in order to prevent conflicts with `git rm`.
                        await self.ds.lock.acquire()
                    # A path must not be in flight twice: the first result
                    # would pop the entry and the second would then hit a
                    # bare `KeyError` in `pop_in_progress()`.
                    if td.blob.path in self.in_progress:
                        raise RuntimeError(
                            f"Dandiset {self.dandiset_id}: {td.blob.path} sent"
                            " for download while a download of it is already"
                            " in progress"
                        )
                    self.in_progress[td.blob.path] = td
                    td.blob.log.info("Downloading from %s", td.url)
                    await self.addurl.send(f"{td.url} {td.blob.path}\n")
                self.log.debug("Done feeding URLs to addurl")

    def pop_in_progress(self, path: str) -> ToDownload:
        val = self.in_progress.pop(path)
        if not self.in_progress:
            self.ds.lock.release()
        return val

    async def read_addurl(self) -> None:
        assert self.addurl is not None
        assert self.nursery is not None
        async for line in self.addurl:
            data = json.loads(line)
            if "byte-progress" in data:
                # Progress message
                self.log.info(
                    "%s: Downloaded %d / %s bytes (%s)",
                    data["action"]["file"],
                    data["byte-progress"],
                    data.get("total-size", "???"),
                    data.get("percent-progress", "??.??%"),
                )
            elif not data["success"]:
                msg = format_errors(data["error-messages"])
                self.log.error("%s: download failed:%s", data["file"], msg)
                self.pop_in_progress(data["file"])
                if "exited 123" in msg:
                    self.log.info(
                        "Will try `git add`ing %s manually later", data["file"]
                    )
                    self.need_add.append(data["file"])
                else:
                    self.report.failed += 1
            else:
                path = data["file"]
                key = data.get("key")
                self.log.info("%s: Finished downloading (key = %s)", path, key)
                self.report.downloaded += 1
                dl = self.pop_in_progress(path)
                self.tracker.finish_asset(dl.blob.path)
                self.nursery.start_soon(
                    self.check_unannexed_hash,
                    dl.blob,
                    name=f"check_unannexed_hash:{dl.blob.path}",
                )
        self.log.debug("Done reading from addurl")

    async def check_unannexed_hash(self, blob: BlobBackup) -> None:
        annex_hash = await self.asha256(self.repo / blob.path)
        if blob.sha256_digest != annex_hash:
            blob.log.error(
                "Hash mismatch!  Dandiarchive reports %s, local file has %s",
                blob.sha256_digest,
                annex_hash,
            )
            self.report.hash_mismatches += 1

    async def asha256(self, path: Path) -> str:
        self.log.debug("Starting to compute sha256 digest of %s", path)
        # Open, read and close within one worker thread call, so that a file
        # is open only while a thread is hashing it: opening it in one call and
        # reading it in others left it open while queued for a thread (#130).
        digest = await anyio.to_thread.run_sync(sha256_file, path)
        self.log.debug("Finished computing sha256 digest of %s", path)
        return digest


def sha256_file(path: Path) -> str:
    with open(path, "rb") as fp:
        return hashlib.file_digest(fp, "sha256").hexdigest()


async def run_downloader(
    dm: Downloader, aia: AsyncIterator[RemoteAsset | None]
) -> None:
    # `dm` must wrap the task group, not sit inside it: its `__aexit__`
    # force-closes `addurl`, and that has to happen after every task in the
    # group (including addurl's own feeder/reader) has finished/been
    # cancelled -- not right after merely *scheduling* `asset_loop` with
    # `start_soon`. Pulled out into its own function (rather than inlined in
    # `async_assets()`) so a test can exercise this exact nesting directly.
    async with dm:
        async with anyio.create_task_group() as nursery:
            dm.nursery = nursery
            nursery.start_soon(dm.asset_loop, aia)


async def git_add_manually(
    ds: AsyncDataset, paths: Iterable[str], log: PrefixedLogger
) -> int:
    """
    `git add` each of ``paths``, which `addurl` failed to add, and return how
    many of them failed again.  Pulled out of `async_assets()` so that a test
    can reach it without making `addurl` fail.
    """
    failed = 0
    for fpath in paths:
        log.info("Manually running `git add %s`", shlex.quote(fpath))
        try:
            # `--literal-pathspecs`: see `AsyncDataset.remove()`
            await ds.call_git("--literal-pathspecs", "add", "--", fpath)
        except subprocess.CalledProcessError:
            log.error("Manual `git add %s` failed", shlex.quote(fpath))
            failed += 1
    return failed


async def stage_recorded_assets(
    ds: AsyncDataset, tracker: AssetTracker, config: BackupConfig, log: PrefixedLogger
) -> None:
    """
    See that every asset recorded as backed up is in the index, staging those
    that are not; to be called before a commit, which is not to be made of a
    state that `.dandi/assets.json` misdescribes.

    git-annex reports a file added before it updates the index, and does not
    notice if that update then fails, which it does with `.git/index.lock`
    taken (#72).  The file is in the working tree all the same, so `git add`
    it, trying again while the index is locked.  Recorded assets with no file
    to stage are an error: the commit would list assets the backup lacks, and
    nothing would ever fetch them (#153).
    """

    def is_file(path: str) -> bool:
        # Not a directory: a Zarr's clone is `git submodule add`'s to stage,
        # along with its entry in `.gitmodules`
        p = ds.pathobj / path
        return p.is_symlink() or p.is_file()

    unstaged = tracker.get_unstaged(await ds.get_asset_files(), config)
    if not unstaged:
        return
    present = [p for p in unstaged if is_file(p)]
    if present:
        log.warning(
            "%s reported added by git-annex but not staged (index locked?);"
            " staging: %s",
            quantify(len(present), "asset"),
            abbreviate_paths(present),
        )
        await ds.stage(present)
        unstaged = tracker.get_unstaged(await ds.get_asset_files(), config)
    if unstaged:
        missing = [p for p in unstaged if not os.path.lexists(ds.pathobj / p)]
        if len(missing) == len(unstaged):
            where = "not in the working tree"
        elif not missing:
            where = "in the working tree"
        else:
            where = f"{len(missing)} of them not in the working tree"
        raise RuntimeError(
            f"{ds.path}: {quantify(len(unstaged), 'asset')} recorded in"
            f" .dandi/assets.json but not staged, and {where}; not committing:"
            f" {abbreviate_paths(unstaged)}"
        )


def abbreviate_paths(paths: list[str], limit: int = 3) -> str:
    """The first ``limit`` of ``paths``, quoted, and how many more there are"""
    s = ", ".join(map(shlex.quote, paths[:limit]))
    if len(paths) > limit:
        s += f" and {len(paths) - limit} more"
    return s


async def async_assets(
    dandiset: RemoteDandiset,
    ds: AsyncDataset,
    manager: Manager,
    tracker: AssetTracker,
    assets: list[RemoteAsset],
    error_on_change: bool = False,
) -> Report:
    if datalad.support.external_versions.external_versions["cmd:annex"] < "10.20220724":
        raise RuntimeError(
            "git-annex does not support annex.alwayscompact=false;"
            " v10.20220724 required"
        )
    done_flag = anyio.Event()
    total_report = Report()
    async with aclosing(aiterassets(dandiset, assets, done_flag)) as aia:
        while not done_flag.is_set():
            try:
                async with (
                    AsyncAnnex(ds.pathobj) as annex,
                    httpx.AsyncClient(headers={"User-Agent": USER_AGENT}) as s3client,
                ):
                    dm = Downloader(
                        dandiset_id=dandiset.identifier,
                        embargoed=dandiset.embargo_status is EmbargoStatus.EMBARGOED,
                        embargo_status=dandiset.embargo_status,
                        ds=ds,
                        manager=manager,
                        tracker=tracker,
                        s3client=s3client,
                        annex=annex,
                        error_on_change=error_on_change,
                    )
                    await run_downloader(dm, aia)
            finally:
                tracker.dump()

            await ds.add(".dandi/assets.json")

            dm.report.failed += await git_add_manually(ds, dm.need_add, manager.log)

            timestamp = dm.last_timestamp
            for zarr_id, zarrlink in dm.zarrs.items():
                # We've left the task group, so all of the Zarr tasks have
                # finished and set the timestamps in link
                ts = zarrlink.timestamp
                if ts is not None:
                    timestamp = maxdatetime(timestamp, ts)
                for asset_path in zarrlink.asset_paths:
                    if not (ds.pathobj / asset_path).exists():
                        if error_on_change:
                            raise UnexpectedChangeError(
                                f"Dandiset {dandiset.identifier}: Zarr asset"
                                f" added at {asset_path} but draft timestamp"
                                " was not updated on server"
                            )
                        manager.log.info("Zarr asset added at %s; cloning", asset_path)
                        dm.report.downloaded += 1
                        dm.report.added += 1
                        assert manager.config.zarr_root is not None
                        zarr_path = manager.config.zarr_root / zarr_id
                        if manager.config.zarr_gh_org is not None:
                            src = (
                                "https://github.com/"
                                f"{manager.config.zarr_gh_org}/{zarr_id}"
                            )
                        else:
                            src = str(zarr_path)
                        await anyio.to_thread.run_sync(
                            partial(clone, source=src, path=ds.pathobj / asset_path)
                        )
                        if manager.config.zarr_gh_org is not None:
                            await aruncmd(
                                "git",
                                *GIT_OPTIONS,
                                "remote",
                                "rename",
                                "origin",
                                "github",
                                cwd=ds.pathobj / asset_path,
                            )
                        await ds.add_submodule(
                            path=asset_path,
                            url=src,
                            datalad_id=await AsyncDataset(zarr_path).get_datalad_id(),
                        )
                        manager.log.debug("Finished cloning Zarr to %s", asset_path)
                    elif ts is not None:
                        manager.log.info(
                            "Zarr asset modified at %s; updating", asset_path
                        )
                        dm.report.downloaded += 1
                        dm.report.updated += 1
                        assert zarrlink.commit_hash is not None
                        await ds.update_submodule(
                            asset_path, commit_hash=zarrlink.commit_hash
                        )
                        manager.log.debug("Finished updating Zarr at %s", asset_path)

            if dandiset.version_id == "draft":
                if dm.report.registered or dm.report.downloaded:
                    manager.log.info(
                        "%s registered, %s downloaded for this version segment;"
                        " committing",
                        quantify(dm.report.registered, "asset"),
                        quantify(dm.report.downloaded, "asset"),
                    )
                    assert timestamp is not None
                    if done_flag.is_set():
                        ts = dandiset.version.modified
                    else:
                        ts = timestamp
                    await ds.set_assets_state(AssetsState(timestamp=ts))
                    manager.log.debug("Checking whether repository is dirty ...")
                    if await ds.is_dirty():
                        await stage_recorded_assets(
                            ds, tracker, manager.config, manager.log
                        )
                        manager.log.info("Committing changes")
                        # This commit has assets.json as just dumped, so it
                        # is the one to say what was dropped from it
                        await ds.commit(
                            message=dm.report.get_commit_message(
                                dropped=tracker.take_dropped()
                            ),
                            commit_date=timestamp,
                        )
                        manager.log.debug("Commit made")
                        manager.log.debug("Running `git gc`")
                        await ds.gc()
                        manager.log.debug("Finished running `git gc`")
                        total_report.commits += 1
                    else:
                        manager.log.debug("Repository is clean")
                else:
                    if done_flag.is_set():
                        await ds.set_assets_state(
                            AssetsState(timestamp=dandiset.version.modified)
                        )
                    manager.log.info(
                        "No assets downloaded for this version segment; not committing"
                    )
            else:
                await ds.set_assets_state(
                    AssetsState(timestamp=dandiset.version.created)
                )
            total_report.update(dm.report)
    return total_report


async def fetch_stable_assets(dandiset: RemoteDandiset) -> list[RemoteAsset] | None:
    """
    Fetch the full asset listing, then return `None` if the Dandiset's
    ``modified`` timestamp moved during the fetch (dandi-archive#2943:
    paginated listing has no snapshot guarantee) -- caller should skip syncing
    this run, like a quiescent-period miss.

    The timestamp is fetched afresh immediately before and after the listing,
    both times via the same endpoint, rather than compared against
    ``dandiset.version``: that was captured when the run started (possibly
    much earlier, and possibly via the ``/dandisets/`` list endpoint), so a
    change made before the listing began -- which cannot invalidate it --
    would otherwise be taken for one made during it.
    """
    draft = dandiset.version_id == "draft"
    # Published versions are immutable; no need to re-check them.
    before = await _draft_modified(dandiset) if draft else None
    last_ts: datetime | None = None
    assets: list[RemoteAsset] = []
    async for asset in dandiset.aget_assets():
        assert last_ts is None or last_ts <= asset.created, (
            f"Asset {asset.path} created at {asset.created} but"
            f" returned after an asset created at {last_ts}!"
        )
        last_ts = asset.created
        assets.append(asset)
    if draft:
        after = await _draft_modified(dandiset)
        if after != before:
            log.info(
                "Dandiset %s: modified timestamp changed from %s to %s while"
                " retrieving its asset listing (%s assets fetched); listing is"
                " no longer valid",
                dandiset.identifier,
                before,
                after,
                len(assets),
            )
            return None
    return assets


async def _draft_modified(dandiset: RemoteDandiset) -> datetime:
    current = await dandiset.aclient.get_dandiset(dandiset.identifier)
    modified: datetime = current.version.modified
    return modified


async def aiterassets(
    dandiset: RemoteDandiset, assets: list[RemoteAsset], done_flag: anyio.Event
) -> AsyncGenerator[RemoteAsset | None, None]:
    last_ts: datetime | None = None
    if dandiset.version_id == "draft":
        vs = [v async for v in dandiset.aget_versions(include_draft=False)]
        vs.sort(key=attrgetter("created"))
        versions = deque(vs)
    else:
        versions = deque()
    for asset in assets:
        if (
            versions
            and (last_ts is None or last_ts < versions[0].created)
            and asset.created >= versions[0].created
        ):
            log.info(
                "Dandiset %s: All assets up to creation of version %s found;"
                " will commit soon",
                dandiset.identifier,
                versions[0].identifier,
            )
            versions.popleft()
            yield None
        last_ts = asset.created
        yield asset
    log.info("Dandiset %s: Finished getting assets from API", dandiset.identifier)
    done_flag.set()
