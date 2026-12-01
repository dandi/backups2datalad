from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from difflib import unified_diff
import json
import os
from pathlib import Path
import random
import re
import shlex
import sys
import textwrap
from types import TracebackType
from typing import TYPE_CHECKING, Any

from dandi.consts import dandiset_metadata_file
from dandi.dandiset import Dandiset
from dandi.utils import yaml_dump, yaml_load
from datalad.support.json_py import dump
from humanize import naturalsize

from .config import BackupConfig
from .consts import MINIMUM_GIT_ANNEX_VERSION
from .logging import PrefixedLogger

if TYPE_CHECKING:
    from .adandi import RemoteAsset, RemoteDandiset
    from .adataset import AsyncDataset


@dataclass
class AssetTracker:
    #: The path to the .dandi/assets.json file that this instance manages
    filepath: Path
    #: Paths of the backup's asset files when the syncing started (those in
    #: its index: `AsyncDataset.get_asset_files()`), minus the paths for any
    #: assets downloaded during syncing
    local_assets: set[str]
    #: Metadata for assets currently being downloaded, as a mapping from asset
    #: paths to metadata
    in_progress: dict[str, dict] = field(init=False, default_factory=dict)
    #: Asset metadata from previous sync, plus metadata for any assets
    #: completely downloaded during the sync, as a mapping from asset paths to
    #: metadata
    asset_metadata: dict[str, dict]
    #: Paths of assets that are not being downloaded this run due to a lack of
    #: SHA256 digests
    future_assets: set[str] = field(init=False, default_factory=set)
    #: Paths of assets fetched from the remote server
    remote_assets: set[str] = field(init=False, default_factory=set)
    #: How many records `drop_orphans()` dropped that no commit message has
    #: accounted for yet (`take_dropped()`)
    dropped: int = field(init=False, default=0)

    @classmethod
    def from_dataset(cls, dspath: Path, local_assets: set[str]) -> AssetTracker:
        filepath = dspath / ".dandi" / "assets.json"
        asset_metadata: dict[str, dict] = {}
        try:
            with filepath.open() as fp:
                for md in json.load(fp):
                    if isinstance(md, str):
                        raise RuntimeError(f"Old assets.json format found in {dspath}")
                    else:
                        asset_metadata[md["path"].lstrip("/")] = md
        except FileNotFoundError:
            pass
        return cls(
            filepath=filepath, local_assets=local_assets, asset_metadata=asset_metadata
        )

    def register_asset(self, asset: RemoteAsset, force: str | None) -> str | None:
        # If the asset's metadata has changed (or if we should act like it's
        # changed) since the last sync, a diff is returned
        self.local_assets.discard(asset.path)
        adict = asset2dict(asset)
        self.in_progress[asset.path] = adict
        old_metadata = self.asset_metadata.get(asset.path)
        if old_metadata != adict:
            return (
                diff_metadata(old_metadata, adict)
                or "<metadata unequal but no diff generated>"
            )
        elif force == "assets-update":
            return "<Forced update via --force assets-update>"
        else:
            return None

    def register_asset_by_timestamp(
        self, asset: RemoteAsset, force: str | None
    ) -> bool:
        # Returns True if the asset's `modified` timestamp has changed (or if
        # we should act like it's changed) since the last sync
        self.local_assets.discard(asset.path)
        adict = asset2dict(asset)
        self.in_progress[asset.path] = adict
        return (
            adict["modified"] != self.asset_metadata.get(asset.path, {}).get("modified")
            or force == "assets-update"
        )

    def drop_orphans(self, config: BackupConfig) -> list[str]:
        """
        Remove, and return, the metadata of assets that have no file in the
        backup -- which a commit must not have recorded, but some did (#72,
        #153).  An asset still in the archive is then added again like a new
        one.  To be called before any asset is registered.
        """
        orphans = sorted(
            p
            for p in self.asset_metadata
            if p not in self.local_assets and config.match_asset(p)
        )
        for p in orphans:
            del self.asset_metadata[p]
        self.dropped += len(orphans)
        return orphans

    def take_dropped(self) -> int:
        """
        Return how many records `drop_orphans()` dropped, for the message of
        the commit that takes them out of assets.json -- the first one made
        after a `dump()` -- and 0 from then on
        """
        dropped, self.dropped = self.dropped, 0
        return dropped

    def get_unstaged(self, index: set[str], config: BackupConfig) -> list[str]:
        """
        Return the paths of the assets recorded as backed up that ``index``,
        the paths in the backup's index, lacks
        """
        return sorted(
            p for p in self.asset_metadata if p not in index and config.match_asset(p)
        )

    def forget_asset(self, asset_path: str) -> None:
        """
        Drop the record of an asset whose file is being removed from the
        backup in order to be replaced; `finish_asset()` records its successor
        """
        self.asset_metadata.pop(asset_path, None)

    def finish_asset(self, asset_path: str) -> None:
        self.asset_metadata[asset_path] = self.in_progress.pop(asset_path)

    def mark_future(self, asset: RemoteAsset) -> None:
        self.future_assets.add(asset.path)

    def get_deleted(self, config: BackupConfig) -> Iterator[str]:
        """
        Yields paths of deleted assets and removes their metadata from
        `asset_metadata`
        """
        for apath in self.local_assets:
            if config.match_asset(apath):
                self.asset_metadata.pop(apath, None)
                yield apath

    def prune_metadata(self) -> list[str]:
        pruned = []
        for path in list(self.asset_metadata):
            if path not in self.remote_assets:
                self.asset_metadata.pop(path)
                pruned.append(path)
        return pruned

    def dump(self) -> None:
        self.filepath.parent.mkdir(exist_ok=True, parents=True)
        dump([md for _, md in sorted(self.asset_metadata.items())], self.filepath)

    @property
    def future_qty(self) -> int:
        return len(self.future_assets)


def custom_commit_env(dt: datetime | None) -> dict[str, str]:
    env = os.environ.copy()
    if dt is not None:
        env["GIT_AUTHOR_NAME"] = "DANDI User"
        env["GIT_AUTHOR_EMAIL"] = "info@dandiarchive.org"
        env["GIT_AUTHOR_DATE"] = str(dt)
    return env


def is_interactive() -> bool:
    """Return True if all in/outs are tty"""
    return sys.stdin.isatty() and sys.stdout.isatty() and sys.stderr.isatty()


def pdb_excepthook(
    exc_type: type[BaseException], exc_value: BaseException, tb: TracebackType | None
) -> None:
    import traceback

    traceback.print_exception(exc_type, exc_value, tb)
    print()
    if is_interactive():
        import pdb

        pdb.post_mortem(tb)


def asset2dict(asset: RemoteAsset) -> dict[str, Any]:
    return asset.json_dict()


def assets_eq(remote_assets: list[RemoteAsset], local_assets: list[dict]) -> bool:
    return {a.identifier: asset2dict(a) for a in remote_assets} == {
        a["asset_id"]: a for a in local_assets
    }


async def update_dandiset_metadata(
    dandiset: RemoteDandiset, ds: AsyncDataset, log: PrefixedLogger
) -> None:
    log.info("Updating metadata file")
    metadata_path = ds.pathobj / dandiset_metadata_file

    # Get the new metadata from API
    new_metadata = await dandiset.aget_raw_metadata()

    # Check if metadata semantically changed
    if metadata_path.exists():
        with metadata_path.open() as f:
            old_metadata = yaml_load(f, typ="safe")

        # Compare the actual data dictionaries, not the formatting
        if old_metadata == new_metadata:
            log.debug("Metadata unchanged; skipping update of %r", str(metadata_path))
            return

    # Only update if metadata differs or file doesn't exist
    metadata_path.unlink(missing_ok=True)
    Dandiset(ds.pathobj, allow_empty=True).update_metadata(new_metadata)
    await ds.add(dandiset_metadata_file)


def quiescence_wait(
    modified: datetime, period: float, now: datetime | None = None
) -> float:
    """
    Return the number of seconds that still have to elapse before a resource
    last changed at ``modified`` will have been left alone for ``period``
    seconds.  A non-positive result means the resource is already quiescent.

    Note that ``modified`` comes from the DANDI server while ``now`` defaults
    to the local clock, so a local clock lagging behind the server's inflates
    the wait; that errs on the side of skipping, which is what we want.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    return period - (now - modified).total_seconds()


#: How many outdated mirrors `describe_superdataset()` names
MAX_OUTDATED_NAMED = 3


def describe_superdataset(
    mirrored: int,
    on_archive: int,
    size: int,
    archive_size: int,
    outdated: Sequence[tuple[str, int]] = (),
    outdated_embargoed: int = 0,
) -> str:
    """
    The GitHub description of the superdataset: how many of the Dandisets on
    the archive are mirrored, how much data those mirrors hold next to the
    archive's own total, and -- as what explains a shortfall -- which mirrors
    are behind the archive and by how much.

    ``outdated`` gives the mirrors of public Dandisets that are behind, as
    pairs of Dandiset ID & bytes by which the archive's draft is larger than
    the mirror (its net growth since, not all that the mirror is missing).
    ``outdated_embargoed`` counts those of embargoed Dandisets, which are
    neither named nor sized, as this description is public.

    The two sizes are not computed alike: a mirror counts the files in its
    draft (each Dandiset separately), while the archive counts every distinct
    blob and Zarr in any version.  They agree only roughly even when every
    mirror is current.
    """
    if mirrored == on_archive:
        count = quantify(on_archive, "Dandiset")
    else:
        count = f"{mirrored} of {quantify(on_archive, 'Dandiset')} mirrored"
    sizes = f"{naturalsize(size)} of the archive's {naturalsize(archive_size)}"
    if n_outdated := len(outdated) + outdated_embargoed:
        behind = sum(lag for _, lag in outdated)
        behind_str = f", {naturalsize(behind)} behind" if behind else ""
        if n_outdated == 1 and outdated:
            sizes += f"; {outdated[0][0]} outdated{behind_str}"
        else:
            sizes += f"; {quantify(n_outdated, 'mirror')} outdated{behind_str}"
            if outdated:
                # Name the mirrors furthest behind, as those are what to look
                # into
                worst = sorted(outdated, key=lambda o: (-o[1], o[0]))
                named = worst[:MAX_OUTDATED_NAMED]
                ids = ", ".join(did for did, _ in named)
                if n_outdated > len(named):
                    # More public ones, or embargoed ones
                    ids += ", ..."
                sizes += f": {ids}"
    return (
        f"{count} ({sizes})."
        "  DataLad super-dataset of all Dandisets from https://github.com/dandisets"
    )


#: How many failed Dandisets `describe_failed_dandisets()` names
MAX_FAILED_NAMED = 10


def describe_failed_dandisets(
    failed: Iterable[str], logfile: Path | None = None
) -> str:
    """
    The error with which ``update-from-backup`` ends when backing up some
    Dandisets failed: how many, and -- so that what to look into is in the
    error itself rather than buried in the log -- which, up to
    `MAX_FAILED_NAMED` of them.  When there are more, it gives a command that
    lists them all from ``logfile`` (the run's log), relying on `pool_amap()`
    logging each failure as ``Job failed on input <Dandiset 000123/draft>:``.
    """
    ids = sorted(failed)
    named = ids[:MAX_FAILED_NAMED]
    msg = f"Backups for {quantify(len(ids), 'Dandiset')} failed: {', '.join(named)}"
    if len(ids) > len(named):
        msg += f", ... ({len(ids) - len(named)} more)"
        if logfile is not None:
            cmd = shlex.join(
                [
                    "sed",
                    "-nE",
                    r"/Job failed/s,.*Dandiset ([0-9]{6})/.*,\1,gp",
                    str(logfile),
                ]
            )
            msg += f"\nList them all with: {cmd}"
        else:
            msg += "; see the 'Job failed' lines in the log for the rest"
    return msg


def describe_dropped(qty: int) -> str:
    """The part of a commit message for records `drop_orphans()` dropped"""
    return (
        f"{quantify(qty, 'asset')} recorded without files dropped from"
        " .dandi/assets.json"
    )


def quantify(qty: int, singular: str, plural: str | None = None) -> str:
    if qty == 1:
        return f"{qty} {singular}"
    elif plural is None:
        return f"{qty} {singular}s"
    else:
        return f"{qty} {plural}"


def key2hash(key: str) -> str:
    return key.split("-")[-1].partition(".")[0]


#: A git-annex key, as `pointer_key()` tells one: a backend, fields such as
#: ``-s<size>``, then ``--`` and the name
ANNEX_KEY_RGX = re.compile(r"[A-Z0-9]+(?:-[a-zA-Z][0-9]+)*--.*", flags=re.DOTALL)


def pointer_key(content: bytes) -> str | None:
    """
    The key linked to by a blob with content ``content``, if git-annex would
    take the blob for an annexed file, or else `None`.  That is, as with
    git-annex 10.20260901: a single line (with or without a final newline,
    and a trailing CR dropped) containing ``/annex/objects/`` and ending in a
    key -- a pointer file (``/annex/objects/<key>``, i.e. an unlocked file),
    or a symlink's target.
    """
    line, _, rest = content.partition(b"\n")
    line = line.removesuffix(b"\r")
    if rest or b"/annex/objects/" not in line:
        return None
    key = line.rpartition(b"/")[2].decode("utf-8", "surrogateescape")
    return key if ANNEX_KEY_RGX.fullmatch(key) else None


def format_errors(messages: list[str]) -> str:
    if not messages:
        return " <no error message>"
    elif len(messages) == 1:
        return " " + messages[0]
    else:
        return "\n\n" + textwrap.indent("".join(messages), " " * 4) + "\n"


def exp_wait(
    base: float = 1.25,
    multiplier: float = 1,
    attempts: int | None = None,
    jitter: float = 0.1,
) -> Iterator[float]:
    """
    Returns a generator of values usable as `sleep()` times when retrying
    something with exponential backoff.

    :param float base:
    :param float multiplier: value to multiply values by after exponentiation
    :param Optional[int] attempts: how many values to yield; set to `None` to
        yield forever
    :param Optional[float] jitter: add +1 of that jitter ratio for the time
        randomly so that wait track is unique.
    :rtype: Iterator[float]
    """
    n = 0
    while attempts is None or n < attempts:
        yield (base**n * multiplier) * (1 + (random.random() - 0.5) * jitter)
        n += 1


def maxdatetime(state: datetime | None, candidate: datetime) -> datetime:
    if state is None or state < candidate:
        return candidate
    else:
        return state


def is_meta_file(path: str, dandiset: bool = False) -> bool:
    root = path.split("/")[0]
    if dandiset and root == dandiset_metadata_file:
        return True
    return root in (".dandi", ".datalad", ".git", ".gitattributes", ".gitmodules")


def diff_metadata(old: Any, new: Any) -> str:
    old_yaml = yaml_dump(old)
    new_yaml = yaml_dump(new)
    return "".join(
        unified_diff(
            old_yaml.splitlines(True),
            new_yaml.splitlines(True),
            fromfile="old-metadata",
            tofile="new-metadata",
        )
    )


class UnexpectedChangeError(Exception):
    pass


class MirrorMissingError(RuntimeError):
    """A mirror to be created exists already but is not installed locally"""


def check_git_annex_version() -> None:
    # Call this function at the start of subcommand functions rather than in
    # `main()` so that it doesn't run if a user does `backups2datalad
    # subcommand --help`
    from datalad.support.external_versions import external_versions

    gaversion = external_versions["cmd:annex"]
    if gaversion is None:
        raise RuntimeError("git-annex not installed")
    elif gaversion < MINIMUM_GIT_ANNEX_VERSION:
        raise RuntimeError(
            f"git-annex {MINIMUM_GIT_ANNEX_VERSION} or later required, but"
            f" version {gaversion} found"
        )
