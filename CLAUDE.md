# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

backups2datalad is a Python tool for mirroring Dandisets (datasets from the DANDI neuroscience data archive) and their Zarr files as git-annex repositories. It works with the DANDI API to fetch metadata and data, creating local mirrors that can be pushed to GitHub organizations.

The tool handles both public and embargoed Dandisets. Embargoed Dandisets are mirrored as private GitHub repositories, which are automatically converted to public when they are unembargoed.

## Development Environment Setup

### Prerequisites

- Python 3.11+
- git-annex version 10.20240430 or newer
- DANDI API token (set as environment variable `DANDI_API_KEY`)
- For pushing to GitHub, a GitHub access token via one of:
  - `GITHUB_TOKEN` environment variable (preferred)
  - `hub.oauthtoken` key in `~/.gitconfig` (fallback)

### Installation

```bash
# Install in development mode
pip install -e .
```

## Common Commands

### Running Tests

```bash
# Run all tests
tox

# Run specific test environment
tox -e lint        # Run linting checks
tox -e typing      # Run type checking
tox -e py3         # Run Python tests

# Run a specific test file
pytest test/test_core.py

# Run a specific test
pytest test/test_core.py::test_1
```

Before committing code, make sure that typing check passes.

### Linting and Type Checking

```bash
# Run linting checks
flake8 src test

# Run type checking
mypy src test
```

## Architecture Overview

backups2datalad is structured around these key components:

1. **Command Line Interface**: Implemented using `asyncclick` for async operations, defined in `__main__.py`.

2. **Configuration**: `BackupConfig` class in `config.py` handles loading and validation of configuration settings from YAML files.

3. **Core Components**:
   - `DandiDatasetter` in `datasetter.py`: Main class for mirroring operations
   - `AsyncDandiClient` in `adandi.py`: Async client for interacting with DANDI API
   - `AsyncDataset` in `adataset.py`: Wrapper around DataLad Dataset for async operations
   - `Syncer` in `syncer.py`: Handles synchronization of assets

4. **Manager and GitHub Integration**: `Manager` class with GitHub API integration for pushing repositories.

5. **Zarr Support**: Special handling for Zarr files, with checksumming and specialized mirroring.

## Embargo Handling

The system supports working with both public and embargoed Dandisets:

1. **Embargoed Dandisets**:
   - Stored in git-annex with embargo status tracked in `.datalad/config`
   - When pushed to GitHub, they are created as private repositories
   - Special handling for authentication when accessing embargoed Dandisets

2. **Unembargoed Dandisets**:
   - When a Dandiset is unembargoed, the system updates its status
   - GitHub repositories are converted from private to public
   - S3 URLs for assets are registered with git-annex

3. **Status Tracking**:
   - The embargo status of a Dandiset is tracked and synchronized between the remote server and local backup
   - GitHub repository access status (private/public) is stored in the superdataset's `.gitmodules` file

### Zarr Embargo Handling ("Zarrbargo")

Zarr files within embargoed Dandisets receive special handling to maintain privacy:

1. **Embargo Propagation**:
   - When a Zarr file is backed up from an embargoed Dandiset, the parent Dandiset's embargo status is propagated to the Zarr repository
   - Implementation: `DandiDatasetter.backup_zarr()` in `datasetter.py` fetches parent embargo status and passes it to `sync_zarr()`
   - The Zarr dataset's embargo status is set in `.datalad/config` via `AsyncDataset.set_embargo_status()`

2. **GitHub Privacy Settings**:
   - If `zarr_gh_org` is configured, Zarr repositories are created on GitHub with privacy matching their embargo status
   - Embargoed Zarrs → private GitHub repositories
   - Public Zarrs → public GitHub repositories
   - Implementation: `sync_zarr()` in `zarr.py` creates GitHub siblings with appropriate privacy

3. **Metadata in `.gitmodules`**:
   - The superdataset's `.gitmodules` file tracks the privacy status of each Zarr submodule
   - Custom attribute: `submodule.<path>.github-access-status` set to either "private" or "public"
   - This metadata is set when the Zarr is added as a submodule in `DandiDatasetter.backup_zarr()`
   - Purpose: Provides a declarative record of expected GitHub repository privacy state

4. **Unembargo Transition**:
   - When a Dandiset transitions from embargoed to open, all associated Zarr repositories are updated
   - Implementation: `Syncer.update_embargo_status()` in `syncer.py` triggers `update_zarr_repos_privacy()` after making the main Dandiset public
   - Process:
     1. Identifies Zarr submodules by scanning `.gitmodules` for paths ending in `.zarr` or `.ngff`
     2. Updates each Zarr's GitHub repository to public via GitHub API
     3. Updates `.gitmodules` to set `github-access-status=public` for all Zarr submodules
     4. Commits the `.gitmodules` changes
   - Error handling: Individual GitHub API failures are logged but don't block other Zarrs from being updated

5. **Identification of Zarr Submodules**:
   - Current approach: Path-based detection using file extensions (`.zarr`, `.ngff`)
   - Implementation: `Syncer.update_zarr_repos_privacy()` in `syncer.py`
   - Limitation: May not catch Zarr files with non-standard naming conventions

6. **Configuration Requirements**:
   - Both `gh_org` (for Dandisets) and `zarr_gh_org` (for Zarrs) must be configured for privacy updates to occur
   - If either is missing, Zarr privacy updates are skipped gracefully

### Key Implementation Components

- `DandiDatasetter.backup_zarr()` in `datasetter.py` - Embargo status propagation to Zarr sync and setting `github-access-status` in `.gitmodules`
- `Syncer.update_embargo_status()` in `syncer.py` - Triggering Zarr updates during unembargo
- `Syncer.update_zarr_repos_privacy()` in `syncer.py` - Batch updating Zarr repository privacy
- `sync_zarr()` in `zarr.py` - Creating Zarr repos with embargo-aware privacy

## Git vs. git-annex Content Policy

Dandiset mirrors get their `.gitattributes` from the `cfg_dandiset` DataLad
procedure in `src/backups2datalad/procedures/cfg_dandiset.py` (a fixed-up
replacement for DataLad's `cfg_text2git`, which put *all* text files into Git
regardless of size):

- Text files up to `BACKUPS2DATALAD_TEXT_SIZE_LIMIT` (default `10MiB`) go into
  Git; binary files and anything above the limit go to git-annex.  This holds
  for the metadata we maintain (`dandiset.yaml`, `.dandi/`) as well -- there
  are no exceptions to the rule.
- The rule is written as a block delimited by `### BEGIN dandiset default
  policy (backups2datalad)` / `### END ...` markers; only that block is
  managed, and rules after it override the policy.
- `annex.dotfiles=true` is set alongside it (`ensure_dotfiles()`, recorded via
  `git annex config` in the `git-annex` branch).  It is load-bearing: git-annex
  otherwise adds dotfiles and dot-directory content to Git regardless of
  `annex.largefiles`, so `.dandi/assets.json` would never be annexed.  No
  `.gitattributes` rule can override that -- 000026 has carried such a
  workaround since 2022 and its 67 MiB `assets.json` is still in Git.

Key points:

- The module is stdlib-only: DataLad runs it as a plain script, and
  `AsyncDataset` imports `apply_policy()` from it.
- `AsyncDataset.ensure_installed()` passes `-c dandiset` (plus
  `datalad.locations.extra-procedures`) to `datalad create`, and reapplies the
  policy via `AsyncDataset.ensure_dandiset_policy()` on already-existing
  datasets, so mirrors made under the old policy are migrated on the next
  backup run.  Dating the commits is the caller's job (the procedure just
  commits with the ambient `GIT_*` environment): `ensure_installed()` passes
  `custom_commit_env(commit_date)` down to `datalad create`, and
  `ensure_dandiset_policy()` dates the migration commit the same as the
  then-current HEAD so that a mirror's timeline does not jump into the
  present.  Zarr datasets pass `cfg_proc=None` and are not affected.
- `Syncer`/`asyncer.py` uses the same limit (`size_limit_bytes()`) when
  deciding whether to register an asset with git-annex instead of downloading
  it into Git.

## Main Workflow

1. Configuration is loaded from a YAML file
2. DANDI API client is initialized with an API token
3. The mirroring command (e.g., `update-from-backup`) is executed, which:
   - Fetches Dandiset metadata from the DANDI API
   - Creates or updates local git-annex repositories
   - Sets appropriate embargo status for each Dandiset
   - Synchronizes assets between DANDI and local repositories
   - Optionally pushes changes to GitHub organizations (with appropriate privacy settings)
   - Creates tags for published versions

## Quiescent Period

A Dandiset that was modified on the server a moment ago is likely still being
changed -- a mass upload or delete of assets is in flight -- and mirroring it
mid-flight makes the asset listing we paginate through disagree with the assets
we later query (see issue #119, where 1059 assets vanished between the listing
and the `assets.json` comparison, tripping `UnexpectedChangeError`).

`DandiDatasetter.update_dandiset()` therefore skips any Dandiset whose
`version.modified` is fewer than `BackupConfig.quiescent_period` seconds in the
past, before the local dataset is even created; the next run picks it up.

- Default: `DEFAULT_QUIESCENT_PERIOD` (30 s) in `consts.py`.
- Settable per-run via `--quiescent-period SECONDS` on `update-from-backup`, or
  via `quiescent_period` in the config file.  `0` disables the check.
- The arithmetic lives in `util.quiescence_wait()`, which returns how many more
  seconds must elapse (non-positive means quiescent).  A `modified` in the
  future -- a local clock lagging the server's -- lengthens the wait, erring
  towards skipping.
- The config field uses `default_factory` so that the constant is read at
  instantiation time; `test/conftest.py`'s autouse `no_quiescent_period` fixture
  patches it to `0` for the suite, since sample Dandisets are created and backed
  up within seconds of each other.  Tests exercising the gate itself
  (`test/test_quiescence.py`) pass `quiescent_period` explicitly.

## Dirty Mirrors

A mirror left uncommitted by an interrupted run used to be able to hide
itself.  `AsyncDataset.set_assets_state()` writes `.dandi/assets-state.json`
and stages it before the commit that seals it, and in the "listing consumed"
branch it writes the server's `version.modified` verbatim (`asyncer.py`).  A
run cut short between there and `sync_dataset()`'s final commit therefore left
a working-tree state file claiming a backup that was never committed --
alongside the staged deletions from `prune_deleted()` and a staged
`dandiset.yaml`.  `update_dandiset()` read that file, concluded the backup was
current, skipped `sync_dataset()`, and with it the only dirtiness check there
is; the Dandiset then went unmentioned in every subsequent run's log and never
failed one, so no one was told (see 000571, which sat this way from
2026-09-10).  The window that produces this state is also the only one in
which the state file already holds `version.modified`, so the failure reliably
conceals itself.

`update_dandiset()` now gates on `AsyncDataset.get_backup_state()`, which is
the **older** of the states recorded in the working tree and in `HEAD` (`None`
-- sync, do not skip -- if either is missing).  An uncommitted bump therefore
cannot make a mirror look current: the gate sees the committed timestamp, the
Dandiset looks stale, `sync_dataset()` runs, and the `is_dirty()` there reports
it with `describe_dirt()`.

Deliberately, no dirtiness check runs on the skip path: `git status` is ~70 ms
warm on a 50k-file mirror (far worse cold) and even `git diff --cached` is
~8 ms, neither of which is worth paying for ~1400 mirrors every run.
`get_backup_state()` costs one `git cat-file` (~2 ms); the working-tree read is
a plain file read.

What this deliberately does *not* catch: staged or unstaged junk on a mirror
whose recorded state is current on both sides, since nothing then makes it look
stale.  A sync cut short during the asset loop does leave the mirror looking
stale, as the state is written after it.  One that fails later need not:
`async_assets()` commits the state -- the `modified` the run began with --
along with the last assets it registered or downloaded, and only then come
`commit()`'s "still dirty" check, `Report.check()` (assets that failed to
download or register), `prune_deleted()` and `dump_asset_metadata()`.  Files
git-annex left untracked (#72), an asset that failed, deletions staged before
a garbage error (#153), and that error itself are reported once, by the run
that hit them, and then sit on a mirror that looks current until the
Dandiset is next modified -- so a failed asset is not retried till then, or
`--mode force`.  (If that run registered and downloaded nothing, the state
file is left staged instead, and every later run refuses the dirty mirror
until `git reset --hard`.)  And `--mode verify` of a mirror that looks
current blames the server for an asset that failed -- "changed/added but
draft timestamp was not updated" -- as assets.json does not have it.  Not
writing the state until the sync is complete would close all of that.  For
the rest there is
`tools/find-INVISIBLE-changed.sh` on drogon, a fleet-wide sweep
(`git diff-index --cached --quiet HEAD` per mirror, ~12 s for all of them).

Two notes for anyone extending this:

- Comparing the state timestamp against `get_last_commit_date()` instead is
  tempting -- commit author dates are DANDI timestamps (`custom_commit_env()`)
  and `sync_dataset()`'s final commit is dated `version.modified` -- but `git`
  stores commit dates in whole seconds while the state file carries
  microseconds, so that comparison needs a sub-second tolerance or it flags
  every mirror.  Reading the blob from `HEAD` avoids the question.
- Once a mirror is in this state, a full sync would also hit
  `dump_asset_metadata()`'s garbage-collection error: `prune_deleted()` removed
  the files without rewriting `assets.json`, so their metadata is left with
  neither a local file nor a server asset and `prune_metadata()` reports it.
  That error has no threshold -- one entry raises unless `gc_assets` is set --
  and, unlike ordinary deletions (which `get_deleted()` handles by popping the
  metadata first), it means the two records disagree.

## Dirty Zarrs

`sync_zarr()` refuses a Zarr mirror that is dirty on the way in.  `--zarr-dirty`
(on `update-from-backup` and `backup-zarrs`, or `zarr_dirty` in the config file)
chooses what happens instead:

- `error` (default) — unchanged behaviour: fail that Zarr with
  `describe_dirt()`.
- `reset+clean` — log a WARNING with the dirt, run `git reset --hard` and
  `git clean -dfx`, and carry on.

The scope is the Zarrs of the Dandisets being backed up: `sync_zarr()` is
reached through a Dandiset's own asset listing, so naming Dandisets on the
command line is what narrows it (`update-from-backup --zarr-dirty=reset+clean
001412`).  No Zarr outside those Dandisets is touched.

Four properties to preserve when touching this:

- **"Fail that Zarr" is not what failing a Zarr does.**  `sync_zarr()` is
  `start_soon`'d into a task group (`asyncer.py`), so one `RuntimeError` cancels
  the other in-flight Zarr syncs (up to `ZARR_LIMIT`), propagates out through
  `sync_dataset()`, and fails the whole Dandiset and the run.  The cancelled
  siblings are left dirty, so **each aborted run manufactures up to
  `ZARR_LIMIT` newly dirty mirrors**.  The practical consequence: if dirt is
  the only thing aborting the run, `reset+clean` converges -- each run heals
  every dirty Zarr it reaches and dirties at most ten on the way out, so the
  backlog shrinks run over run -- but a single Zarr that cannot be reset blocks
  its Dandiset indefinitely, because nothing skips it.
- **This does not relax the Dandiset mirror's own dirtiness gate.**  That one is
  in `sync_dataset()` (see "Dirty Mirrors" above) and is reached *before* any
  Zarr, so a Dandiset whose own mirror is dirty fails identically with or
  without this option.
- **The remedy does not always converge, and the code must not assume it
  does.**  `git clean` leaves an active submodule and an untracked nested git
  repository alone, and the `-ff` that would remove the latter is deliberately
  never passed.  `reset_hard_clean(check_clean=True)` therefore re-checks and
  errors naming what is left, rather than passing silently.  (Neither case is
  expected in a Zarr mirror, which has no submodules and is never cloned into;
  the re-check is cheap insurance, not a prediction.)
- **`--mode verify` never discards.**  Verify exists to report local
  divergence, so discarding first would answer the question it was asked to
  ask.  The gate is `config.mode`, deliberately not the `error_on_change` flag,
  which verify passes down only when it *also* finds the timestamp unchanged --
  gating on that would still discard when verifying a Dandiset that had changed.

Each reset logs one WARNING led by `ZARR-RESET:` so that a run over tens of
thousands of Zarrs can be audited with `grep -c 'ZARR-RESET:'`.  What made the
mirror dirty is deliberately *not* listed: there can be thousands of paths, and
limiting that sensibly buys nothing the count does not already give.  The
startup banner avoids the token so it does not inflate the count.

`git reset --hard` and `git clean -dfx` do not touch `.git/annex`, so annexed
content survives as (possibly unreferenced) objects and is not re-downloaded;
what a reset costs is the wall clock of re-registering keys, not bytes.  What is
genuinely lost is uncommitted work, irrecoverably -- there is no evidence kept
today.

## Zarr Timestamp Mode

In `--zarr-mode timestamp` (the default), `.dandi/s3sync.json`'s
`last_modified` is a watermark.  `needs_sync()` lists the Zarr and asks for a
sync if an entry is missing locally, is newer than the watermark, or is gone
from S3.  The sync then skips entries older than the watermark as "not
modified since last backup".  An S3 listing is paginated, not a snapshot: a
Zarr written to while we list it can have an entry missed behind the cursor
while newer ones are seen, so the watermark ends up past it.  Hence (000108,
001246, 001769; #66, #90):

- The sync skips an old entry only if the backup has it (`in_backup`).  It
  used to skip it regardless, so a missing entry was never added back:
  `needs_sync()` asked for a sync, the sync skipped the entry, and every
  `--mode verify` run raised.
- In verify, an entry missing locally that is not newer than the watermark is
  reported by `check_backup_complete()` as an incomplete backup, with the
  repair (`update-from-backup --mode force <id>`), not as a server change.
  Verify reports it and does not repair it, like any divergence.
- An entry *overwritten* behind the cursor is present locally, so nothing
  above catches it, and with the watermark past its new `LastModified` it
  stays stale.  The race the sync can see is one with an ingest that
  completes meanwhile: the Zarr asset's `modified` moved since the
  Dandiset's asset listing (`changed_during_sync`).  Unless the server's
  checksum then confirms the result, the previous watermark is written back,
  so the next visit re-examines whatever changed since.  A sync that
  overlaps an upload still in flight sees no such change (dandi-archive
  clears the checksum for the whole upload and bumps `modified` only at
  ingest), so the watermark still advances there: a watermark capped at the
  listing's start, less a margin, would close that, and a verify comparing
  content rather than timestamps would find mirrors already left stale.  A
  Zarr whose server checksum is wrong for good is, once held, synced again on
  every visit and fails after `MAX_ZARR_SYNCS` passes -- failing its Dandiset
  on every run until the archive re-ingests it, where it used to warn once.
  And should the archive move the Zarr asset's `modified` but not the
  Dandiset's, the next `--mode verify` blames an entry newer than the held
  watermark, though it is backed up.
- The stored `.dandi/zarr-checksum` is computed from the server listing, not
  from the local files, so it cannot reveal a missing entry by itself.

## Per-Asset Fan-Out

`Downloader.asset_loop()` is handed the whole asset listing at once
(`fetch_stable_assets()`) and starts a task per asset straight away -- some
36k for 001412.  Whatever such a task holds before it reaches something bounded
(the worker-thread pool, a lock, `zarr_limit`, httpx's connection pool) is held
that many times over, and file descriptors run out (`EMFILE`):

- #130: `asha256()` kept a file open while queued for a worker thread; it now
  opens, hashes and closes it within one thread call.
- #133: each uninstalled Zarr runs a `git config` to look itself up in
  `.gitmodules` (`Downloader.assert_zarr_mirror_is_new()`); `process_zarr()`
  now does so under `zarr_limit`.

Per-asset work that needs a subprocess or an open file has to happen behind
such a bound.

## Index Writes During a Dandiset Sync

While a Dandiset syncs, git-annex's batch processes (`fromkey`, `addurl
--with-files`) stage the files they create themselves: they queue them and
run `git update-index` when the queue fills (`annex.queuesize`, 10240 by
default), on an addition made more than five minutes after the previous one
(the limit is on how long the queue went unchanged, not on its age), and when
they exit, concurrently with whatever Git commands we run.  If
`.git/index.lock` is taken at that moment, the whole queued batch is left
unstaged (Git's `fatal: Unable to create '.../index.lock'` goes to stderr),
yet git-annex has already reported success for each file and still exits 0,
so nothing we parse notices (#72).  A process that pauses for over five
minutes between two additions can thus lose what it queued before the pause,
and that addition, and stage the rest.  (A process without `--jobs`, as
`fromkey`, whose first addition comes over five minutes after it started
flushes, and can lose, that one alone.)  In git-annex's source (read in
10.20261113; the time limit is there since 8.20211231):

- `Command/FromKey.hs` (`perform`) and `Command/Add.hs` (`addFile`, by way of
  the `addSmall` that `Command/AddUrl.hs` calls for a file not for the annex)
  report success once `Annex.Queue.addUpdateIndex` has *queued* the index
  update (`Annex/Link.hs`: `addAnnexLink`, `stageSymlink`).
- `Git/Queue.hs`: `defaultLimit = 10240`, `defaultTimelimit = 60 * 5`, and
  `updateQueue`, which flushes the queue with the new action in it `if now -
  (_lastchanged q) > _timelimit q`, and otherwise sets `_lastchanged` to now.
- `Git/UpdateIndex.hs` (`withUpdateIndex`) runs `git update-index -z
  --index-info` and discards its exit status (`void $ checkSuccessProcess`),
  after which `Git.Queue.flush` returns an empty queue.
- `Annex/Queue.hs` (`flush'`) takes a lock file (`.git/annex/gitqueue.lck`)
  for the flush of a full queue and the one at exit, so those do not lose to
  one another.  The flush on the time limit is not among them:
  `Git.Queue.updateQueue` calls `Git.Queue.flush` itself.  So a timed flush
  can lose to, or defeat, any other flush: another process's, or another
  worker's of the same `addurl --jobs`, each of which has its own queue
  (`Annex/Concurrent.hs`).  `addurl --batch --with-files --jobs 5` alone in
  a repository, given 20 files, a 305 s pause and 20 more, left 23 of the 40
  untracked (10 `index.lock` errors, exit 0); with `--jobs 1`, none.

Our `git rm` (`AsyncDataset.remove()`) is retried when it finds the lock taken
(`_retry_on_git_lock()`); git-annex's flush is not.  So any Git command of
ours that takes the lock during the asset loop -- even one that ends up
writing nothing -- can cost git-annex a batch of files:

- `Downloader.process_blob()` runs `git rm` only for a file whose content is
  being replaced, never for a new one.  It used to run one per new file, each
  taking the lock and reading the whole index (~0.2 s at 177k entries) with
  nothing to remove: 000571's 177k new files took 15.5 h of it (#62), and the
  run ended "still dirty after committing".  This narrows the window rather
  than closing it: replaced files still take the lock, and `fromkey` and
  `addurl` take it themselves.

The files such a lost batch leaves behind are untracked, but their metadata
is in `.dandi/assets.json` already -- `finish_asset()` runs on git-annex's
report of success -- and is committed along with the files that did make it,
before `commit()` raises "still dirty after committing" (with nothing staged
at all, `git commit` itself fails).  The untracked files are good: `git
annex add` and commit them rather than clean them away.

## Assets Recorded but Not in the Backup

`.dandi/assets.json` can list a blob whose file the mirror lacks:

- git-annex reported it added and then failed to stage it (above), and the
  untracked file was cleaned away;
- an earlier run's `asset_filter` left it out (`process_blob()` records the
  metadata of an asset it skips);
- `git annex fromkey` failed, which used to be logged and the asset recorded
  regardless.  Now `AsyncAnnex.from_key()` returns git-annex's verdict and
  `process_blob()` counts a failure as `Report.failed`, without
  `finish_asset()`.  (`sync_zarr()` ignores the verdict still; a Zarr entry
  missing locally is found by `needs_sync()`.)
- a file was being replaced and its new version failed to be added (`fromkey`
  or the download): the old file is `git rm`ed by then, and the old metadata
  used to stay.  `AssetTracker.fail_asset()` now drops it.

With its metadata unchanged (the first three), such an asset used to be
"nothing to do" on every later sync.  And once the server deleted it, its
metadata -- for a file neither on the server nor in the backup -- failed the
sync in `dump_asset_metadata()` as garbage (#153).

001697's `5cbec500` (2026-11-22) says "113 files added" and adds 105.  The 8
others are the first 7 new annexed assets of that run in creation order
(`main.nf`, `*.config`, `submitted_date-*` and `*.log.1` files, which
`is_binary()` sends to `fromkey`) and a text file (that one inferred from how
much `assets.json` grew).  They were in no commit since, and were reported as
garbage a week later, when their jobs were deleted.  The mirror's `git-annex`
branch has that run registering URLs at 05:48:54-55 UTC and then not until
06:05:15 -- a pause after which the next addition flushes what was queued
before it -- and nothing was committed for 19 hours after, while assets kept
arriving.  The run's log (`2026.11.22.05.00.11Z.log`) has 001697 fail "still
dirty after committing", and no `git rm` of ours finding the lock taken.  So:
a lost flush, not a failed `fromkey`, and a mirror then refused as dirty
until cleaned by hand.  What held the lock is not known.  After such a pause
the next addition of `fromkey`, and of each `addurl` worker that added a file
before it, all flush, none under git-annex's lock file (above), so they can
lose to one another; the `git rm` of two logs being replaced at that moment
is another candidate.  Neither explains the text file being the only one
lost: `git rm` and downloads excluded each other already, and an `addurl`
worker's timed flush takes with it what the worker queued before the pause
(in tests: one file added after the pause and at least as many from before
it per lost flush; a worker with nothing queued did not flush at all).  Nor
is it known what the run was waiting for.  Hence:

- `process_blob()` adds a blob again if its metadata is unchanged but its
  file is missing and the asset filter admits it.  Whether it is missing is
  asked of `AssetTracker.was_in_backup()`, i.e. of the walk of the mirror
  that `from_dataset()` makes for every sync anyway, so that an unchanged
  asset costs no further look at the filesystem (a `stat` per file added a
  third to the 2.5 s that walk takes for 100k files).  Only a path the walk
  did not find is looked at, with `os.path.lexists()`: nearly every file of
  a mirror is a link to a key whose content is not there.
  Each is logged at INFO and counted in `Report.readded`, for one WARNING
  from `Syncer.sync_assets()`.  A Dandiset not modified since is not synced,
  so its mirror stays incomplete until it is, or until `--mode force`.
- `--mode verify` reports such an asset as an incomplete backup, with that
  repair, and repairs nothing -- also for a mirror once synced under an asset
  filter.
- None of this helps once the server has deleted the asset: nothing lists it
  any more, and the garbage error is what is left.  Its remedy is
  `update-from-backup --mode force --gc-assets <id>`, as the error says.
  `--mode force`, because a run that got as far as that error may have
  committed the server's timestamp already (`async_assets()` does, when it
  registers or downloads anything), so that a plain rerun skips the Dandiset
  as not modified (see "Dirty Mirrors"); and `git reset --hard` first if it
  left anything staged (the state file, `dandiset.yaml`, `prune_deleted()`'s
  deletions), which the next run would refuse as a dirty mirror.
- A failed `fromkey` (the path taken by an ignored file, say) now fails the
  run, as a failed download does, where it used to pass unnoticed -- and
  leaves the mirror as "Dirty Mirrors" describes: looking current, or with
  the state file staged.  (A name over 255 bytes fails that way too now,
  where `Path.exists()` used to raise `OSError` and abort the sync.)

To find such assets without syncing, compare the paths in a mirror's
`.dandi/assets.json` with `git ls-tree -r -z --name-only HEAD` (Zarrs are
listed there too, as submodules; `-z`, as Git quotes obscure paths
otherwise).

## Asset Paths on Command Lines

Asset paths come from the archive and are passed to Git and git-annex as they
are.  dandi-archive's `ASSET_CHARS_REGEX` (`[A-z0-9(),&\s#+~_=-]`) admits
whitespace and parentheses (001449's "space-Unified mouse brain atlas (Kim
lab)", #103), a leading `-`, and -- through the `A-z` range -- `[`, `]` and
`\`.  Hence:

- Commands are argument lists, never shell strings; `shlex` only renders them
  for logs.
- Git takes paths as *pathspecs*, i.e. globs: `git rm -- 'foo[1].txt'` removes
  `foo1.txt` as well.  Pass `--literal-pathspecs` (a top-level option, so it
  goes before the subcommand: `call_git("--literal-pathspecs", "rm", ...)`)
  wherever an asset path reaches one, including `--pathspec-from-file`; or use
  `:(literal)` per path, as `get_superds_commit_message()` does.
- Put `--` before paths.  `git annex add` matches its paths literally already,
  but takes `-foo` for an option without `--`.
- `git submodule add` needs `--literal-pathspecs` too (otherwise adding Zarr
  `a[1].zarr` fails when `a1.zarr` is already a submodule).  A Zarr whose path
  starts with `-` cannot be mirrored as a submodule at all: `git submodule add`
  runs an inner `git add` without `--` (still so in Git's `master` as of
  2026-10), and Git ignores a submodule with such a path anyway, as it "may be
  interpreted as a command-line option".
- The `--batch` protocols (`fromkey`, `examinekey`, `addurl --with-files`,
  `registerurl`) split each line at its first space only, so the path may
  contain spaces, and `addurl`'s JSON `file` comes back verbatim.  Only a
  newline in a path (which `\s` also admits) would break them.

Tests use the names in `test/obscure.py`, derived from DataLad's
`OBSCURE_FILENAME` (`' |;&%b5{}\'"<> .datc '` on Linux): `OBSCURE_NAMES` where
dandi-archive is not involved (`test/test_unusual_paths.py`, no Docker), and
`obscure_asset_path()` -- as obscure as dandi-archive's regex allows, and
checked against it -- for assets.  The `text_dandiset` fixture includes such an
asset, so every test using it syncs one; `test_core.py::test_obscure_asset_paths`
adds a blob, a Zarr, an update and a deletion.  Asset names lack a tab, though
dandi-archive admits one, because DataLad 1.6.5's `status` (hence
`assert_repo_status()`) misreports such files (datalad/datalad#7953); test helpers that parse Git
output use `-z` (`GitRepo.readcmd_z()`), since Git quotes such paths.  Use
these names rather than inventing plain ones when a test adds paths.

## Failed Dandisets

`update-from-backup` ends with a `RuntimeError` naming the Dandisets whose
backups failed (`util.describe_failed_dandisets()`), sorted, up to
`MAX_FAILED_NAMED` (10) of them.  Past that, it gives a `sed` command listing
them all from the run's log file (`DandiDatasetter.logfile`), which relies on
`pool_amap()` logging each failure as `Job failed on input <Dandiset
000123/draft>:` -- change that line or `RemoteDandiset.__repr__()` and the
hint breaks (`test/test_failed_dandisets.py` runs it against a real log).

## Superdataset Description

`DandiDatasetter.set_superds_description()` sets the GitHub description of
the superdataset (`dandi/dandisets`) to e.g. "1194 Dandisets (1.2 PB of the
archive's 2.4 PB; 001412 outdated, 1.1 PB behind)."
(`util.describe_superdataset()`):

- The Dandiset count compares the mirrors (submodules) against a fresh listing
  of the archive, so Dandisets deleted from the archive -- whose submodules
  stay, with their backups made private -- are not counted.  It is given as
  "N of M Dandisets mirrored" only when some are not mirrored.
- A mirror is *outdated* by the tests `update_dandiset()` uses: its
  `get_backup_state()` is missing or older than the archive draft's
  `modified`; one *newer* than that raises, as there.  It is "behind" by how
  much larger the draft (`version.size` from the listing) is than the mirror,
  floored at 0 -- net growth, not all it is missing (a draft that swapped 1 TB
  for another 1 TB is 0 behind, and then no size is given).  Up to
  `MAX_OUTDATED_NAMED` are named, those furthest behind first, so a stalled
  mirror like 001412's explains the shortfall in the description itself.
- Outdated mirrors of embargoed (or unembargoing) Dandisets are counted but
  neither named nor sized, as the description is public.
- Anything modified on the archive since this run synced it shows up as
  outdated -- including Dandisets the quiescent period skipped, which may be
  mid-way through a mass upload and so far behind -- so the description
  routinely names a few mirrors and changes from run to run.
- The mirrored size sums each mirror's `get_stats()`, which recounts (and
  caches) the stats of a mirror whose cached `dandi.stats` are not for its
  HEAD; the old code counted such a mirror as 0, silently dropping it from the
  total.  Normally only mirrors the run did not visit need a recount
  (`update_dandiset()` refreshes the cache), but a recount recurses into Zarr
  stats and can be slow.
- Nothing here is best-effort: DANDI API requests are retried by
  `arequest()`, and a request that still fails, a mirror that is not
  installed, or one whose stats cannot be counted fails the run rather than
  leave the description silently out of date.
- The archive size comes from `/api/stats/`, the number dandiarchive.org shows.
  It counts every distinct blob/Zarr of every version (embargoed included),
  while a mirror counts its draft's files (and a blob shared by Dandisets once
  per Dandiset), so the two agree only roughly even when every mirror is
  current (the remainder is mostly data only in published versions).  A large
  gap with no outdated mirror named means something is not being counted --
  e.g. Zarr mirrors that lag or failed under a Dandiset mirror whose own state
  is current: Zarr stats come from the Zarr mirror's HEAD
  (`get_zarr_sub_stats()`), and such a Dandiset is not flagged.

## Dataset Stats

`AsyncDataset.get_stats()` counts a mirror's files and their total size,
leaving out metadata files (`is_meta_file()`) and counting a Zarr submodule by
its own mirror's stats, and caches the result in `dandi.stats` as
`<commit>,<files>,<size>`:

- It counts one commit: `HEAD`, resolved once up front, and caches the stats
  for that commit, so another process committing meanwhile cannot get them
  filed under the wrong one.
- Everything is read from that commit, never from the working tree.  It used
  to match `git ls-tree HEAD` against `git annex find`, which lists the
  *working tree*, so a file annexed but not yet committed by a concurrent run
  raised `KeyError` (#139); Zarr submodules were likewise looked up via
  `datalad subdatasets`, i.e. the working tree's `.gitmodules`.
- `git ls-tree` counts the files and sizes the ones in Git.  The annexed ones
  are sized by `git annex info --fast <commit>` (`get_annexed_tree_stats()`),
  less the annexed metadata files -- `.dandi/assets.json`, or even
  `dandiset.yaml` under a low `BACKUPS2DATALAD_TEXT_SIZE_LIMIT` (see
  `test_large_text_asset`) -- each sized by its key with DataLad's
  `AnnexRepo.get_size_from_key()`.  (`git annex info` refuses matching
  options for a tree, and `<commit>:.dandi` would cover directories but not a
  top-level file.)  A key without a size makes `git annex info` report e.g.
  `5500 (+ 1 unknown size)`, which is an error.
- An annexed file is told apart in `ls-tree` by being a symlink, and the
  count is checked against git-annex's.  If they differ, unlocked files are
  looked for: pointer files, blobs of up to `MAX_POINTER_SIZE` (1 KiB) that
  `pointer_key()` reads as links to keys, by git-annex's rules, read with one
  `git cat-file --batch` (`get_pointer_keys()`).  The mirrors do not unlock
  files themselves, but a plain `git add` of a file matching
  `annex.largefiles` does -- metadata too, since `annex.dotfiles=true` (as
  000026's `.dandi/assets.json` was).  An unlocked file is sized by its key,
  not as its pointer's blob.  Matching counts are taken to mean there are no
  unlocked files (barring as many symlinks not into the annex), which saves
  the read.  A symlink not into the annex, or a link to a key not recognised,
  fails the count rather than skews it.
- Zarr URLs come from the commit's `.gitmodules`
  (`get_repo_config(..., blob="<commit>:.gitmodules")`), following the
  submodule-name-is-path convention used throughout.
- Cost: ~17 s per 100k annexed files (the old working-tree `git annex find`
  took ~7 s; reading the symlinks with `git cat-file --batch` and parsing the
  keys would take ~0.6 s, but would duplicate git-annex's and DataLad's
  (`AnnexRepo.get_size_from_key()`) key handling).  The stats are cached, so
  only a changed mirror is recounted.
- A Zarr's stats are those of its mirror's `HEAD`, not of the commit the
  Dandiset records for it (see the TODO in `get_zarr_sub_stats()`).

## S3 URLs Without a Region

dandi-archive v1.0.11 (dandi-archive#2951, 2026-10-01) started reporting asset
S3 URLs as `https://dandiarchive.s3.us-east-2.amazonaws.com/...` instead of the
region-less `https://dandiarchive.s3.amazonaws.com/...` they always had.  The
change hit the `contentUrl` of every asset of every version, but no
`modified` timestamp, so `--mode verify` raised `UnexpectedChangeError` for
every blob asset of every mirror (see #136).

Until dandi-archive#2962 restores the old form, `RemoteAsset.from_data()` in
`adandi.py` -- through which every asset record from the API passes -- maps
the URLs back with `strip_s3_region()`, so `.dandi/assets.json` keeps the
region-less form and new git-annex URL registrations use it.  Like
`BackupConfig.bucket_url`, this assumes the region-less endpoint works for the
bucket.

Mirrors synced between the server change and this workaround have the
regional form in `.dandi/assets.json`; find them with
`grep -lF s3.us-east-2.amazonaws.com <mirror>/.dandi/assets.json` (not
`git grep`, which misses an annexed `assets.json`).  Until such a mirror is
synced again, `--mode verify` still raises `UnexpectedChangeError` for it;
`update-from-backup --mode force <ids>` puts the region-less form back.

## Testing

The project uses pytest for testing, with fixtures for:
- Setting up Docker-based DANDI instances
- Creating sample Dandisets
- Managing temporary directories

The tests verify:
- Proper syncing of Dandisets
- Creation and updating of local repositories
- Handling of published versions and tagging
- Error conditions and edge cases
- Embargo status handling

### AI-Generated Tests

When adding new tests generated by AI assistants, mark them with `@pytest.mark.ai_generated`:

```python
@pytest.mark.ai_generated
async def test_my_new_feature() -> None:
    """Test description."""
    # test code
```

This allows filtering or identifying AI-generated tests separately if needed.

## Force-Push Feature

When repositories need to be rebuilt from scratch (e.g., after history rewrites), the `--force-push` option allows overwriting remote Git history on GitHub:

```bash
# Force-push Dandisets only
backups2datalad update-from-backup --force-push dandisets 000874

# Force-push Zarrs only
backups2datalad update-from-backup --force-push zarrs 000874

# Force-push both Dandisets and Zarrs
backups2datalad update-from-backup --force-push all 000874

# Can specify multiple times
backups2datalad update-from-backup --force-push dandisets --force-push zarrs
```

**Warning**: Force-pushing overwrites remote Git history! Use with caution.

Implementation:
- `AsyncDataset.push()` accepts a `force` parameter (`adataset.py`)
- `BackupConfig.force_push` stores which repositories to force-push
- Helper methods `should_force_push_dandisets()` and `should_force_push_zarrs()` in `config.py`
- The three push call sites (`DandiDatasetter.update_dandiset()`,
  `DandiDatasetter.tag_releases()`, `sync_zarr()`) check the config

Known gap: `push()` passes a bool where DataLad's `push` expects
`force="gitpush"`/`"all"`, so the flag currently does not force anything
(see `docs/github-zarr-rate-limits-plan.md` §11).

## GitHub Rate Limits

All GitHub API mutations (repo creation, `PATCH`, releases) go through one
`GitHubGate` per process (`aioutil.py`, held by `GitHub.gate` in `manager.py`):
serialised ≥ 1 s apart, with a cooldown shared by every worker whenever GitHub
answers 429, or 403 with `retry-after` / `x-ratelimit-remaining: 0` / a
secondary-limit message.  The cooldown is whatever GitHub says (`retry-after`,
else `x-ratelimit-reset`), else GitHub's documented fallback of a minute
doubling per consecutive hit, capped at an hour
(`GITHUB_RATE_LIMIT_FALLBACK_MAX`, the longest window GitHub documents for
secondary limits); after `GITHUB_RATE_LIMIT_ATTEMPTS` (10, i.e. ~5 h of
cooldowns) slept-out hits the gate gives up and mutations raise
`GitHubRateLimited`.  Constants
live in `consts.py`; there are no config/CLI knobs.  `arequest(gate=...)` is
opt-in -- without a gate (DANDI API, S3) it behaves as before.

`AsyncDataset.create_github_sibling()` still uses DataLad's
`create_sibling_github` but inspects its result records itself, passes a real
`description=`, and retries a rate-limited creation through the gate.  A
server error (5xx) is retried too, after each of `GITHUB_SERVER_ERROR_WAITS`
(10, 30, 90 s; the gate's lock is released while waiting, and it does not
count as rate limiting).  Unlike a rate limit, a 5xx may have created the
repository after all (seen as `Server returned error code 500 without any
further information`); the retry is what checks, since with
`existing="reconfigure"` GitHub answers "already exists" and DataLad adopts
the repository (logged as "GitHub repository … exists already").  DataLad
reports a 500 as an error record without its status code (since 1.5.0;
earlier, and for other 5xx, as `requests.HTTPError`), so such a record is
recognised by its message being a plain string, not a `(format, args)` tuple.
A creation that got no response -- `requests.ConnectionError`/`Timeout`, or
DataLad's call not returning within `GITHUB_CREATE_TIMEOUT` (120 s; DataLad's
own requests have no timeout) -- is retried the same way, as it may have
created the repository too: 001412's Zarr `325e2654-…` was created by a call
that timed out, and that timeout used to fail the Dandiset.  A thread
abandoned on that timeout keeps running, may race the retry configuring the
same sibling, and keeps the process from exiting until it ends.  A 404 on
DataLad's lookup (`GET /repos/…`, which it makes only once the creation was
answered "already exists") is retried the same way: GitHub not serving a
just-created repository yet, whether an earlier failed attempt or someone else
created it.  (Were it an existing repository the token cannot see, the
retries would end in that error all the same.)  A 404 on the creation `POST`
(no such organization, or no access) still fails at once; the two are told
apart by the HTTP method of the `requests.HTTPError`'s request.
`sync_zarr()` converges on every visit: it pushes whenever HEAD has commits
the `github` sibling lacks (`has_unpushed_commits()`, a plain push) and
records the description whenever the `dandi.github-description` cache is
missing; `Manager.set_zarr_description(..., ds=)` must be given the dataset
actually on disk.  Dirty datasets remain a hard error whose message carries
`describe_dirt()`.  Design and review trail:
`docs/github-zarr-rate-limits-plan.md`.

## Important Environment Variables

- `DANDI_API_KEY`: Required API token for the DANDI instance being mirrored
- `GITHUB_TOKEN`: Optional GitHub access token for pushing to GitHub (preferred over git config)
