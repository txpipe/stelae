//! Capturing and publishing `cardano.anchors` snapshots.
//!
//! At each epoch cut the publisher reads the active set through
//! [`SnapshotSource::active_anchors`] and writes
//! `anchors/captured/<sequence>.json` under its work directory. Publishing
//! drains those files oldest-first into `cardano/<network>/anchors`, carrying
//! over still-expected bodies from `latest`, accepting valid held tags, and
//! finishing interrupted `epoch-N.tip` uploads.

pub mod backfill;
pub mod fetch;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read as _, Write as _},
    path::{Path, PathBuf},
};

use dolos_snapshot::{
    export::Plan,
    registry::{self, Auth, Registry, Repository, Tuning},
    source::{ActiveAnchors, SnapshotSource},
};
use serde::{Deserialize, Serialize};
use stelae::{
    dir::SnapshotDir,
    frame::Limits,
    inscription::{link_for, Inscription, LayerDescriptor, Link},
    manifest::{
        manifest_bytes, read_manifest, Array, Descriptor, Manifest, IMAGE_MANIFEST_MEDIA_TYPE,
    },
    profile::{checked_tag_for_sequence, tip_tag},
    progress::Observer,
    BlobIndex, Digest, LayerReader, Profile, SnapshotReader, SnapshotWriter as _, ARTIFACT_TYPE,
    INSCRIPTION_MEDIA_TYPE, MANIFEST_SIZE_LIMIT,
};
use stelae_anchors::{
    bodies_of, read_position, seal, validate, AnchorsProfile, Bodies, Coverage, Expected, Kind,
    Report, Sealed,
};
use tracing::{info, warn};

use crate::batch;

/// Sub-repository name under a network root for `cardano.anchors`.
pub const ANCHORS_REPOSITORY: &str = "anchors";

const REPOSITORY_MARKER: &str = ".repository";

/// Directory holding captured active-set files under `work_dir`.
pub fn captured_dir(work_dir: &Path) -> PathBuf {
    work_dir.join("anchors").join("captured")
}

/// Path of the captured active-set file for `sequence` under `work_dir`.
pub fn captured_path(work_dir: &Path, sequence: u64) -> PathBuf {
    captured_dir(work_dir).join(format!("{sequence}.json"))
}

/// Path of the dot-file tying a work directory's captured sets to one registry
/// repository.
pub fn repository_marker_path(work_dir: &Path) -> PathBuf {
    captured_dir(work_dir).join(REPOSITORY_MARKER)
}

/// Isolated work directory under `storage_path` for a directory destination,
/// keyed by the normalized destination path so it never consumes sets captured
/// for a registry or another directory.
pub fn directory_work_dir(storage_path: &Path, destination: &Path) -> PathBuf {
    let normalized = normalize_destination(destination);
    let key = Digest::compute(normalized.as_os_str().as_encoded_bytes()).to_hex();
    storage_path.join("anchors").join("directories").join(key)
}

fn normalize_destination(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let mut existing = absolute.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            return absolute;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            return absolute;
        };
        existing = parent;
    }
    let mut base = fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for part in tail.into_iter().rev() {
        base.push(part);
    }
    base
}

/// One epoch cut's exact active anchor set with its on-chain URLs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedSet {
    pub network_magic: u32,
    pub sequence: u64,
    pub pools: BTreeMap<[u8; 32], BTreeSet<String>>,
    pub dreps: BTreeMap<[u8; 32], BTreeSet<String>>,
    pub proposals: BTreeMap<[u8; 32], BTreeSet<String>>,
}

impl CapturedSet {
    pub fn from_active(network_magic: u32, sequence: u64, active: ActiveAnchors) -> Self {
        Self {
            network_magic,
            sequence,
            pools: active.pools,
            dreps: active.dreps,
            proposals: active.proposals,
        }
    }

    pub fn expected(&self) -> Expected {
        Expected {
            pools: self.pools.keys().copied().collect(),
            dreps: self.dreps.keys().copied().collect(),
            proposals: self.proposals.keys().copied().collect(),
        }
    }

    pub fn of(&self, kind: Kind) -> &BTreeMap<[u8; 32], BTreeSet<String>> {
        match kind {
            Kind::Pool => &self.pools,
            Kind::Drep => &self.dreps,
            Kind::Proposal => &self.proposals,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pools.is_empty() && self.dreps.is_empty() && self.proposals.is_empty()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireCapturedSet {
    network_magic: u32,
    sequence: u64,
    pools: BTreeMap<String, Vec<String>>,
    dreps: BTreeMap<String, Vec<String>>,
    proposals: BTreeMap<String, Vec<String>>,
}

/// Per-kind counts reported for one anchors snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KindReport {
    pub expected: u64,
    pub present: u64,
    pub carried_over: u64,
}

/// How one captured sequence was brought into the repository.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Action {
    #[default]
    Published,
    FinishedTip,
    AcceptedHeld {
        latest_moved: bool,
    },
}

/// Report for one anchors sequence.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SequenceReport {
    pub sequence: u64,
    pub action: Action,
    pub pools: KindReport,
    pub dreps: KindReport,
    pub proposals: KindReport,
    pub fetch: fetch::FetchReport,
}

impl SequenceReport {
    fn new(
        sequence: u64,
        action: Action,
        coverage: &Coverage,
        carried: [u64; 3],
        fetch: fetch::FetchReport,
    ) -> Self {
        let kind = |k: Kind| {
            let c = coverage.of(k);
            KindReport {
                expected: c.expected,
                present: c.present,
                carried_over: carried[k as usize],
            }
        };
        Self {
            sequence,
            action,
            pools: kind(Kind::Pool),
            dreps: kind(Kind::Drep),
            proposals: kind(Kind::Proposal),
            fetch,
        }
    }

    pub fn log(&self, repository: &str) {
        let action = match self.action {
            Action::Published => "published",
            Action::FinishedTip => "finished-tip",
            Action::AcceptedHeld { latest_moved: true } => "accepted-held-moved-latest",
            Action::AcceptedHeld {
                latest_moved: false,
            } => "accepted-held",
        };
        info!(
            sequence = self.sequence,
            action,
            %repository,
            pools_expected = self.pools.expected,
            pools_present = self.pools.present,
            pools_carried_over = self.pools.carried_over,
            dreps_expected = self.dreps.expected,
            dreps_present = self.dreps.present,
            dreps_carried_over = self.dreps.carried_over,
            proposals_expected = self.proposals.expected,
            proposals_present = self.proposals.present,
            proposals_carried_over = self.proposals.carried_over,
            fetched = self.fetch.fetched,
            fetch_connection_failures = self.fetch.failures.connection,
            fetch_http_status_failures = self.fetch.failures.http_status,
            fetch_hash_mismatch_failures = self.fetch.failures.hash_mismatch,
            fetch_size_failures = self.fetch.failures.size,
            fetch_refused_address_failures = self.fetch.failures.refused_address,
            fetch_deadline_reached = self.fetch.deadline_reached,
            "anchors snapshot"
        );
    }
}

/// Outcome of draining captured sets from the work directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrainReport {
    pub sequences: Vec<SequenceReport>,
}

/// Summary of anchors capture and publish activity across one command run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunSummary {
    pub sequences: Vec<SequenceReport>,
    pub failures: u64,
    pub last_error: Option<String>,
}

impl RunSummary {
    pub fn record_published(&mut self, report: SequenceReport) {
        self.sequences.push(report);
    }

    pub fn record_failure(&mut self, error: impl Into<String>) {
        self.failures += 1;
        self.last_error = Some(error.into());
    }

    pub fn summary_line(&self) -> String {
        let n = self.sequences.len();
        let seq_noun = if n == 1 { "sequence" } else { "sequences" };
        let fail_noun = if self.failures == 1 {
            "failure"
        } else {
            "failures"
        };
        let detail = self.sequences.last().map(|last| {
            format!(
                " (epoch-{}: pools {}/{} [{} carried], dreps {}/{} [{} carried], \
                 proposals {}/{} [{} carried])",
                last.sequence,
                last.pools.present,
                last.pools.expected,
                last.pools.carried_over,
                last.dreps.present,
                last.dreps.expected,
                last.dreps.carried_over,
                last.proposals.present,
                last.proposals.expected,
                last.proposals.carried_over,
            )
        });
        let mut total_fetch = fetch::FetchReport::default();
        for seq in &self.sequences {
            total_fetch.merge(seq.fetch);
        }
        let fetch_detail = if total_fetch.fetched > 0
            || !total_fetch.failures.is_empty()
            || total_fetch.deadline_reached
        {
            let mut s = format!(", fetch: {} fetched", total_fetch.fetched);
            if !total_fetch.failures.is_empty() {
                s.push_str(&format!(", failures: {}", total_fetch.failures));
            }
            if total_fetch.deadline_reached {
                s.push_str(", deadline reached");
            }
            s
        } else {
            String::new()
        };
        let last_err = match (&self.last_error, self.failures) {
            (Some(err), f) if f > 0 => format!(" (last: {err})"),
            _ => String::new(),
        };
        format!(
            "anchors: {n} {seq_noun} published{}, {} {fail_noun}{last_err}{fetch_detail}",
            detail.unwrap_or_default(),
            self.failures,
        )
    }
}

/// Result of checking a boundary before capturing its active anchor set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureOutcome {
    Captured(CapturedSet),
    NotABoundary,
}

/// Errors raised while capturing, reading, validating or publishing anchors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("reading active anchors at sequence {sequence}: {source}")]
    Capture {
        sequence: u64,
        #[source]
        source: Box<dolos_snapshot::Error>,
    },
    #[error("captured anchors set at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("malformed captured anchors set at {path}: {reason}")]
    MalformedCapturedSet { path: PathBuf, reason: String },
    #[error(
        "captured anchors set at {path} names sequence {found}, not {expected} from its file name"
    )]
    CapturedSequenceMismatch {
        path: PathBuf,
        expected: u64,
        found: u64,
    },
    #[error("opening the anchors repository: {0}")]
    Open(#[source] Box<dolos_snapshot::Error>),
    #[error(
        "cannot publish anchors sequence {sequence} to {repository}: repository latest is \
         sequence {latest}, leaving a gap of {distance} sequence(s) that the backfill must close"
    )]
    Gap {
        repository: String,
        latest: u64,
        sequence: u64,
        distance: u64,
    },
    #[error("anchors repository {repository} is at network magic {found}, not {expected}")]
    NetworkMismatch {
        repository: String,
        expected: u64,
        found: u64,
    },
    #[error("anchors repository {repository} has latest at sequence {latest}, but holds no epoch-{sequence}")]
    MissingHeld {
        repository: String,
        latest: u64,
        sequence: u64,
    },
    #[error("held anchors snapshot epoch-{sequence} in {repository} is invalid: {reason}")]
    InvalidHeld {
        repository: String,
        sequence: u64,
        reason: String,
    },
    #[error("interrupted anchors tip epoch-{sequence}.tip in {repository} is invalid: {reason}")]
    InvalidTip {
        repository: String,
        sequence: u64,
        reason: String,
    },
    #[error("anchors repository {repository} at sequence {sequence}: {source}")]
    Repository {
        repository: String,
        sequence: u64,
        #[source]
        source: Box<stelae::Error>,
    },
    #[error("anchors profile at sequence {sequence} in {repository}: {source}")]
    Profile {
        repository: String,
        sequence: u64,
        #[source]
        source: Box<stelae_anchors::Error>,
    },
    #[error("captured anchors sets in {dir} belong to {recorded}, not {target}")]
    RepositoryMismatch {
        dir: PathBuf,
        recorded: String,
        target: String,
    },
    #[error("anchors repository {repository} at sequence {sequence}: {reason}")]
    Unsupported {
        repository: String,
        sequence: u64,
        reason: String,
    },
    #[error("fetching anchors: {0}")]
    Fetch(String),
    #[error("fetching anchors cancelled")]
    FetchCancelled,
    #[error(
        "no captured anchors set in {dir}: the live publisher must be capturing before the \
         backfill runs"
    )]
    NoCapturedSet { dir: PathBuf },
    #[error(
        "cannot use --through while captured anchors sets are present in {dir} (oldest captured \
         sequence is {sequence}): omit --through to guard against it"
    )]
    CapturedSetPresent { dir: PathBuf, sequence: u64 },
    #[error("backfill sets in {dir} do not hold captured sequence {sequence}")]
    MissingGuardSet { dir: PathBuf, sequence: u64 },
    #[error("backfill sets in {dir} do not hold --through sequence {sequence}")]
    MissingThroughSet { dir: PathBuf, sequence: u64 },
    #[error("backfill set for captured sequence {sequence} differs from the live publisher's: {difference}")]
    GuardSetMismatch { sequence: u64, difference: String },
    #[error("no non-empty anchors set within backfill bound {sequence}")]
    NoBackfillSets { sequence: u64 },
    #[error(
        "gap in backfill sets at {dir}: sequence {missing} is missing between {first} and {end}"
    )]
    SetGap {
        dir: PathBuf,
        missing: u64,
        first: u64,
        end: u64,
    },
    #[error("invalid recovered file at {path}: {reason}")]
    InvalidRecoveredFile { path: PathBuf, reason: String },
    #[error(
        "anchors repository {repository} already holds a lineage starting at sequence {found}, \
         not {expected}"
    )]
    LineageStartMismatch {
        repository: String,
        found: u64,
        expected: u64,
    },
    #[error("anchors backfill journal at {path}: {reason}")]
    BackfillJournal { path: PathBuf, reason: String },
}

impl Error {
    fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
    fn malformed(path: impl Into<PathBuf>, reason: impl Into<String>) -> Self {
        Self::MalformedCapturedSet {
            path: path.into(),
            reason: reason.into(),
        }
    }
    fn repo(repository: &str, sequence: u64, source: stelae::Error) -> Self {
        Self::Repository {
            repository: repository.to_owned(),
            sequence,
            source: Box::new(source),
        }
    }
    fn profile(repository: &str, sequence: u64, source: stelae_anchors::Error) -> Self {
        Self::Profile {
            repository: repository.to_owned(),
            sequence,
            source: Box::new(source),
        }
    }
    fn invalid_held(repository: &str, sequence: u64, reason: impl Into<String>) -> Self {
        Self::InvalidHeld {
            repository: repository.to_owned(),
            sequence,
            reason: reason.into(),
        }
    }
    fn invalid_tip(repository: &str, sequence: u64, reason: impl Into<String>) -> Self {
        Self::InvalidTip {
            repository: repository.to_owned(),
            sequence,
            reason: reason.into(),
        }
    }
}

/// Write `set` to `path` atomically as canonical sorted JSON.
pub fn write_captured_set(path: &Path, set: &CapturedSet) -> Result<(), Error> {
    let encode = |map: &BTreeMap<[u8; 32], BTreeSet<String>>| -> BTreeMap<String, Vec<String>> {
        map.iter()
            .map(|(h, urls)| (hex::encode(h), urls.iter().cloned().collect()))
            .collect()
    };
    let wire = WireCapturedSet {
        network_magic: set.network_magic,
        sequence: set.sequence,
        pools: encode(&set.pools),
        dreps: encode(&set.dreps),
        proposals: encode(&set.proposals),
    };
    let bytes = serde_json::to_vec(&wire).map_err(|e| Error::malformed(path, e.to_string()))?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|e| Error::io(path, e))?;

    let mut tmp = tempfile::Builder::new()
        .prefix(".captured.")
        .tempfile_in(parent)
        .map_err(|e| Error::io(path, e))?;
    tmp.write_all(&bytes).map_err(|e| Error::io(path, e))?;
    tmp.as_file().sync_all().map_err(|e| Error::io(path, e))?;
    tmp.persist(path).map_err(|e| Error::io(path, e.error))?;
    batch::sync_dir(parent).map_err(|e| Error::io(path, e))
}

/// Read a captured active-set JSON file written by [`write_captured_set`].
pub fn read_captured_set(path: &Path) -> Result<CapturedSet, Error> {
    let raw = fs::read(path).map_err(|e| Error::io(path, e))?;
    let wire: WireCapturedSet =
        serde_json::from_slice(&raw).map_err(|e| Error::malformed(path, e.to_string()))?;
    let decode = |kind: &str, raw: BTreeMap<String, Vec<String>>| -> Result<_, Error> {
        raw.into_iter()
            .map(|(key, urls)| {
                let hash = parse_hex32(&key).ok_or_else(|| {
                    Error::malformed(
                        path,
                        format!("{kind} key {key:?} is not 64 lowercase hexadecimal characters"),
                    )
                })?;
                Ok((hash, urls.into_iter().collect()))
            })
            .collect()
    };
    Ok(CapturedSet {
        network_magic: wire.network_magic,
        sequence: wire.sequence,
        pools: decode("pools", wire.pools)?,
        dreps: decode("dreps", wire.dreps)?,
        proposals: decode("proposals", wire.proposals)?,
    })
}

pub(crate) fn parse_hex32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(s, &mut out).ok()?;
    Some(out)
}

/// List `<sequence>.json` files in `dir` in ascending sequence order, skipping
/// leading-dot files left by interrupted writes.
pub fn list_captured_sets(dir: &Path) -> Result<Vec<(u64, PathBuf)>, Error> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::io(dir, e)),
    };
    let mut sets = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| Error::io(dir, e))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            return Err(Error::malformed(
                entry.path(),
                "file name is not valid UTF-8",
            ));
        };
        if name_str.starts_with('.') {
            continue;
        }
        let seq = name_str
            .strip_suffix(".json")
            .and_then(|s| s.parse::<u64>().ok().filter(|n| n.to_string() == s))
            .ok_or_else(|| {
                Error::malformed(
                    entry.path(),
                    format!("unexpected file {name_str:?}; expected <sequence>.json"),
                )
            })?;
        sets.push((seq, entry.path()));
    }
    sets.sort_by_key(|(seq, _)| *seq);
    Ok(sets)
}

pub(crate) fn read_repository_marker(path: &Path) -> Result<Option<String>, Error> {
    match fs::read_to_string(path) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Err(Error::malformed(path, "empty repository marker"))
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::io(path, e)),
    }
}

fn write_repository_marker(path: &Path, repository: &str) -> Result<(), Error> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|e| Error::io(path, e))?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".repository.")
        .tempfile_in(parent)
        .map_err(|e| Error::io(path, e))?;
    tmp.write_all(repository.as_bytes())
        .map_err(|e| Error::io(path, e))?;
    tmp.as_file().sync_all().map_err(|e| Error::io(path, e))?;
    tmp.persist(path).map_err(|e| Error::io(path, e.error))?;
    batch::sync_dir(parent).map_err(|e| Error::io(path, e))
}

/// Tie `work_dir`'s captured-sets directory to `repository`, refusing to
/// overwrite a different binding while captured sets are still pending.
pub fn bind_repository(work_dir: &Path, repository: &str) -> Result<(), Error> {
    let dir = captured_dir(work_dir);
    let marker = repository_marker_path(work_dir);
    if let Some(recorded) = read_repository_marker(&marker)? {
        if recorded == repository {
            return Ok(());
        }
        if !list_captured_sets(&dir)?.is_empty() {
            return Err(Error::RepositoryMismatch {
                dir,
                recorded,
                target: repository.to_owned(),
            });
        }
    }
    write_repository_marker(&marker, repository)
}

/// Read the exact active anchor set from `source` at `sequence` and persist it
/// to `work_dir/anchors/captured/<sequence>.json`.
pub fn capture(
    source: &dyn SnapshotSource,
    work_dir: &Path,
    network_magic: u32,
    sequence: u64,
) -> Result<CapturedSet, Error> {
    let active = source
        .active_anchors(sequence)
        .map_err(|e| Error::Capture {
            sequence,
            source: Box::new(e),
        })?;
    let set = CapturedSet::from_active(network_magic, sequence, active);
    write_captured_set(&captured_path(work_dir, sequence), &set)?;
    Ok(set)
}

/// Verify `source` stands at `plan`'s epoch cut, bind `work_dir` to
/// `repository` when given, read `active_anchors`, and persist the set.
pub fn capture_at_boundary(
    source: &dyn SnapshotSource,
    plan: &Plan,
    work_dir: &Path,
    network_magic: u32,
    repository: Option<&str>,
) -> Result<CaptureOutcome, Error> {
    match source.boundary(plan) {
        Ok(_) => {}
        Err(dolos_snapshot::Error::NotABoundary { .. }) => {
            return Ok(CaptureOutcome::NotABoundary);
        }
        Err(e) => {
            return Err(Error::Capture {
                sequence: plan.sequence,
                source: Box::new(e),
            });
        }
    }
    if let Some(repo) = repository {
        bind_repository(work_dir, repo)?;
    }
    let set = capture(source, work_dir, network_magic, plan.sequence)?;
    Ok(CaptureOutcome::Captured(set))
}

/// Supplies additional bodies (beyond those carried over from `latest`) for a
/// sequence being sealed.
pub type BodyProvider<'a> = dyn FnMut(&CapturedSet, &Bodies) -> Result<Bodies, Error> + 'a;

/// Default provider: supplies no new bodies (only carried-over bodies are
/// sealed).
pub fn no_extra_bodies(_: &CapturedSet, _: &Bodies) -> Result<Bodies, Error> {
    Ok(Bodies::default())
}

/// An opened `cardano/<network>/anchors` repository (directory layout or OCI
/// registry).
pub enum AnchorsRepo {
    Directory(SnapshotDir),
    Registry(Registry),
}

impl AnchorsRepo {
    pub fn open_directory(path: impl Into<PathBuf>) -> Result<Self, Error> {
        let path = path.into();
        let dir = SnapshotDir::create(&path)
            .map_err(|e| Error::repo(&path.display().to_string(), 0, e))?;
        Ok(Self::Directory(dir))
    }

    pub fn open_registry(
        network_root: &Repository,
        insecure: bool,
        auth: Auth,
        scratch_dir: PathBuf,
        tuning: Tuning,
        observer: &Observer,
    ) -> Result<Self, Error> {
        let repo = crate::publisher::anchors_repository(network_root)
            .map_err(|e| Error::Open(Box::new(e)))?;
        let registry = registry::open(&repo, insecure, auth, scratch_dir, tuning)
            .map_err(|e| Error::Open(Box::new(e)))?;
        registry.observe(observer.clone());
        Ok(Self::Registry(registry))
    }

    pub fn name(&self) -> String {
        match self {
            Self::Directory(dir) => dir.root().display().to_string(),
            Self::Registry(reg) => reg.repository().to_string(),
        }
    }

    pub fn latest_sequence(&self) -> Result<Option<u64>, Error> {
        let Some(snapshot) = self.latest()? else {
            return Ok(None);
        };
        let inscription = snapshot
            .read_inscription()
            .map_err(|e| Error::repo(&self.name(), 0, e))?;
        Ok(Some(inscription.sequence))
    }

    fn latest(&self) -> Result<Option<PulledSnapshot>, Error> {
        let pulled = match self {
            Self::Directory(d) => absent_to_none(d.pull_latest(&AnchorsProfile))
                .map(|o| o.map(PulledSnapshot::Directory)),
            Self::Registry(r) => r
                .latest(&AnchorsProfile)
                .map(|o| o.map(PulledSnapshot::Registry)),
        };
        pulled.map_err(|e| Error::repo(&self.name(), 0, e))
    }

    pub(crate) fn pull_sequence(&self, sequence: u64) -> Result<Option<PulledSnapshot>, Error> {
        let pulled = match self {
            Self::Directory(d) => absent_to_none(d.pull_sequence(&AnchorsProfile, sequence))
                .map(|o| o.map(PulledSnapshot::Directory)),
            Self::Registry(r) => absent_to_none(r.pull_sequence(&AnchorsProfile, sequence))
                .map(|o| o.map(PulledSnapshot::Registry)),
        };
        pulled.map_err(|e| Error::repo(&self.name(), sequence, e))
    }

    /// Resolve `latest` and return it with the lineage's first sequence.
    pub(crate) fn resolve_latest(&self) -> Result<Option<(PulledSnapshot, u64)>, Error> {
        let resolved = match self {
            Self::Directory(d) => absent_to_none(d.resolve_latest(&AnchorsProfile)).map(|o| {
                o.map(|s| {
                    let first = s
                        .chain()
                        .expect("resolve_latest populates chain")
                        .first()
                        .sequence;
                    (first, PulledSnapshot::Directory(s))
                })
            }),
            Self::Registry(r) => absent_to_none(r.resolve_latest(&AnchorsProfile)).map(|o| {
                o.map(|s| {
                    let first = s
                        .chain()
                        .expect("resolve_latest populates chain")
                        .first()
                        .sequence;
                    (first, PulledSnapshot::Registry(s))
                })
            }),
        };
        resolved
            .map(|o| o.map(|(first, snap)| (snap, first)))
            .map_err(|e| Error::repo(&self.name(), 0, e))
    }

    fn tip_manifest(&self, sequence: u64) -> Result<Option<Vec<u8>>, Error> {
        let Self::Registry(reg) = self else {
            return Ok(None);
        };
        let tag = tip_tag_for(sequence, &self.name())?;
        reg.manifest_at(&tag)
            .map_err(|e| Error::repo(&self.name(), sequence, e))
    }

    fn move_latest_to(&self, sequence: u64) -> Result<(), Error> {
        let Self::Registry(reg) = self else {
            return Err(Error::Unsupported {
                repository: self.name(),
                sequence,
                reason: "directory layouts write tags atomically and cannot move latest alone"
                    .to_owned(),
            });
        };
        let repo = self.name();
        let tag = sequence_tag_for(sequence, &repo)?;
        let bytes = reg
            .manifest_at(&tag)
            .map_err(|e| Error::repo(&repo, sequence, e))?
            .ok_or_else(|| {
                Error::invalid_held(
                    &repo,
                    sequence,
                    format!("manifest under {tag:?} disappeared"),
                )
            })?;
        reg.put_manifest(AnchorsProfile.moving_tag(), bytes)
            .map_err(|e| Error::repo(&repo, sequence, e))
    }

    fn seal(
        &self,
        network_magic: u64,
        epoch: u64,
        previous: Option<Link>,
        expected: &Expected,
        bodies: &Bodies,
    ) -> Result<Sealed, Error> {
        let res = match self {
            Self::Directory(d) => seal(d, network_magic, epoch, previous, expected, bodies),
            Self::Registry(r) => seal(r, network_magic, epoch, previous, expected, bodies),
        };
        res.map_err(|e| Error::profile(&self.name(), epoch, e))
    }
}

fn absent_to_none<T>(res: Result<T, stelae::Error>) -> Result<Option<T>, stelae::Error> {
    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.is_absent() => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) enum PulledSnapshot {
    Directory(stelae::dir::Snapshot),
    Registry(stelae::oci::Snapshot),
}

impl PulledSnapshot {
    pub(crate) fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
        match self {
            Self::Directory(s) => s.read_inscription(),
            Self::Registry(s) => s.read_inscription(),
        }
    }
    pub(crate) fn validate(&self, expected: &Expected) -> Result<Report, stelae_anchors::Error> {
        match self {
            Self::Directory(s) => validate(s, expected),
            Self::Registry(s) => validate(s, expected),
        }
    }
    pub(crate) fn bodies(&self) -> Result<Bodies, stelae_anchors::Error> {
        match self {
            Self::Directory(s) => bodies_of(s),
            Self::Registry(s) => bodies_of(s),
        }
    }
}

/// Snapshot reader over an interrupted `epoch-N.tip` manifest and its layers,
/// keyed by each described layer's `diff_id`.
struct TipSnapshot<'a> {
    registry: &'a Registry,
    inscription: Inscription,
    blobs: BlobIndex,
    placed: BTreeMap<Digest, Descriptor>,
}

impl SnapshotReader for TipSnapshot<'_> {
    type Blob = File;
    fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
        Ok(self.inscription.clone())
    }
    fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
        Ok(self.blobs.clone())
    }
    fn compressed_size(
        &self,
        _index: &BlobIndex,
        descriptor: &LayerDescriptor,
    ) -> Result<Option<u64>, stelae::Error> {
        Ok(self
            .placed
            .get(&descriptor.diff_id)
            .map(|d| d.size.max(0) as u64))
    }
    fn stream_layer(
        &self,
        _index: &BlobIndex,
        profile: &dyn Profile,
        descriptor: &LayerDescriptor,
        limits: Limits,
    ) -> Result<LayerReader<File>, stelae::Error> {
        let placed =
            self.placed
                .get(&descriptor.diff_id)
                .ok_or_else(|| stelae::Error::LayerNotFound {
                    kind: descriptor.kind.clone(),
                    diff_id: descriptor.diff_id.to_string(),
                })?;
        LayerReader::new(
            self.registry.pull_raw_blob(placed)?,
            profile,
            descriptor,
            limits,
        )
    }
}

pub(crate) struct LatestState {
    pub(crate) inscription: Inscription,
    snapshot: Option<PulledSnapshot>,
    bodies: Option<Bodies>,
}

impl LatestState {
    pub(crate) fn from_pulled(snapshot: PulledSnapshot, repo: &str) -> Result<Self, Error> {
        let inscription = snapshot
            .read_inscription()
            .map_err(|e| Error::repo(repo, 0, e))?;
        Ok(Self {
            inscription,
            snapshot: Some(snapshot),
            bodies: None,
        })
    }

    fn bodies(&mut self, repo: &AnchorsRepo) -> Result<&Bodies, Error> {
        if self.bodies.is_none() {
            let seq = self.inscription.sequence;
            let pulled = match self.snapshot.take() {
                Some(s) => s,
                None => repo.pull_sequence(seq)?.ok_or_else(|| Error::MissingHeld {
                    repository: repo.name(),
                    latest: seq,
                    sequence: seq,
                })?,
            };
            self.bodies = Some(
                pulled
                    .bodies()
                    .map_err(|e| Error::profile(&repo.name(), seq, e))?,
            );
        }
        Ok(self.bodies.as_ref().expect("populated above"))
    }
}

/// Publish every captured set under `work_dir/anchors/captured/` in ascending
/// sequence order, removing each file once its sequence is committed.
pub fn publish_pending(
    repo: &AnchorsRepo,
    work_dir: &Path,
    supply: &mut BodyProvider<'_>,
) -> Result<DrainReport, Error> {
    publish_pending_through(repo, work_dir, None, supply)
}

/// Publish every captured set under `work_dir/anchors/captured/` in ascending
/// sequence order, fetching missing bodies with `fetcher`.
pub fn publish_pending_fetching(
    repo: &AnchorsRepo,
    work_dir: &Path,
    fetcher: &fetch::Fetcher,
) -> Result<DrainReport, Error> {
    publish_pending_through_fetching(repo, work_dir, None, fetcher)
}

/// Publish captured sets under `work_dir/anchors/captured/` in ascending
/// sequence order up to `max_sequence` (or all when `None`), removing each file
/// once its sequence is committed.
pub fn publish_pending_through(
    repo: &AnchorsRepo,
    work_dir: &Path,
    max_sequence: Option<u64>,
    supply: &mut BodyProvider<'_>,
) -> Result<DrainReport, Error> {
    publish_pending_with(repo, work_dir, max_sequence, false, &mut |set, held| {
        Ok((supply(set, held)?, fetch::FetchReport::default()))
    })
}

/// Publish captured sets under `work_dir/anchors/captured/` up to
/// `max_sequence` (or all when `None`), fetching missing bodies with `fetcher`.
pub fn publish_pending_through_fetching(
    repo: &AnchorsRepo,
    work_dir: &Path,
    max_sequence: Option<u64>,
    fetcher: &fetch::Fetcher,
) -> Result<DrainReport, Error> {
    publish_pending_through_fetching_guarded(repo, work_dir, max_sequence, false, fetcher)
}

/// Publish captured sets under `work_dir/anchors/captured/` up to
/// `max_sequence` (or all when `None`), fetching missing bodies with `fetcher`.
///
/// When `backfill_required` is true and the repository is empty, keeps every
/// captured set in place and publishes nothing so the backfill can still seed
/// the lineage.
pub fn publish_pending_through_fetching_guarded(
    repo: &AnchorsRepo,
    work_dir: &Path,
    max_sequence: Option<u64>,
    backfill_required: bool,
    fetcher: &fetch::Fetcher,
) -> Result<DrainReport, Error> {
    publish_pending_with(
        repo,
        work_dir,
        max_sequence,
        backfill_required,
        &mut |set, held| {
            let out = fetcher.fetch_missing(set, held)?;
            Ok((out.bodies, out.report))
        },
    )
}

pub(crate) type ReportedProvider<'a> =
    dyn FnMut(&CapturedSet, &Bodies) -> Result<(Bodies, fetch::FetchReport), Error> + 'a;

fn publish_pending_with(
    repo: &AnchorsRepo,
    work_dir: &Path,
    max_sequence: Option<u64>,
    backfill_required: bool,
    supply: &mut ReportedProvider<'_>,
) -> Result<DrainReport, Error> {
    let dir = captured_dir(work_dir);
    let all_pending = list_captured_sets(&dir)?;
    if all_pending.is_empty() {
        return Ok(DrainReport::default());
    }
    let repo_name = repo.name();
    let marker = repository_marker_path(work_dir);
    if let Some(recorded) = read_repository_marker(&marker)? {
        if recorded != repo_name {
            return Err(Error::RepositoryMismatch {
                dir,
                recorded,
                target: repo_name,
            });
        }
    } else if matches!(repo, AnchorsRepo::Registry(_)) {
        write_repository_marker(&marker, &repo_name)?;
    }

    let eligible: Vec<(u64, PathBuf)> = all_pending
        .iter()
        .filter(|(seq, _)| max_sequence.is_none_or(|max| *seq <= max))
        .cloned()
        .collect();
    if eligible.is_empty() {
        return Ok(DrainReport::default());
    }

    let mut latest = repo
        .latest()?
        .map(|s| LatestState::from_pulled(s, &repo_name))
        .transpose()?;
    if backfill_required && latest.is_none() {
        info!(
            repository = %repo_name,
            pending = eligible.len(),
            "anchors repository is empty and anchors.backfill_required is true; keeping captured sets"
        );
        return Ok(DrainReport::default());
    }

    let mut report = DrainReport::default();
    for (file_seq, path) in &eligible {
        let set = read_captured_set(path)?;
        if set.sequence != *file_seq {
            return Err(Error::CapturedSequenceMismatch {
                path: path.clone(),
                expected: *file_seq,
                found: set.sequence,
            });
        }
        let seq_report = publish_one(repo, &set, &mut latest, supply)?;
        fs::remove_file(path).map_err(|e| Error::io(path, e))?;
        seq_report.log(&repo_name);
        report.sequences.push(seq_report);
    }
    if eligible.len() == all_pending.len() {
        match fs::remove_file(&marker) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::io(&marker, e)),
        }
    }
    Ok(report)
}

pub(crate) fn publish_one(
    repo: &AnchorsRepo,
    set: &CapturedSet,
    latest: &mut Option<LatestState>,
    supply: &mut ReportedProvider<'_>,
) -> Result<SequenceReport, Error> {
    let repo_name = repo.name();
    let seq = set.sequence;
    let magic = u64::from(set.network_magic);
    let expected = set.expected();

    if let Some(state) = latest.as_ref() {
        let found = read_position(&state.inscription.position)
            .map_err(|e| Error::profile(&repo_name, state.inscription.sequence, e))?
            .network_magic;
        if found != magic {
            return Err(Error::NetworkMismatch {
                repository: repo_name,
                expected: magic,
                found,
            });
        }
        let latest_seq = state.inscription.sequence;
        if latest_seq >= seq {
            let held = repo.pull_sequence(seq)?.ok_or_else(|| Error::MissingHeld {
                repository: repo_name.clone(),
                latest: latest_seq,
                sequence: seq,
            })?;
            let coverage = validate_held(&held, seq, magic, None, &expected, &repo_name)?;
            return Ok(SequenceReport::new(
                seq,
                Action::AcceptedHeld {
                    latest_moved: false,
                },
                &coverage,
                [0; 3],
                fetch::FetchReport::default(),
            ));
        }
        if latest_seq.checked_add(1) != Some(seq) {
            return Err(Error::Gap {
                repository: repo_name,
                latest: latest_seq,
                sequence: seq,
                distance: seq.saturating_sub(latest_seq).saturating_sub(1),
            });
        }
    }

    let previous = link_for(latest.as_ref().map(|s| &s.inscription), seq)
        .map_err(|e| Error::repo(&repo_name, seq, e))?;

    if let Some(held) = repo.pull_sequence(seq)? {
        let coverage = validate_held(&held, seq, magic, Some(previous), &expected, &repo_name)?;
        let inscription = held
            .read_inscription()
            .map_err(|e| Error::repo(&repo_name, seq, e))?;
        warn!(sequence = seq, repository = %repo_name, "anchors tag held under older latest: moving latest");
        repo.move_latest_to(seq)?;
        *latest = Some(LatestState {
            inscription,
            snapshot: Some(held),
            bodies: None,
        });
        return Ok(SequenceReport::new(
            seq,
            Action::AcceptedHeld { latest_moved: true },
            &coverage,
            [0; 3],
            fetch::FetchReport::default(),
        ));
    }

    if let Some(tip_bytes) = repo.tip_manifest(seq)? {
        let AnchorsRepo::Registry(reg) = repo else {
            unreachable!("tip_manifest only returns Some on a registry");
        };
        let (inscription, coverage) =
            finish_interrupted_tip(reg, &tip_bytes, seq, magic, previous, &expected)?;
        *latest = Some(LatestState {
            inscription,
            snapshot: None,
            bodies: None,
        });
        return Ok(SequenceReport::new(
            seq,
            Action::FinishedTip,
            &coverage,
            [0; 3],
            fetch::FetchReport::default(),
        ));
    }

    let mut bodies = Bodies::default();
    let mut carried = [0u64; 3];
    if let Some(state) = latest.as_mut() {
        let prev = state.bodies(repo)?;
        for kind in Kind::ALL {
            for (hash, body) in prev.of(kind) {
                if expected.contains(kind, hash) {
                    bodies.insert(kind, *hash, body.clone());
                    carried[kind as usize] += 1;
                }
            }
        }
    }
    let (extra, fetch_report) = supply(set, &bodies)?;
    for kind in Kind::ALL {
        for (hash, body) in extra.of(kind) {
            if !bodies.of(kind).contains_key(hash) {
                bodies.insert(kind, *hash, body.clone());
            }
        }
    }

    let sealed = repo.seal(magic, seq, previous, &expected, &bodies)?;
    let published_bodies = (sealed.dropped_oversized == 0).then(|| {
        let mut kept = Bodies::default();
        for kind in Kind::ALL {
            for (hash, body) in bodies.of(kind) {
                if expected.contains(kind, hash) {
                    kept.insert(kind, *hash, body.clone());
                }
            }
        }
        kept
    });
    *latest = Some(LatestState {
        inscription: sealed.inscription,
        snapshot: None,
        bodies: published_bodies,
    });
    Ok(SequenceReport::new(
        seq,
        Action::Published,
        &sealed.coverage,
        carried,
        fetch_report,
    ))
}

fn check_validated(
    inscription: &Inscription,
    report: Report,
    sequence: u64,
    network_magic: u64,
    expected_previous: Option<Option<Link>>,
) -> Result<Coverage, String> {
    if inscription.sequence != sequence {
        return Err(format!(
            "inscription sequence is {}, expected {sequence}",
            inscription.sequence
        ));
    }
    if let Some(expected_prev) = expected_previous {
        if inscription.previous != expected_prev {
            return Err(format!(
                "inscription predecessor is {:?}, expected {expected_prev:?}",
                inscription.previous
            ));
        }
    }
    if let Some(offending) = report.first_offending {
        return Err(offending.to_string());
    }
    let pos = report
        .position
        .ok_or_else(|| "validated snapshot reported no position".to_owned())?;
    if pos.network_magic != network_magic {
        return Err(format!(
            "snapshot network magic is {}, expected {network_magic}",
            pos.network_magic
        ));
    }
    Ok(report.coverage)
}

pub(crate) fn validate_held(
    held: &PulledSnapshot,
    sequence: u64,
    network_magic: u64,
    expected_previous: Option<Option<Link>>,
    expected: &Expected,
    repo: &str,
) -> Result<Coverage, Error> {
    let inscription = held
        .read_inscription()
        .map_err(|e| Error::repo(repo, sequence, e))?;
    let report = held
        .validate(expected)
        .map_err(|e| Error::profile(repo, sequence, e))?;
    check_validated(
        &inscription,
        report,
        sequence,
        network_magic,
        expected_previous,
    )
    .map_err(|reason| Error::invalid_held(repo, sequence, reason))
}

fn finish_interrupted_tip(
    registry: &Registry,
    tip_bytes: &[u8],
    sequence: u64,
    network_magic: u64,
    expected_previous: Option<Link>,
    expected: &Expected,
) -> Result<(Inscription, Coverage), Error> {
    let repo = registry.repository().to_string();
    let invalid = |reason: String| Error::invalid_tip(&repo, sequence, reason);

    let tip_manifest: Manifest =
        serde_json::from_slice(tip_bytes).map_err(|e| invalid(format!("malformed JSON: {e}")))?;
    if tip_manifest.schema_version != 2
        || tip_manifest.artifact_type.as_deref() != Some(ARTIFACT_TYPE)
        || tip_manifest.config.media_type != INSCRIPTION_MEDIA_TYPE
        || tip_manifest.config.urls.is_some()
        || tip_manifest.config.artifact_type.is_some()
        || !(0..=MANIFEST_SIZE_LIMIT as i64).contains(&tip_manifest.config.size)
    {
        return Err(invalid("tip manifest failed envelope check".to_owned()));
    }
    let config_digest: Digest = tip_manifest
        .config
        .digest
        .parse()
        .map_err(|e| invalid(format!("config digest: {e}")))?;

    let mut config_file = registry.pull_raw_blob(&tip_manifest.config).map_err(|e| {
        if e.is_blob_refusal() {
            invalid(format!("config blob refused: {e}"))
        } else {
            Error::repo(&repo, sequence, e)
        }
    })?;
    let mut config_bytes = Vec::with_capacity(tip_manifest.config.size.max(0) as usize);
    config_file
        .read_to_end(&mut config_bytes)
        .map_err(|e| Error::repo(&repo, sequence, stelae::Error::Io(e)))?;

    let inscription =
        Inscription::parse(&config_bytes).map_err(|e| invalid(format!("inscription: {e}")))?;
    let canonical = inscription
        .canonicalize()
        .map_err(|e| invalid(format!("inscription canonicalization: {e}")))?;
    if canonical != config_bytes {
        return Err(invalid("inscription blob is not canonical JSON".to_owned()));
    }
    let identity = inscription
        .digest()
        .map_err(|e| invalid(format!("inscription digest: {e}")))?;
    if identity != config_digest {
        return Err(invalid(format!(
            "config digest {config_digest} does not match inscription digest {identity}"
        )));
    }
    if inscription.tip.is_empty() {
        return Err(invalid(
            "tip manifest names an inscription with no tip layers".to_owned(),
        ));
    }
    let blobs = read_manifest(&tip_manifest, &inscription, Array::Tip)
        .map_err(|e| invalid(e.to_string()))?;
    let placed = inscription
        .tip
        .iter()
        .zip(&tip_manifest.layers)
        .map(|(described, layer)| (described.diff_id, layer.clone()))
        .collect();

    let reader = TipSnapshot {
        registry,
        inscription: inscription.clone(),
        blobs,
        placed,
    };
    let report = validate(&reader, expected).map_err(|e| Error::profile(&repo, sequence, e))?;
    let coverage = check_validated(
        &inscription,
        report,
        sequence,
        network_magic,
        Some(expected_previous),
    )
    .map_err(invalid)?;

    let diff_manifest = Manifest {
        schema_version: 2,
        media_type: Some(IMAGE_MANIFEST_MEDIA_TYPE.to_owned()),
        artifact_type: Some(ARTIFACT_TYPE.to_owned()),
        config: tip_manifest.config,
        layers: Vec::new(),
        subject: None,
        annotations: None,
    };
    let diff_bytes = manifest_bytes(&diff_manifest).map_err(|e| Error::repo(&repo, sequence, e))?;
    let seq_tag = sequence_tag_for(sequence, &repo)?;

    warn!(sequence, repository = %repo, %identity, "finishing interrupted anchors publish from tip");
    registry
        .put_manifest(&seq_tag, diff_bytes.clone())
        .map_err(|e| Error::repo(&repo, sequence, e))?;
    registry
        .put_manifest(AnchorsProfile.moving_tag(), diff_bytes)
        .map_err(|e| Error::repo(&repo, sequence, e))?;
    Ok((inscription, coverage))
}

fn sequence_tag_for(sequence: u64, repo: &str) -> Result<String, Error> {
    checked_tag_for_sequence(&AnchorsProfile, sequence).map_err(|e| Error::repo(repo, sequence, e))
}

fn tip_tag_for(sequence: u64, repo: &str) -> Result<String, Error> {
    tip_tag(&sequence_tag_for(sequence, repo)?).map_err(|e| Error::repo(repo, sequence, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(byte: u8) -> [u8; 32] {
        [byte; 32]
    }

    #[test]
    fn captured_set_round_trips_with_sorted_keys_and_urls() {
        let dir = tempfile::tempdir().unwrap();
        let path = captured_path(dir.path(), 42);
        let set = CapturedSet {
            network_magic: 2,
            sequence: 42,
            pools: BTreeMap::from([
                (
                    hash(0xbb),
                    BTreeSet::from([
                        "https://b.invalid/2".to_owned(),
                        "https://a.invalid/1".to_owned(),
                    ]),
                ),
                (hash(0x0a), BTreeSet::from(["https://z.invalid".to_owned()])),
            ]),
            dreps: BTreeMap::from([(hash(0x11), BTreeSet::from(["ipfs://cid".to_owned()]))]),
            proposals: BTreeMap::new(),
        };

        write_captured_set(&path, &set).unwrap();
        let raw = fs::read_to_string(&path).unwrap();
        assert!(
            raw.find(&hex::encode(hash(0x0a))).unwrap()
                < raw.find(&hex::encode(hash(0xbb))).unwrap()
        );
        assert!(
            raw.find("https://a.invalid/1").unwrap() < raw.find("https://b.invalid/2").unwrap()
        );
        assert_eq!(read_captured_set(&path).unwrap(), set);
        assert_eq!(
            list_captured_sets(&captured_dir(dir.path())).unwrap(),
            vec![(42, path)]
        );
    }

    #[test]
    fn read_captured_set_refuses_uppercase_or_short_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let bad_upper = dir.path().join("1.json");
        fs::write(
            &bad_upper,
            format!(
                r#"{{"network_magic":2,"sequence":1,"pools":{{"{}":["https://a"]}},"dreps":{{}},"proposals":{{}}}}"#,
                "AA".repeat(32)
            ),
        )
        .unwrap();
        assert!(matches!(
            read_captured_set(&bad_upper),
            Err(Error::MalformedCapturedSet { .. })
        ));

        let bad_short = dir.path().join("2.json");
        fs::write(
            &bad_short,
            r#"{"network_magic":2,"sequence":2,"pools":{"abcd":[]},"dreps":{},"proposals":{}}"#,
        )
        .unwrap();
        assert!(matches!(
            read_captured_set(&bad_short),
            Err(Error::MalformedCapturedSet { .. })
        ));
    }

    #[test]
    fn list_captured_sets_sorts_numerically_and_ignores_temp_dotfiles() {
        let dir = tempfile::tempdir().unwrap();
        let cap = captured_dir(dir.path());
        fs::create_dir_all(&cap).unwrap();
        fs::write(cap.join(".captured.partial"), b"partial").unwrap();
        for seq in [10u64, 2, 1] {
            let set = CapturedSet {
                network_magic: 2,
                sequence: seq,
                pools: BTreeMap::new(),
                dreps: BTreeMap::new(),
                proposals: BTreeMap::new(),
            };
            write_captured_set(&captured_path(dir.path(), seq), &set).unwrap();
        }
        let listed: Vec<u64> = list_captured_sets(&cap)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        assert_eq!(listed, vec![1, 2, 10]);
    }

    #[test]
    fn directory_work_dir_is_stable_across_creation_and_isolated_per_destination() {
        let dir = tempfile::tempdir().unwrap();
        let storage = dir.path().join("storage");
        let dest_a = dir.path().join("out-a");
        let dest_b = dir.path().join("out-b");

        let before = directory_work_dir(&storage, &dest_a);
        fs::create_dir_all(&dest_a).unwrap();
        let after = directory_work_dir(&storage, &dest_a);
        assert_eq!(before, after);
        assert_ne!(before, directory_work_dir(&storage, &dest_b));
        assert_ne!(captured_dir(&before), captured_dir(&storage));
    }

    #[test]
    fn run_summary_line_formats_published_and_failure_states() {
        let mut summary = RunSummary::default();
        assert_eq!(
            summary.summary_line(),
            "anchors: 0 sequences published, 0 failures"
        );
        summary.record_failure("registry refused 403");
        assert_eq!(
            summary.summary_line(),
            "anchors: 0 sequences published, 1 failure (last: registry refused 403)"
        );
        summary.record_published(SequenceReport {
            sequence: 5,
            action: Action::Published,
            pools: KindReport {
                expected: 3,
                present: 2,
                carried_over: 1,
            },
            dreps: KindReport::default(),
            proposals: KindReport::default(),
            fetch: fetch::FetchReport::default(),
        });
        assert_eq!(
            summary.summary_line(),
            "anchors: 1 sequence published (epoch-5: pools 2/3 [1 carried], dreps 0/0 [0 carried], proposals 0/0 [0 carried]), 1 failure (last: registry refused 403)"
        );

        let mut with_fetch = RunSummary::default();
        with_fetch.record_published(SequenceReport {
            sequence: 6,
            action: Action::Published,
            pools: KindReport {
                expected: 5,
                present: 2,
                carried_over: 1,
            },
            dreps: KindReport::default(),
            proposals: KindReport::default(),
            fetch: fetch::FetchReport {
                fetched: 1,
                failures: fetch::FailureCounts {
                    connection: 1,
                    http_status: 2,
                    hash_mismatch: 1,
                    size: 1,
                    refused_address: 1,
                },
                deadline_reached: true,
            },
        });
        assert_eq!(
            with_fetch.summary_line(),
            "anchors: 1 sequence published (epoch-6: pools 2/5 [1 carried], dreps 0/0 [0 carried], proposals 0/0 [0 carried]), 0 failures, fetch: 1 fetched, failures: connection=1 http_status=2 hash_mismatch=1 size=1 refused_address=1, deadline reached"
        );
    }
}
