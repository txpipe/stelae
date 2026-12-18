//! Whole-history `cardano.anchors` backfill from ready-made expected sets.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, BufRead as _, BufReader, Write as _},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use stelae_anchors::{body_hash, Bodies, Kind};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::{
    captured_dir,
    fetch::{self, FetchEvent, FetchReport, Fetcher, Target},
    list_captured_sets, parse_hex32, publish_one, read_captured_set, read_repository_marker,
    repository_marker_path, validate_held, Action, AnchorsRepo, CapturedSet, Error, KindReport,
    LatestState,
};
use crate::batch;

type BodyMap = HashMap<[u8; 32], Vec<u8>>;

pub fn state_dir(work_dir: &Path) -> PathBuf {
    work_dir.join("anchors").join("backfill")
}

pub fn journal_path(work_dir: &Path) -> PathBuf {
    state_dir(work_dir).join("journal.jsonl")
}

pub fn bodies_dir(work_dir: &Path) -> PathBuf {
    state_dir(work_dir).join("bodies")
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveredReport {
    pub used: u64,
    pub hash_mismatch: u64,
    pub unexpected: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackfillReport {
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub sequences_written: u64,
    pub sequences_resumed: u64,
    pub pools: KindReport,
    pub dreps: KindReport,
    pub proposals: KindReport,
    pub bodies_from_recovered: u64,
    pub bodies_from_fetching: u64,
    pub recovered: RecoveredReport,
    pub fetch: FetchReport,
}

impl BackfillReport {
    pub fn format_lines(&self) -> Vec<String> {
        let noun = if self.sequences_written == 1 {
            "sequence"
        } else {
            "sequences"
        };
        let mut lines = vec![
            format!(
                "anchors backfill: epoch-{} to epoch-{}, {} {noun} written, {} resumed",
                self.first_sequence,
                self.last_sequence,
                self.sequences_written,
                self.sequences_resumed,
            ),
            format!(
                "last sequence (epoch-{}): pools {}/{}, dreps {}/{}, proposals {}/{}",
                self.last_sequence,
                self.pools.present,
                self.pools.expected,
                self.dreps.present,
                self.dreps.expected,
                self.proposals.present,
                self.proposals.expected,
            ),
            format!(
                "bodies: {} from recovered, {} from fetching",
                self.bodies_from_recovered, self.bodies_from_fetching
            ),
            format!(
                "recovered files: {} used, {} hash mismatch, {} unexpected",
                self.recovered.used, self.recovered.hash_mismatch, self.recovered.unexpected,
            ),
        ];
        if !self.fetch.failures.is_empty() || self.fetch.deadline_reached {
            let mut s = format!("fetch: {} fetched", self.fetch.fetched);
            if !self.fetch.failures.is_empty() {
                s.push_str(&format!(", failures: {}", self.fetch.failures));
            }
            if self.fetch.deadline_reached {
                s.push_str(", deadline reached");
            }
            lines.push(s);
        }
        lines
    }
}

pub struct Options {
    pub sets_dir: PathBuf,
    pub recovered_dir: Option<PathBuf>,
    pub work_dir: PathBuf,
    pub network_magic: u32,
    pub through: Option<u64>,
    pub fetcher: Fetcher,
    pub cancel: CancellationToken,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum JournalLine {
    Url { url: String },
    Sequence { sequence: u64 },
}

#[derive(Default)]
struct JournalState {
    attempted_urls: HashSet<String>,
    published_sequences: BTreeSet<u64>,
    valid_len: u64,
    truncated_bytes: u64,
}

struct JournalWriter {
    path: PathBuf,
    file: File,
    len: u64,
    failed: bool,
}

impl JournalWriter {
    fn open(path: &Path) -> Result<Self, Error> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| Error::io(path, e))?;
        }
        let existed = path.exists();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| Error::io(path, e))?;
        if !existed {
            if let Some(parent) = path.parent() {
                batch::sync_dir(parent).map_err(|e| Error::io(path, e))?;
            }
        }
        let len = file.metadata().map_err(|e| Error::io(path, e))?.len();
        Ok(Self {
            path: path.to_path_buf(),
            file,
            len,
            failed: false,
        })
    }

    fn append(&mut self, line: &JournalLine) -> Result<(), Error> {
        if self.failed {
            return Err(Error::io(
                &self.path,
                io::Error::other("backfill journal append previously failed"),
            ));
        }
        let mut encoded = serde_json::to_vec(line).map_err(|e| Error::BackfillJournal {
            path: self.path.clone(),
            reason: e.to_string(),
        })?;
        encoded.push(b'\n');
        if let Err(e) = self.file.write_all(&encoded) {
            self.failed = true;
            let _ = self.file.set_len(self.len);
            return Err(Error::io(&self.path, e));
        }
        if let Err(e) = self.file.sync_data() {
            self.failed = true;
            return Err(Error::io(&self.path, e));
        }
        self.len += encoded.len() as u64;
        Ok(())
    }
}

fn read_journal(path: &Path) -> Result<JournalState, Error> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(JournalState::default()),
        Err(e) => return Err(Error::io(path, e)),
    };
    let mut reader = BufReader::new(file);
    let mut state = JournalState::default();
    let mut buf = Vec::new();
    let mut line_no = 0usize;
    loop {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(|e| Error::io(path, e))?;
        if n == 0 {
            break;
        }
        line_no += 1;
        if !buf.ends_with(b"\n") {
            // An unterminated final fragment comes from an interrupted append;
            // keep all earlier complete lines and let recovery truncate the tail.
            state.truncated_bytes = n as u64;
            break;
        }
        state.valid_len += n as u64;
        let trimmed = buf.trim_ascii();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_slice::<JournalLine>(trimmed).map_err(|e| {
            Error::BackfillJournal {
                path: path.to_path_buf(),
                reason: format!("line {line_no}: {e}"),
            }
        })? {
            JournalLine::Url { url } => {
                state.attempted_urls.insert(url);
            }
            JournalLine::Sequence { sequence } => {
                state.published_sequences.insert(sequence);
            }
        }
    }
    Ok(state)
}

fn truncate_journal(path: &Path, valid_len: u64) -> Result<(), Error> {
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|e| Error::io(path, e))?;
    file.set_len(valid_len).map_err(|e| Error::io(path, e))?;
    file.sync_all().map_err(|e| Error::io(path, e))
}

/// First deterministic difference between the live publisher's captured set
/// and the given backfill set at sequence `E`, comparing hashes and URLs.
pub fn first_set_difference(captured: &CapturedSet, given: &CapturedSet) -> Option<String> {
    if captured.network_magic != given.network_magic {
        return Some(format!(
            "network magic is {}, expected {}",
            given.network_magic, captured.network_magic
        ));
    }
    for kind in Kind::ALL {
        let (cap, giv) = (captured.of(kind), given.of(kind));
        let all_hashes: BTreeSet<&[u8; 32]> = cap.keys().chain(giv.keys()).collect();
        for hash in all_hashes {
            match (cap.get(hash), giv.get(hash)) {
                (Some(_), None) => {
                    return Some(format!(
                        "{kind} {} is in the captured set but missing from the given set",
                        hex::encode(hash)
                    ))
                }
                (None, Some(_)) => {
                    return Some(format!(
                        "{kind} {} is in the given set but missing from the captured set",
                        hex::encode(hash)
                    ))
                }
                (Some(c), Some(g)) if c != g => {
                    for url in c.iter().chain(g.iter()).collect::<BTreeSet<_>>() {
                        if !g.contains(url) {
                            return Some(format!("{kind} {} URL {url:?} is in the captured set but missing from the given set", hex::encode(hash)));
                        }
                        if !c.contains(url) {
                            return Some(format!("{kind} {} URL {url:?} is in the given set but missing from the captured set", hex::encode(hash)));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn load_recovered(
    dir: &Path,
    expected_hashes: &BTreeSet<[u8; 32]>,
) -> Result<(BodyMap, RecoveredReport), Error> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| Error::io(dir, e))? {
        let entry = entry.map_err(|e| Error::io(dir, e))?;
        let path = entry.path();
        let name = entry.file_name();
        let hash =
            name.to_str()
                .and_then(parse_hex32)
                .ok_or_else(|| Error::InvalidRecoveredFile {
                    path: path.clone(),
                    reason:
                        "file name must be 64 lowercase hexadecimal characters with no extension"
                            .to_owned(),
                })?;
        if !fs::metadata(&path)
            .map_err(|e| Error::io(&path, e))?
            .is_file()
        {
            return Err(Error::InvalidRecoveredFile {
                path,
                reason: "not a regular file".to_owned(),
            });
        }
        files.push((hash, path));
    }
    files.sort_by_key(|(h, _)| *h);
    let (mut bodies, mut report) = (HashMap::new(), RecoveredReport::default());
    for (hash, path) in files {
        let bytes = fs::read(&path).map_err(|e| Error::io(&path, e))?;
        if body_hash(&bytes) != hash {
            report.hash_mismatch += 1;
        } else if !expected_hashes.contains(&hash) {
            report.unexpected += 1;
        } else {
            report.used += 1;
            bodies.insert(hash, bytes);
        }
    }
    Ok((bodies, report))
}

fn load_cached_bodies(dir: &Path) -> Result<BodyMap, Error> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(e) => return Err(Error::io(dir, e)),
    };
    let mut bodies = HashMap::new();
    for entry in entries {
        let entry = entry.map_err(|e| Error::io(dir, e))?;
        let name = entry.file_name();
        let Some(hash) = name
            .to_str()
            .filter(|s| !s.starts_with('.'))
            .and_then(parse_hex32)
        else {
            continue;
        };
        let bytes = fs::read(entry.path()).map_err(|e| Error::io(entry.path(), e))?;
        if body_hash(&bytes) == hash {
            bodies.insert(hash, bytes);
        }
    }
    Ok(bodies)
}

fn persist_body(dir: &Path, hash: [u8; 32], body: &[u8]) -> Result<(), Error> {
    let target = dir.join(hex::encode(hash));
    if target.exists() {
        return Ok(());
    }
    fs::create_dir_all(dir).map_err(|e| Error::io(&target, e))?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".body.")
        .tempfile_in(dir)
        .map_err(|e| Error::io(&target, e))?;
    tmp.write_all(body).map_err(|e| Error::io(&target, e))?;
    tmp.as_file()
        .sync_all()
        .map_err(|e| Error::io(&target, e))?;
    tmp.persist(&target)
        .map_err(|e| Error::io(&target, e.error))?;
    batch::sync_dir(dir).map_err(|e| Error::io(&target, e))
}

fn read_checked_set(
    path: &Path,
    file_seq: u64,
    magic: u32,
    repo_name: &str,
) -> Result<CapturedSet, Error> {
    let set = read_captured_set(path)?;
    if set.sequence != file_seq {
        return Err(Error::CapturedSequenceMismatch {
            path: path.to_path_buf(),
            expected: file_seq,
            found: set.sequence,
        });
    }
    if set.network_magic != magic {
        return Err(Error::NetworkMismatch {
            repository: repo_name.to_owned(),
            expected: u64::from(magic),
            found: u64::from(set.network_magic),
        });
    }
    Ok(set)
}

/// Run the whole-history `cardano.anchors` backfill into `repo`.
pub fn run(repo: &AnchorsRepo, options: Options) -> Result<BackfillReport, Error> {
    let repo_name = repo.name();
    let cap_dir = captured_dir(&options.work_dir);
    let captured_list = list_captured_sets(&cap_dir)?;

    let check_marker = || -> Result<(), Error> {
        if let Some(recorded) = read_repository_marker(&repository_marker_path(&options.work_dir))?
        {
            if recorded != repo_name {
                return Err(Error::RepositoryMismatch {
                    dir: cap_dir.clone(),
                    recorded,
                    target: repo_name.clone(),
                });
            }
        }
        Ok(())
    };

    let read_sets_through = |bound: u64| -> Result<BTreeMap<u64, CapturedSet>, Error> {
        if !fs::metadata(&options.sets_dir)
            .map_err(|e| Error::io(&options.sets_dir, e))?
            .is_dir()
        {
            return Err(Error::io(
                &options.sets_dir,
                io::Error::new(io::ErrorKind::NotADirectory, "not a directory"),
            ));
        }
        let mut given = BTreeMap::new();
        for (file_seq, path) in list_captured_sets(&options.sets_dir)? {
            if file_seq <= bound {
                given.insert(
                    file_seq,
                    read_checked_set(&path, file_seq, options.network_magic, &repo_name)?,
                );
            }
        }
        Ok(given)
    };

    let (mut given, first, last_seq) = match options.through {
        Some(through_seq) => {
            if let Some(&(first_captured, _)) = captured_list.first() {
                return Err(Error::CapturedSetPresent {
                    dir: cap_dir,
                    sequence: first_captured,
                });
            }
            check_marker()?;
            let given = read_sets_through(through_seq)?;
            if !given.contains_key(&through_seq) {
                return Err(Error::MissingThroughSet {
                    dir: options.sets_dir.clone(),
                    sequence: through_seq,
                });
            }
            let Some(first) = given
                .range(..=through_seq)
                .find(|(_, s)| !s.is_empty())
                .map(|(&seq, _)| seq)
            else {
                return Err(Error::NoBackfillSets {
                    sequence: through_seq,
                });
            };
            for seq in first..=through_seq {
                if !given.contains_key(&seq) {
                    return Err(Error::SetGap {
                        dir: options.sets_dir.clone(),
                        missing: seq,
                        first,
                        end: through_seq,
                    });
                }
            }
            (given, first, through_seq)
        }
        None => {
            let Some(&(guard_seq, ref guard_path)) = captured_list.first() else {
                return Err(Error::NoCapturedSet { dir: cap_dir });
            };
            check_marker()?;
            let captured_e =
                read_checked_set(guard_path, guard_seq, options.network_magic, &repo_name)?;
            let given = read_sets_through(guard_seq)?;
            let given_e = given
                .get(&guard_seq)
                .ok_or_else(|| Error::MissingGuardSet {
                    dir: options.sets_dir.clone(),
                    sequence: guard_seq,
                })?;
            if let Some(difference) = first_set_difference(&captured_e, given_e) {
                return Err(Error::GuardSetMismatch {
                    sequence: guard_seq,
                    difference,
                });
            }
            let Some(first) = given
                .range(..guard_seq)
                .find(|(_, s)| !s.is_empty())
                .map(|(&seq, _)| seq)
            else {
                return Err(Error::NoBackfillSets {
                    sequence: guard_seq,
                });
            };
            for seq in first..=guard_seq {
                if !given.contains_key(&seq) {
                    return Err(Error::SetGap {
                        dir: options.sets_dir.clone(),
                        missing: seq,
                        first,
                        end: guard_seq,
                    });
                }
            }
            (given, first, guard_seq - 1)
        }
    };

    let publish_sets: Vec<CapturedSet> = (first..=last_seq)
        .map(|s| given.remove(&s).unwrap())
        .collect();
    let all_expected: BTreeSet<[u8; 32]> = publish_sets
        .iter()
        .flat_map(|s| Kind::ALL.into_iter().flat_map(|k| s.of(k).keys().copied()))
        .collect();
    let (recovered_bodies, recovered_report) = match &options.recovered_dir {
        Some(dir) => load_recovered(dir, &all_expected)?,
        None => (HashMap::new(), RecoveredReport::default()),
    };

    let mut latest_state = match repo.resolve_latest()? {
        Some((pulled, first_held)) => {
            if first_held != first {
                return Err(Error::LineageStartMismatch {
                    repository: repo_name,
                    found: first_held,
                    expected: first,
                });
            }
            let state = LatestState::from_pulled(pulled, &repo_name)?;
            let magic = stelae_anchors::read_position(&state.inscription.position)
                .map_err(|e| Error::profile(&repo_name, state.inscription.sequence, e))?
                .network_magic;
            if magic != u64::from(options.network_magic) {
                return Err(Error::NetworkMismatch {
                    repository: repo_name,
                    expected: u64::from(options.network_magic),
                    found: magic,
                });
            }
            Some(state)
        }
        None => None,
    };

    let jpath = journal_path(&options.work_dir);
    let journal = read_journal(&jpath)?;
    if let Some(&bad) = journal
        .published_sequences
        .iter()
        .find(|&&s| s < first || s > last_seq)
    {
        return Err(Error::BackfillJournal {
            path: jpath,
            reason: format!("journal records sequence {bad}, outside {first}..={last_seq}"),
        });
    }
    let last_journaled = journal.published_sequences.iter().next_back().copied();
    let held_latest = latest_state.as_ref().map(|s| s.inscription.sequence);
    if let Some(j) = last_journaled {
        if held_latest.is_none_or(|l| l < j) {
            return Err(Error::BackfillJournal {
                path: jpath,
                reason: format!(
                    "journal records sequence {j}, but repository latest is {held_latest:?}"
                ),
            });
        }
    }

    let resume_start = match last_journaled {
        None => Some(first),
        Some(s) => s.checked_add(1).filter(|&next| next <= last_seq),
    };
    let held_next = match held_latest {
        None => Some(first),
        Some(l) => l.checked_add(1).filter(|&next| next <= last_seq),
    };
    let gather_start = match (resume_start, held_next) {
        (Some(r), Some(h)) => Some(r.max(h)),
        _ => None,
    };
    if journal.truncated_bytes > 0 {
        warn!(
            path = %jpath.display(),
            discarded_bytes = journal.truncated_bytes,
            "discarding incomplete trailing backfill journal record"
        );
        truncate_journal(&jpath, journal.valid_len)?;
    }
    let bdir = bodies_dir(&options.work_dir);
    let mut fetched_bodies = load_cached_bodies(&bdir)?;
    let journal_writer = Arc::new(Mutex::new(JournalWriter::open(&jpath)?));

    let mut fetch_report = FetchReport::default();
    if let Some(gather_start) = gather_start {
        let mut by_target: BTreeMap<(Kind, [u8; 32]), BTreeSet<String>> = BTreeMap::new();
        for set in publish_sets.iter().filter(|s| s.sequence >= gather_start) {
            for kind in Kind::ALL {
                for (&hash, urls) in set.of(kind) {
                    let have = recovered_bodies.contains_key(&hash)
                        || fetched_bodies
                            .get(&hash)
                            .is_some_and(|b| b.len() <= fetch::max_bytes(kind));
                    if !have {
                        by_target
                            .entry((kind, hash))
                            .or_default()
                            .extend(urls.iter().cloned());
                    }
                }
            }
        }
        let targets: Vec<Target> = by_target
            .into_iter()
            .map(|((kind, hash), urls)| Target {
                kind,
                hash,
                urls: urls.into_iter().collect(),
            })
            .collect();
        if targets
            .iter()
            .any(|t| t.urls.iter().any(|u| !journal.attempted_urls.contains(u)))
        {
            let (obs_bodies, obs_journal) = (bdir.clone(), journal_writer.clone());
            let fetcher = options
                .fetcher
                .with_cancel(options.cancel.clone())
                .with_observer(Arc::new(move |event| match event {
                    FetchEvent::Body { hash, body } => persist_body(&obs_bodies, hash, body),
                    FetchEvent::UrlAttempted { url } => obs_journal
                        .lock()
                        .expect("journal lock")
                        .append(&JournalLine::Url {
                            url: url.to_owned(),
                        }),
                }));
            fetcher.mark_attempted(journal.attempted_urls.iter().cloned());
            let out = fetcher.fetch(&targets)?;
            fetch_report = out.report;
            for kind in Kind::ALL {
                for (&hash, body) in out.bodies.of(kind) {
                    fetched_bodies.entry(hash).or_insert_with(|| body.clone());
                }
            }
        }
    }

    let mut fetched_usable = BTreeSet::new();
    for set in &publish_sets {
        for kind in Kind::ALL {
            for hash in set.of(kind).keys() {
                if !recovered_bodies.contains_key(hash)
                    && fetched_bodies
                        .get(hash)
                        .is_some_and(|b| b.len() <= fetch::max_bytes(kind))
                {
                    fetched_usable.insert(*hash);
                }
            }
        }
    }

    let (mut sequences_written, mut sequences_resumed) = (
        0u64,
        resume_start.map_or(publish_sets.len() as u64, |r| r.saturating_sub(first)),
    );
    let mut last_kinds = None;
    if let Some(start) = resume_start {
        for set in publish_sets.iter().filter(|s| s.sequence >= start) {
            if options.cancel.is_cancelled() {
                return Err(Error::FetchCancelled);
            }
            let seq_report = publish_one(repo, set, &mut latest_state, &mut |s, carried| {
                let mut extra = Bodies::default();
                for kind in Kind::ALL {
                    for hash in s.of(kind).keys().filter(|h| carried.get(kind, h).is_none()) {
                        if let Some(body) = recovered_bodies.get(hash).or_else(|| {
                            fetched_bodies
                                .get(hash)
                                .filter(|b| b.len() <= fetch::max_bytes(kind))
                        }) {
                            extra.insert(kind, *hash, body.clone());
                        }
                    }
                }
                Ok((extra, FetchReport::default()))
            })?;
            journal_writer
                .lock()
                .expect("journal lock")
                .append(&JournalLine::Sequence {
                    sequence: set.sequence,
                })?;
            seq_report.log(&repo_name);
            match seq_report.action {
                Action::Published
                | Action::FinishedTip
                | Action::AcceptedHeld { latest_moved: true } => {
                    sequences_written += 1;
                }
                Action::AcceptedHeld {
                    latest_moved: false,
                } => sequences_resumed += 1,
            }
            if set.sequence == last_seq {
                last_kinds = Some([seq_report.pools, seq_report.dreps, seq_report.proposals]);
            }
        }
    }

    let [pools, dreps, proposals] = match last_kinds {
        Some(kinds) => kinds,
        None => {
            let last_set = publish_sets.last().expect("non-empty publish_sets");
            let held = repo
                .pull_sequence(last_seq)?
                .ok_or_else(|| Error::MissingHeld {
                    repository: repo_name.clone(),
                    latest: latest_state
                        .as_ref()
                        .map_or(last_seq, |s| s.inscription.sequence),
                    sequence: last_seq,
                })?;
            let cov = validate_held(
                &held,
                last_seq,
                u64::from(options.network_magic),
                None,
                &last_set.expected(),
                &repo_name,
            )?;
            Kind::ALL.map(|k| KindReport {
                expected: cov.of(k).expected,
                present: cov.of(k).present,
                carried_over: 0,
            })
        }
    };
    if bdir.exists() {
        let _ = fs::remove_dir_all(&bdir);
    }

    let report = BackfillReport {
        first_sequence: first,
        last_sequence: last_seq,
        sequences_written,
        sequences_resumed,
        pools,
        dreps,
        proposals,
        bodies_from_recovered: recovered_report.used,
        bodies_from_fetching: fetched_usable.len() as u64,
        recovered: recovered_report,
        fetch: fetch_report,
    };
    info!(
        first_sequence = report.first_sequence,
        last_sequence = report.last_sequence,
        sequences_written = report.sequences_written,
        sequences_resumed = report.sequences_resumed,
        bodies_from_recovered = report.bodies_from_recovered,
        bodies_from_fetching = report.bodies_from_fetching,
        "anchors backfill finished"
    );
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_recovers_partial_tail_and_supports_append_and_second_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let valid_prefix = concat!(
            "{\"kind\":\"sequence\",\"sequence\":2}\n",
            "{\"kind\":\"url\",\"url\":\"https://example.test/a\"}\n",
        );
        let partial_tail = "{\"kind\":\"url\",\"url\":\"https://example.test/b";
        fs::write(&path, format!("{valid_prefix}{partial_tail}")).unwrap();

        let state = read_journal(&path).unwrap();
        assert_eq!(state.published_sequences, BTreeSet::from([2]));
        assert_eq!(
            state.attempted_urls,
            HashSet::from(["https://example.test/a".to_owned()])
        );
        assert_eq!(state.valid_len, valid_prefix.len() as u64);
        assert_eq!(state.truncated_bytes, partial_tail.len() as u64);

        truncate_journal(&path, state.valid_len).unwrap();
        let mut writer = JournalWriter::open(&path).unwrap();
        writer
            .append(&JournalLine::Url {
                url: "https://example.test/b".to_owned(),
            })
            .unwrap();
        writer
            .append(&JournalLine::Sequence { sequence: 3 })
            .unwrap();
        drop(writer);

        let reread = read_journal(&path).unwrap();
        assert_eq!(reread.truncated_bytes, 0);
        assert_eq!(reread.published_sequences, BTreeSet::from([2, 3]));
        assert_eq!(
            reread.attempted_urls,
            HashSet::from([
                "https://example.test/a".to_owned(),
                "https://example.test/b".to_owned(),
            ])
        );
    }

    #[test]
    fn journal_recovers_partial_first_line_and_invalid_utf8_tail() {
        let dir = tempfile::tempdir().unwrap();
        let first_only = dir.path().join("first-only.jsonl");
        fs::write(&first_only, "{\"kind\":\"url\",\"url\":\"").unwrap();

        let state = read_journal(&first_only).unwrap();
        assert!(state.published_sequences.is_empty());
        assert!(state.attempted_urls.is_empty());
        assert_eq!(state.valid_len, 0);
        assert!(state.truncated_bytes > 0);
        truncate_journal(&first_only, state.valid_len).unwrap();
        let mut writer = JournalWriter::open(&first_only).unwrap();
        writer
            .append(&JournalLine::Sequence { sequence: 1 })
            .unwrap();
        assert_eq!(
            read_journal(&first_only).unwrap().published_sequences,
            BTreeSet::from([1])
        );

        let utf8_tail = dir.path().join("utf8-tail.jsonl");
        let prefix = b"{\"kind\":\"sequence\",\"sequence\":5}\n";
        let mut raw = prefix.to_vec();
        raw.extend_from_slice(&[0xff, 0xfe, 0x00]);
        fs::write(&utf8_tail, &raw).unwrap();

        let state = read_journal(&utf8_tail).unwrap();
        assert_eq!(state.published_sequences, BTreeSet::from([5]));
        assert_eq!(state.valid_len, prefix.len() as u64);
        assert_eq!(state.truncated_bytes, 3);
    }

    #[test]
    fn journal_refuses_malformed_interior_and_terminated_corrupt_lines() {
        let dir = tempfile::tempdir().unwrap();

        let interior = dir.path().join("interior.jsonl");
        fs::write(
            &interior,
            concat!(
                "{\"kind\":\"sequence\",\"sequence\":2}\n",
                "{\"kind\":\"url\",\"broken\n",
                "{\"kind\":\"url\",\"url\":\"https://example.test/a\"}\n",
            ),
        )
        .unwrap();
        assert!(matches!(
            read_journal(&interior),
            Err(Error::BackfillJournal { .. })
        ));

        let terminated_corrupt = dir.path().join("terminated-corrupt.jsonl");
        fs::write(
            &terminated_corrupt,
            concat!("{\"kind\":\"sequence\",\"sequence\":2}\n", "not-json\n",),
        )
        .unwrap();
        assert!(matches!(
            read_journal(&terminated_corrupt),
            Err(Error::BackfillJournal { .. })
        ));

        let interior_plus_partial = dir.path().join("interior-plus-partial.jsonl");
        fs::write(&interior_plus_partial, "not-json\n{\"kind\":\"url\":").unwrap();
        assert!(matches!(
            read_journal(&interior_plus_partial),
            Err(Error::BackfillJournal { .. })
        ));
    }

    #[test]
    fn journal_writer_refuses_appends_after_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.jsonl");
        let mut writer = JournalWriter::open(&path).unwrap();
        writer
            .append(&JournalLine::Sequence { sequence: 1 })
            .unwrap();
        let before = fs::read(&path).unwrap();
        writer.failed = true;
        assert!(writer
            .append(&JournalLine::Sequence { sequence: 2 })
            .is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}
