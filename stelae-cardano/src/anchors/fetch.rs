//! Off-chain metadata fetcher for `cardano.anchors`.
//!
//! Fetches missing anchor bodies over HTTP(S) and configured IPFS gateways,
//! enforcing public-only destination addresses on every connection and
//! redirect, per-kind size ceilings, blake2b-256 verification, bounded
//! concurrency (global and per host), per-run URL deduplication, and an
//! overall step deadline.

use std::{
    collections::{HashMap, HashSet},
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use reqwest::{redirect::Policy, StatusCode, Url};
use stelae_anchors::{body_hash, Bodies, Kind};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{timeout, timeout_at, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    anchors::{CapturedSet, Error},
    config::AnchorsFetchConfig,
};

pub const MAX_POOL_BODY_BYTES: usize = 512;
pub const MAX_GOVERNANCE_BODY_BYTES: usize = 3_000_000;
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
pub const MAX_REDIRECTS: usize = 3;
pub const MAX_CONCURRENT_FETCHES: usize = 16;
pub const MAX_CONCURRENT_PER_HOST: usize = 2;

/// Maximum byte length accepted for an anchor body of `kind`, matching Dolos.
pub const fn max_bytes(kind: Kind) -> usize {
    match kind {
        Kind::Pool => MAX_POOL_BODY_BYTES,
        Kind::Drep | Kind::Proposal => MAX_GOVERNANCE_BODY_BYTES,
    }
}

/// Cause of a failed off-chain anchor fetch attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FailureCause {
    Connection,
    HttpStatus,
    HashMismatch,
    Size,
    RefusedAddress,
}

/// Counts of failed URL attempts by cause.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FailureCounts {
    pub connection: u64,
    pub http_status: u64,
    pub hash_mismatch: u64,
    pub size: u64,
    pub refused_address: u64,
}

impl FailureCounts {
    pub fn record(&mut self, cause: FailureCause) {
        match cause {
            FailureCause::Connection => self.connection += 1,
            FailureCause::HttpStatus => self.http_status += 1,
            FailureCause::HashMismatch => self.hash_mismatch += 1,
            FailureCause::Size => self.size += 1,
            FailureCause::RefusedAddress => self.refused_address += 1,
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.connection += other.connection;
        self.http_status += other.http_status;
        self.hash_mismatch += other.hash_mismatch;
        self.size += other.size;
        self.refused_address += other.refused_address;
    }

    pub fn total(&self) -> u64 {
        self.connection + self.http_status + self.hash_mismatch + self.size + self.refused_address
    }

    pub fn is_empty(&self) -> bool {
        self.total() == 0
    }
}

impl fmt::Display for FailureCounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (name, count) in [
            ("connection", self.connection),
            ("http_status", self.http_status),
            ("hash_mismatch", self.hash_mismatch),
            ("size", self.size),
            ("refused_address", self.refused_address),
        ] {
            if count > 0 {
                if !first {
                    f.write_str(" ")?;
                }
                write!(f, "{name}={count}")?;
                first = false;
            }
        }
        if first {
            f.write_str("none")?;
        }
        Ok(())
    }
}

/// Summary of one fetch step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FetchReport {
    pub fetched: u64,
    pub failures: FailureCounts,
    pub deadline_reached: bool,
}

impl FetchReport {
    pub fn merge(&mut self, other: Self) {
        self.fetched += other.fetched;
        self.failures.merge(other.failures);
        self.deadline_reached |= other.deadline_reached;
    }
}

/// One missing anchor to fetch: its kind, expected blake2b-256 hash and
/// registered on-chain URLs in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub kind: Kind,
    pub hash: [u8; 32],
    pub urls: Vec<String>,
}

/// Verified bodies and counts returned by one fetch pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FetchOutput {
    pub bodies: Bodies,
    pub report: FetchReport,
    /// On-chain URLs whose attempt finished (succeeded or failed) before the
    /// deadline.
    pub attempted_urls: Vec<String>,
}

/// Incremental event emitted while fetching so a resumable caller can persist
/// tried URLs before outbound requests leave and verified bodies as they
/// arrive.
#[derive(Debug, Clone, Copy)]
pub enum FetchEvent<'a> {
    /// A verified body matching an expected hash was received.
    Body { hash: [u8; 32], body: &'a [u8] },
    /// An outbound request for `url` is about to be issued, or `url` was
    /// refused locally before any request was sent.
    UrlAttempted { url: &'a str },
}

/// Observer invoked as URLs are about to be requested and bodies are verified.
pub type FetchObserver = Arc<dyn Fn(FetchEvent<'_>) -> Result<(), Error> + Send + Sync>;

/// Test-only DNS lookup callback.
#[cfg(any(test, feature = "testing"))]
pub type DnsLookupFn = Arc<dyn Fn(&str) -> io::Result<Vec<IpAddr>> + Send + Sync>;

/// Test-only DNS override feeding resolved addresses through the real
/// public-address check unless a hostname is explicitly exempted.
#[cfg(any(test, feature = "testing"))]
#[derive(Clone, Default)]
pub struct TestDns {
    pub lookup: Option<DnsLookupFn>,
    pub exempt_hosts: HashMap<String, IpAddr>,
}

#[derive(Debug)]
struct RefusedAddressError;

impl fmt::Display for RefusedAddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("host has no public IP address")
    }
}

impl std::error::Error for RefusedAddressError {}

#[derive(Clone, Default)]
struct PublicDnsResolver {
    #[cfg(any(test, feature = "testing"))]
    allow_private: bool,
    #[cfg(any(test, feature = "testing"))]
    test_dns: TestDns,
}

impl PublicDnsResolver {
    fn allow_private(&self) -> bool {
        #[cfg(any(test, feature = "testing"))]
        {
            self.allow_private
        }
        #[cfg(not(any(test, feature = "testing")))]
        {
            false
        }
    }
}

impl reqwest::dns::Resolve for PublicDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().trim_end_matches('.').to_owned();
        let this = self.clone();

        Box::pin(async move {
            type BoxErr = Box<dyn std::error::Error + Send + Sync>;
            #[cfg(any(test, feature = "testing"))]
            if let Some(&ip) = this.test_dns.exempt_hosts.get(&host.to_ascii_lowercase()) {
                return Ok(Box::new(std::iter::once(SocketAddr::new(ip, 0))) as reqwest::dns::Addrs);
            }

            let resolved: Vec<SocketAddr> = {
                #[cfg(any(test, feature = "testing"))]
                if let Some(lookup) = &this.test_dns.lookup {
                    lookup(&host)
                        .map_err(|e| Box::new(e) as BoxErr)?
                        .into_iter()
                        .map(|ip| SocketAddr::new(ip, 0))
                        .collect()
                } else {
                    tokio::net::lookup_host((host.as_str(), 0))
                        .await
                        .map_err(|e| Box::new(e) as BoxErr)?
                        .collect()
                }
                #[cfg(not(any(test, feature = "testing")))]
                tokio::net::lookup_host((host.as_str(), 0))
                    .await
                    .map_err(|e| Box::new(e) as BoxErr)?
                    .collect()
            };

            if resolved.is_empty() {
                return Err(Box::new(io::Error::new(
                    io::ErrorKind::NotFound,
                    "host resolved to no addresses",
                )) as BoxErr);
            }
            let filtered: Vec<SocketAddr> = if this.allow_private() {
                resolved
            } else {
                resolved
                    .into_iter()
                    .filter(|a| is_public_ip(a.ip()))
                    .collect()
            };
            if filtered.is_empty() {
                return Err(Box::new(RefusedAddressError) as BoxErr);
            }
            Ok(Box::new(filtered.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CandidateAttempt {
    Settled,
    OversizeAt(usize),
}

struct SessionState {
    attempted_urls: HashSet<String>,
    attempted_candidates: HashMap<String, CandidateAttempt>,
    fetched_bodies: HashMap<[u8; 32], Vec<u8>>,
    remaining_budget: Duration,
}

impl SessionState {
    fn claim_candidate(&mut self, candidate_key: &str, fetch_limit: usize) -> bool {
        match self.attempted_candidates.get(candidate_key).copied() {
            None => {
                self.attempted_candidates
                    .insert(candidate_key.to_owned(), CandidateAttempt::Settled);
                true
            }
            Some(CandidateAttempt::OversizeAt(prev_limit)) if fetch_limit > prev_limit => {
                self.attempted_candidates
                    .insert(candidate_key.to_owned(), CandidateAttempt::Settled);
                true
            }
            Some(CandidateAttempt::Settled | CandidateAttempt::OversizeAt(_)) => false,
        }
    }

    fn record_candidate_oversize(&mut self, candidate_key: &str, fetch_limit: usize) {
        if fetch_limit < MAX_GOVERNANCE_BODY_BYTES {
            self.attempted_candidates.insert(
                candidate_key.to_owned(),
                CandidateAttempt::OversizeAt(fetch_limit),
            );
        }
    }
}

/// Run-scoped off-chain anchor fetcher.
///
/// Shares attempted URL state, verified bodies fetched so far, and remaining
/// fetch deadline budget across every sequence published in one run.
pub struct Fetcher {
    config: AnchorsFetchConfig,
    request_timeout: Duration,
    cancel: Option<CancellationToken>,
    observer: Option<FetchObserver>,
    resolver: PublicDnsResolver,
    client: Mutex<Option<reqwest::Client>>,
    session: Arc<Mutex<SessionState>>,
}

impl Fetcher {
    pub fn new(config: AnchorsFetchConfig) -> Self {
        let budget = Duration::from_secs(config.deadline_secs);
        Self {
            config,
            request_timeout: REQUEST_TIMEOUT,
            cancel: None,
            observer: None,
            resolver: PublicDnsResolver::default(),
            client: Mutex::new(None),
            session: Arc::new(Mutex::new(SessionState {
                attempted_urls: HashSet::new(),
                attempted_candidates: HashMap::new(),
                fetched_bodies: HashMap::new(),
                remaining_budget: budget,
            })),
        }
    }

    pub fn with_deadline(self, deadline: Duration) -> Self {
        self.session.lock().expect("session lock").remaining_budget = deadline;
        self
    }

    pub fn with_cancel(mut self, cancel: CancellationToken) -> Self {
        self.cancel = Some(cancel);
        self
    }

    /// Observe URL attempts before outbound requests leave and verified bodies
    /// as they arrive.
    pub fn with_observer(mut self, observer: FetchObserver) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Mark on-chain URLs as already tried so this fetcher skips them.
    pub fn mark_attempted(&self, urls: impl IntoIterator<Item = String>) {
        self.session
            .lock()
            .expect("session lock")
            .attempted_urls
            .extend(urls);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Test-only hook opening the public-address check for a local fixture.
    #[cfg(any(test, feature = "testing"))]
    pub fn allow_private_addresses(mut self) -> Self {
        self.resolver.allow_private = true;
        self
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn with_test_dns(mut self, test_dns: TestDns) -> Self {
        self.resolver.test_dns = test_dns;
        self
    }

    /// Fetch every expected hash in `set` that `held` does not already hold.
    pub fn fetch_missing(&self, set: &CapturedSet, held: &Bodies) -> Result<FetchOutput, Error> {
        self.fetch(&missing_targets(set, held))
    }

    /// Fetch verified bodies for `targets` synchronously.
    pub fn fetch(&self, targets: &[Target]) -> Result<FetchOutput, Error> {
        if targets.is_empty() {
            return Ok(FetchOutput::default());
        }
        let run = || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .map_err(|e| Error::Fetch(format!("building async runtime: {e}")))?;
            rt.block_on(self.fetch_async(targets))
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            std::thread::scope(|s| {
                s.spawn(run)
                    .join()
                    .unwrap_or_else(|_| Err(Error::Fetch("fetch worker panicked".to_owned())))
            })
        } else {
            run()
        }
    }

    fn client(&self) -> Result<reqwest::Client, Error> {
        let mut guard = self.client.lock().expect("client lock");
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }
        let built = reqwest::Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .user_agent(&self.config.user_agent)
            .dns_resolver(Arc::new(self.resolver.clone()))
            .build()
            .map_err(|e| Error::Fetch(format!("building HTTP client: {e}")))?;
        *guard = Some(built.clone());
        Ok(built)
    }

    /// Fetch verified bodies for `targets` within the remaining run budget.
    pub async fn fetch_async(&self, targets: &[Target]) -> Result<FetchOutput, Error> {
        let mut output = FetchOutput::default();
        let mut pending = Vec::new();
        let (budget, has_unattempted) = {
            let session = self.session.lock().expect("session lock");
            for target in targets {
                if let Some(body) = session.fetched_bodies.get(&target.hash) {
                    if body.len() <= max_bytes(target.kind) {
                        output.bodies.insert(target.kind, target.hash, body.clone());
                        continue;
                    }
                }
                pending.push(target.clone());
            }
            let any_new = pending
                .iter()
                .any(|t| t.urls.iter().any(|u| !session.attempted_urls.contains(u)));
            (session.remaining_budget, any_new)
        };

        if pending.is_empty() || !has_unattempted {
            output.report.fetched = output.bodies.len() as u64;
            return Ok(output);
        }
        if self
            .cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(Error::FetchCancelled);
        }
        if budget.is_zero() {
            output.report.fetched = output.bodies.len() as u64;
            output.report.deadline_reached = true;
            return Ok(output);
        }

        let mut expected_by_hash: HashMap<[u8; 32], Vec<Kind>> = HashMap::new();
        let mut candidate_max_bytes: HashMap<String, usize> = HashMap::new();
        for target in &pending {
            let cap = max_bytes(target.kind);
            let kinds = expected_by_hash.entry(target.hash).or_default();
            if !kinds.contains(&target.kind) {
                kinds.push(target.kind);
            }
            for raw_url in &target.urls {
                if let ResolvedUrl::Candidates { urls, .. } =
                    resolve_candidates(raw_url, &self.config.gateways)
                {
                    for candidate in urls {
                        let key = candidate_dedup_key(&candidate);
                        candidate_max_bytes
                            .entry(key)
                            .and_modify(|c| *c = (*c).max(cap))
                            .or_insert(cap);
                    }
                }
            }
        }

        let start = Instant::now();
        let deadline_at = start + budget;
        let abort = CancellationToken::new();
        let ctx = Arc::new(FetchContext {
            client: self.client()?,
            gateways: self.config.gateways.clone(),
            request_timeout: self.request_timeout,
            allow_private: self.resolver.allow_private(),
            global_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_FETCHES)),
            host_sems: Mutex::new(HashMap::new()),
            session: self.session.clone(),
            expected_by_hash,
            candidate_max_bytes,
            observer: self.observer.clone(),
            cancel: self.cancel.clone(),
            deadline_at,
            abort: abort.clone(),
            progress: Mutex::new(FetchProgress::default()),
        });

        let mut tasks = JoinSet::new();
        for target in pending {
            let ctx = ctx.clone();
            tasks.spawn(async move { fetch_target(ctx, target).await });
        }

        let mut cancelled = false;
        let mut task_error: Option<tokio::task::JoinError> = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = abort.cancelled() => None,
                _ = async {
                    match &self.cancel {
                        Some(token) => token.cancelled().await,
                        None => std::future::pending().await,
                    }
                } => { cancelled = true; None }
                res = timeout_at(deadline_at, tasks.join_next()) => Some(res),
            };
            match next {
                None => break,
                Some(Ok(Some(Ok(())))) => {}
                Some(Ok(Some(Err(err)))) => {
                    task_error = Some(err);
                    break;
                }
                Some(Ok(None)) => break,
                Some(Err(_)) => {
                    output.report.deadline_reached = true;
                    break;
                }
            }
        }
        abort.cancel();
        tasks.abort_all();
        while let Some(res) = tasks.join_next().await {
            if let Err(err) = res {
                if err.is_panic() && task_error.is_none() {
                    task_error = Some(err);
                }
            }
        }

        let elapsed = start.elapsed();
        let progress = match ctx.progress.lock() {
            Ok(mut guard) => std::mem::take(&mut *guard),
            Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
        };
        output.report.failures.merge(progress.failures);
        output.attempted_urls.extend(progress.attempted_urls);
        {
            let mut session = match self.session.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            session.remaining_budget = session.remaining_budget.saturating_sub(elapsed);
            for (hash, body) in progress.found_bodies {
                if let Some(kinds) = ctx.expected_by_hash.get(&hash) {
                    for &kind in kinds {
                        if body.len() <= max_bytes(kind) && output.bodies.get(kind, &hash).is_none()
                        {
                            output.bodies.insert(kind, hash, body.clone());
                        }
                    }
                }
                session.fetched_bodies.insert(hash, body);
            }
        }

        if let Some(err) = progress.observer_error {
            return Err(err);
        }
        if cancelled {
            return Err(Error::FetchCancelled);
        }
        if let Some(err) = task_error {
            return Err(Error::Fetch(format!("fetch worker task failed: {err}")));
        }
        output.report.fetched = output.bodies.len() as u64;
        Ok(output)
    }
}

/// Build missing fetch targets from `set` excluding bodies already in `held`.
pub fn missing_targets(set: &CapturedSet, held: &Bodies) -> Vec<Target> {
    [
        (Kind::Pool, &set.pools),
        (Kind::Drep, &set.dreps),
        (Kind::Proposal, &set.proposals),
    ]
    .into_iter()
    .flat_map(|(kind, entries)| {
        entries
            .iter()
            .filter(move |(hash, _)| held.get(kind, hash).is_none())
            .map(move |(hash, urls)| Target {
                kind,
                hash: *hash,
                urls: urls.iter().cloned().collect(),
            })
    })
    .collect()
}

#[derive(Default)]
struct FetchProgress {
    failures: FailureCounts,
    attempted_urls: Vec<String>,
    found_bodies: HashMap<[u8; 32], Vec<u8>>,
    observer_error: Option<Error>,
}

struct FetchContext {
    client: reqwest::Client,
    gateways: Vec<String>,
    request_timeout: Duration,
    allow_private: bool,
    global_sem: Arc<Semaphore>,
    host_sems: Mutex<HashMap<String, Arc<Semaphore>>>,
    session: Arc<Mutex<SessionState>>,
    expected_by_hash: HashMap<[u8; 32], Vec<Kind>>,
    candidate_max_bytes: HashMap<String, usize>,
    observer: Option<FetchObserver>,
    cancel: Option<CancellationToken>,
    deadline_at: Instant,
    abort: CancellationToken,
    progress: Mutex<FetchProgress>,
}

impl FetchContext {
    fn is_stopping(&self) -> bool {
        self.abort.is_cancelled()
            || self
                .cancel
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            || Instant::now() >= self.deadline_at
    }
}

enum CandidateResult {
    Ok(Vec<u8>),
    Failed(FailureCause),
    Aborted,
}

fn emit_event(ctx: &FetchContext, event: FetchEvent<'_>) -> bool {
    let Some(observer) = &ctx.observer else {
        return true;
    };
    if let Err(err) = observer(event) {
        let mut progress = ctx.progress.lock().expect("progress lock");
        if progress.observer_error.is_none() {
            progress.observer_error = Some(err);
        }
        ctx.abort.cancel();
        return false;
    }
    true
}

async fn fetch_target(ctx: Arc<FetchContext>, target: Target) {
    let kind_limit = max_bytes(target.kind);

    for raw_url in &target.urls {
        if ctx.is_stopping() {
            return;
        }
        {
            let progress = ctx.progress.lock().expect("progress lock");
            if progress
                .found_bodies
                .get(&target.hash)
                .is_some_and(|b| b.len() <= kind_limit)
            {
                return;
            }
        }
        if !ctx
            .session
            .lock()
            .expect("session lock")
            .attempted_urls
            .insert(raw_url.clone())
        {
            continue;
        }
        let (urls, report_last) = match resolve_candidates(raw_url, &ctx.gateways) {
            other @ (ResolvedUrl::Refused | ResolvedUrl::NoGateways) => {
                let cause = match other {
                    ResolvedUrl::Refused => FailureCause::RefusedAddress,
                    _ => FailureCause::Connection,
                };
                {
                    let mut progress = ctx.progress.lock().expect("progress lock");
                    progress.failures.record(cause);
                    progress.attempted_urls.push(raw_url.clone());
                }
                if !emit_event(&ctx, FetchEvent::UrlAttempted { url: raw_url }) {
                    return;
                }
                continue;
            }
            ResolvedUrl::Candidates { urls, report_last } => (urls, report_last),
        };

        let mut reported = None;
        let mut tried_any = false;
        let mut url_emitted = false;
        for candidate in urls {
            if ctx.is_stopping() {
                return;
            }
            let candidate_key = candidate_dedup_key(&candidate);
            let fetch_limit = ctx
                .candidate_max_bytes
                .get(&candidate_key)
                .copied()
                .unwrap_or(kind_limit);
            if !ctx
                .session
                .lock()
                .expect("session lock")
                .claim_candidate(&candidate_key, fetch_limit)
            {
                continue;
            }
            tried_any = true;
            let cause =
                match fetch_candidate_url(&ctx, raw_url, &mut url_emitted, &candidate, fetch_limit)
                    .await
                {
                    CandidateResult::Aborted => return,
                    CandidateResult::Ok(body) => {
                        let actual = body_hash(&body);
                        if actual == target.hash && body.len() <= kind_limit {
                            if !emit_event(
                                &ctx,
                                FetchEvent::Body {
                                    hash: actual,
                                    body: &body,
                                },
                            ) {
                                return;
                            }
                            {
                                let mut progress = ctx.progress.lock().expect("progress lock");
                                progress.found_bodies.entry(actual).or_insert(body);
                                progress.attempted_urls.push(raw_url.clone());
                            }
                            if !url_emitted {
                                emit_event(&ctx, FetchEvent::UrlAttempted { url: raw_url });
                            }
                            return;
                        }
                        let oversize_for_kind = body.len() > kind_limit;
                        if ctx
                            .expected_by_hash
                            .get(&actual)
                            .is_some_and(|ks| ks.iter().any(|&k| body.len() <= max_bytes(k)))
                        {
                            if !emit_event(
                                &ctx,
                                FetchEvent::Body {
                                    hash: actual,
                                    body: &body,
                                },
                            ) {
                                return;
                            }
                            ctx.progress
                                .lock()
                                .expect("progress lock")
                                .found_bodies
                                .entry(actual)
                                .or_insert(body);
                        }
                        if oversize_for_kind {
                            FailureCause::Size
                        } else {
                            FailureCause::HashMismatch
                        }
                    }
                    CandidateResult::Failed(cause) => {
                        if cause == FailureCause::Size {
                            ctx.session
                                .lock()
                                .expect("session lock")
                                .record_candidate_oversize(&candidate_key, fetch_limit);
                        }
                        cause
                    }
                };
            if report_last || reported.is_none() {
                reported = Some(cause);
            }
        }
        if tried_any || reported.is_some() {
            {
                let mut progress = ctx.progress.lock().expect("progress lock");
                if tried_any {
                    progress.attempted_urls.push(raw_url.clone());
                }
                if let Some(cause) = reported {
                    progress.failures.record(cause);
                }
            }
            if tried_any
                && !url_emitted
                && !emit_event(&ctx, FetchEvent::UrlAttempted { url: raw_url })
            {
                return;
            }
        }
    }
}

async fn fetch_candidate_url(
    ctx: &FetchContext,
    raw_url: &str,
    url_emitted: &mut bool,
    initial_url: &str,
    max_bytes: usize,
) -> CandidateResult {
    let mut current = match Url::parse(initial_url) {
        Ok(url) => url,
        Err(_) => return CandidateResult::Failed(FailureCause::RefusedAddress),
    };
    let mut remaining = ctx.request_timeout;

    for hop in 0..=MAX_REDIRECTS {
        let host_key = match validate_http_url(&current, ctx.allow_private) {
            Ok(key) => key,
            Err(cause) => return CandidateResult::Failed(cause),
        };
        if remaining.is_zero() {
            return CandidateResult::Failed(FailureCause::Connection);
        }
        let host_sem = ctx
            .host_sems
            .lock()
            .expect("host_sems lock")
            .entry(host_key)
            .or_insert_with(|| Arc::new(Semaphore::new(MAX_CONCURRENT_PER_HOST)))
            .clone();
        let Ok(_host_permit) = host_sem.acquire_owned().await else {
            return CandidateResult::Failed(FailureCause::Connection);
        };
        let Ok(_global_permit) = ctx.global_sem.clone().acquire_owned().await else {
            return CandidateResult::Failed(FailureCause::Connection);
        };
        if ctx.is_stopping() {
            return CandidateResult::Aborted;
        }
        if !*url_emitted {
            // Persist the URL attempt before any bytes leave so an in-flight
            // interruption does not re-ask the origin on resume.
            if !emit_event(ctx, FetchEvent::UrlAttempted { url: raw_url }) {
                return CandidateResult::Aborted;
            }
            *url_emitted = true;
            if ctx.is_stopping() {
                return CandidateResult::Aborted;
            }
        }

        let hop_start = Instant::now();
        let response = match timeout(remaining, ctx.client.get(current.clone()).send()).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => return CandidateResult::Failed(classify_reqwest_error(err)),
            Err(_) => return CandidateResult::Failed(FailureCause::Connection),
        };

        let status = response.status();
        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) {
            let Some(location) = response.headers().get(reqwest::header::LOCATION) else {
                return CandidateResult::Failed(FailureCause::HttpStatus);
            };
            if hop == MAX_REDIRECTS {
                return CandidateResult::Failed(FailureCause::Connection);
            }
            let Ok(loc) = location.to_str() else {
                return CandidateResult::Failed(FailureCause::Connection);
            };
            current = match current.join(loc) {
                Ok(next) => next,
                Err(_) => return CandidateResult::Failed(FailureCause::Connection),
            };
            remaining = remaining.saturating_sub(hop_start.elapsed());
            continue;
        }
        if status != StatusCode::OK {
            return CandidateResult::Failed(FailureCause::HttpStatus);
        }

        let body_timeout = remaining.saturating_sub(hop_start.elapsed());
        if body_timeout.is_zero() {
            return CandidateResult::Failed(FailureCause::Connection);
        }
        return match timeout(body_timeout, read_limited_body(response, max_bytes)).await {
            Ok(Ok(body)) => CandidateResult::Ok(body),
            Ok(Err(cause)) => CandidateResult::Failed(cause),
            Err(_) => CandidateResult::Failed(FailureCause::Connection),
        };
    }

    CandidateResult::Failed(FailureCause::Connection)
}

async fn read_limited_body(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, FailureCause> {
    if response
        .content_length()
        .is_some_and(|n| n > max_bytes as u64)
    {
        return Err(FailureCause::Size);
    }
    let cap = response
        .content_length()
        .unwrap_or(0)
        .min(max_bytes as u64)
        .min(64 * 1024) as usize;
    let mut body = Vec::with_capacity(cap);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| FailureCause::Connection)?
    {
        if chunk.len() > max_bytes - body.len() {
            return Err(FailureCause::Size);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn classify_reqwest_error(error: reqwest::Error) -> FailureCause {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(err) = cur {
        if err.is::<RefusedAddressError>() {
            return FailureCause::RefusedAddress;
        }
        cur = err.source();
    }
    FailureCause::Connection
}

fn validate_http_url(url: &Url, allow_private: bool) -> Result<String, FailureCause> {
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(FailureCause::RefusedAddress);
    }
    let trimmed = url
        .host_str()
        .ok_or(FailureCause::RefusedAddress)?
        .trim_end_matches('.');
    if trimmed.is_empty() {
        return Err(FailureCause::RefusedAddress);
    }
    let literal = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if let Ok(ip) = literal.parse::<IpAddr>() {
        return if allow_private || is_public_ip(ip) {
            Ok(ip.to_string())
        } else {
            Err(FailureCause::RefusedAddress)
        };
    }
    let lower = trimmed.to_ascii_lowercase();
    if !allow_private && (lower == "localhost" || lower.ends_with(".localhost")) {
        return Err(FailureCause::RefusedAddress);
    }
    Ok(lower)
}

enum ResolvedUrl {
    Candidates {
        urls: Vec<String>,
        report_last: bool,
    },
    Refused,
    NoGateways,
}

fn candidate_dedup_key(candidate: &str) -> String {
    Url::parse(candidate)
        .map(String::from)
        .unwrap_or_else(|_| candidate.to_owned())
}

fn strip_prefix_ignore_ascii_case<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    s.get(..prefix.len())
        .filter(|head| head.eq_ignore_ascii_case(prefix))
        .and_then(|_| s.get(prefix.len()..))
}

fn resolve_candidates(raw_url: &str, gateways: &[String]) -> ResolvedUrl {
    let through = |path: &str| -> Vec<String> {
        gateways
            .iter()
            .map(|gw| format!("{}/ipfs/{path}", gw.trim_end_matches('/')))
            .collect()
    };

    if let Some(after_scheme) = strip_prefix_ignore_ascii_case(raw_url, "ipfs://") {
        let rest = after_scheme
            .strip_prefix("ipfs/")
            .unwrap_or(after_scheme)
            .trim_start_matches('/');
        if rest.is_empty() {
            return ResolvedUrl::Refused;
        }
        return if gateways.is_empty() {
            ResolvedUrl::NoGateways
        } else {
            ResolvedUrl::Candidates {
                urls: through(rest),
                report_last: true,
            }
        };
    }

    let Ok(parsed) = Url::parse(raw_url) else {
        return ResolvedUrl::Refused;
    };
    if (parsed.scheme() != "http" && parsed.scheme() != "https") || parsed.host().is_none() {
        return ResolvedUrl::Refused;
    }

    let Some(path) = ipfs_gateway_path(raw_url) else {
        return ResolvedUrl::Candidates {
            urls: vec![raw_url.to_owned()],
            report_last: false,
        };
    };
    let written = raw_url.split(['?', '#']).next().unwrap_or(raw_url);
    ResolvedUrl::Candidates {
        urls: std::iter::once(raw_url.to_owned())
            .chain(through(&path).into_iter().filter(|c| c != written))
            .collect(),
        report_last: false,
    }
}

/// The `<cid>[/<path>]` an HTTP(S) IPFS gateway URL names, matching Dolos.
fn ipfs_gateway_path(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if let Some(cid_path) = path.strip_prefix("ipfs/") {
        return (!cid_path.split('/').next().unwrap_or_default().is_empty())
            .then(|| cid_path.to_owned());
    }
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let (cid, domain) = host.split_once('.')?;
    if cid.is_empty()
        || !domain
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case("ipfs."))
    {
        return None;
    }
    Some(if path.is_empty() {
        cid.to_owned()
    } else {
        format!("{cid}/{path}")
    })
}

pub(crate) fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a == 10
        || (a == 100 && (64..=127).contains(&b))
        || a == 127
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4() {
        return is_public_ipv4(v4);
    }
    let [a, b, ..] = ip.segments();
    (a & 0xe000) == 0x2000
        && !(a == 0x2001 && b < 0x0200)
        && !(a == 0x2001 && b == 0x0db8)
        && a != 0x2002
        && !(a == 0x3fff && (b & 0xf000) == 0)
}

#[cfg(test)]
mod tests {
    use std::{
        net::TcpListener as StdTcpListener,
        sync::atomic::{AtomicUsize, Ordering},
        thread,
    };

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    type HandlerFn = Arc<
        dyn Fn(
                String,
                String,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + Send>>
            + Send
            + Sync,
    >;

    struct HttpFixture {
        addr: SocketAddr,
        hits: Arc<Mutex<HashMap<String, usize>>>,
        shutdown: CancellationToken,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl HttpFixture {
        fn start<F, Fut>(handler: F) -> Self
        where
            F: Fn(String, String) -> Fut + Send + Sync + 'static,
            Fut: std::future::Future<Output = Vec<u8>> + Send + 'static,
        {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let std_listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
            let addr = std_listener.local_addr().unwrap();
            std_listener.set_nonblocking(true).unwrap();
            let hits: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
            let hits_bg = hits.clone();
            let shutdown = CancellationToken::new();
            let stop = shutdown.clone();
            let handler: HandlerFn = Arc::new(move |path, req| Box::pin(handler(path, req)));

            let handle = thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
                    loop {
                        tokio::select! {
                            _ = stop.cancelled() => break,
                            accepted = listener.accept() => {
                                let Ok((mut stream, _)) = accepted else { break };
                                let hits = hits_bg.clone();
                                let handler = handler.clone();
                                tokio::spawn(async move {
                                    let mut buf = vec![0u8; 4096];
                                    let n = match stream.read(&mut buf).await {
                                        Ok(n) if n > 0 => n,
                                        _ => return,
                                    };
                                    let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                                    let path = req
                                        .lines()
                                        .next()
                                        .and_then(|l| l.split_whitespace().nth(1))
                                        .unwrap_or("/")
                                        .to_owned();
                                    *hits.lock().unwrap().entry(path.clone()).or_insert(0) += 1;
                                    let resp = handler(path, req).await;
                                    let _ = stream.write_all(&resp).await;
                                    let _ = stream.shutdown().await;
                                });
                            }
                        }
                    }
                });
            });

            Self {
                addr,
                hits,
                shutdown,
                handle: Some(handle),
            }
        }

        fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        fn hit_count(&self, path: &str) -> usize {
            self.hits.lock().unwrap().get(path).copied().unwrap_or(0)
        }
    }

    impl Drop for HttpFixture {
        fn drop(&mut self) {
            self.shutdown.cancel();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn http_response(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        out.extend_from_slice(body);
        out
    }

    fn test_fetcher(gateways: Vec<String>) -> Fetcher {
        let _ = rustls::crypto::ring::default_provider().install_default();
        Fetcher::new(AnchorsFetchConfig {
            gateways,
            user_agent: "stelae-test-agent/1".to_owned(),
            deadline_secs: 30,
        })
        .allow_private_addresses()
    }

    #[test]
    fn good_body_wrong_body_and_second_url_fallback() {
        let good = br#"{"name":"good-pool"}"#.to_vec();
        let good_hash = body_hash(&good);
        let second = br#"{"name":"second-url-pool"}"#.to_vec();
        let second_hash = body_hash(&second);
        let expected_wrong = body_hash(b"expected-something-else");

        let seen_ua: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let seen_ua_bg = seen_ua.clone();
        let good_bg = good.clone();
        let second_bg = second.clone();

        let fixture = HttpFixture::start(move |path, req| {
            let seen_ua = seen_ua_bg.clone();
            let good = good_bg.clone();
            let second = second_bg.clone();
            async move {
                if let Some(line) = req
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("user-agent:"))
                {
                    *seen_ua.lock().unwrap() =
                        Some(line.split_once(':').unwrap().1.trim().to_owned());
                }
                match path.as_str() {
                    "/good" => http_response("200 OK", "", &good),
                    "/wrong" => http_response("200 OK", "", b"tampered"),
                    "/fail-first" => http_response("500 Internal Server Error", "", b"err"),
                    "/second-ok" => http_response("200 OK", "", &second),
                    _ => http_response("404 Not Found", "", b"missing"),
                }
            }
        });

        let fetcher = test_fetcher(Vec::new());
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: good_hash,
                    urls: vec![fixture.url("/good")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: expected_wrong,
                    urls: vec![fixture.url("/wrong")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: second_hash,
                    urls: vec![fixture.url("/fail-first"), fixture.url("/second-ok")],
                },
            ])
            .unwrap();

        assert_eq!(
            out.bodies.get(Kind::Pool, &good_hash),
            Some(good.as_slice())
        );
        assert_eq!(
            out.bodies.get(Kind::Pool, &second_hash),
            Some(second.as_slice())
        );
        assert!(out.bodies.get(Kind::Pool, &expected_wrong).is_none());
        assert_eq!(out.report.fetched, 2);
        assert_eq!(out.report.failures.hash_mismatch, 1);
        assert_eq!(out.report.failures.http_status, 1);
        assert_eq!(out.report.failures.connection, 0);
        assert_eq!(out.report.failures.size, 0);
        assert_eq!(out.report.failures.refused_address, 0);
        assert_eq!(
            seen_ua.lock().unwrap().as_deref(),
            Some("stelae-test-agent/1")
        );
    }

    #[test]
    fn oversize_is_refused_by_content_length_and_by_stream() {
        let exact_pool = vec![b'a'; MAX_POOL_BODY_BYTES];
        let exact_pool_hash = body_hash(&exact_pool);
        let over_pool = vec![b'b'; MAX_POOL_BODY_BYTES + 1];
        let over_pool_hash = body_hash(&over_pool);
        let over_stream_hash = body_hash(&vec![b'c'; MAX_POOL_BODY_BYTES + 1]);
        let medium_drep = vec![b'd'; 2048];
        let medium_drep_hash = body_hash(&medium_drep);
        let over_drep_hash = [0x99u8; 32];

        let exact_bg = exact_pool.clone();
        let over_bg = over_pool.clone();
        let drep_bg = medium_drep.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let exact = exact_bg.clone();
            let over = over_bg.clone();
            let drep = drep_bg.clone();
            async move {
                match path.as_str() {
                    "/exact-pool" => http_response("200 OK", "", &exact),
                    "/over-pool-cl" => http_response("200 OK", "", &over),
                    "/over-pool-stream" => {
                        let chunk = "c".repeat(MAX_POOL_BODY_BYTES + 1);
                        format!(
                            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
                             {:x}\r\n{chunk}\r\n0\r\n\r\n",
                            chunk.len()
                        )
                        .into_bytes()
                    }
                    "/medium-drep" => http_response("200 OK", "", &drep),
                    "/over-drep-cl" => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        MAX_GOVERNANCE_BODY_BYTES + 1
                    )
                    .into_bytes(),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let fetcher = test_fetcher(Vec::new());
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: exact_pool_hash,
                    urls: vec![fixture.url("/exact-pool")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: over_pool_hash,
                    urls: vec![fixture.url("/over-pool-cl")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: over_stream_hash,
                    urls: vec![fixture.url("/over-pool-stream")],
                },
                Target {
                    kind: Kind::Drep,
                    hash: medium_drep_hash,
                    urls: vec![fixture.url("/medium-drep")],
                },
                Target {
                    kind: Kind::Proposal,
                    hash: over_drep_hash,
                    urls: vec![fixture.url("/over-drep-cl")],
                },
            ])
            .unwrap();

        assert_eq!(
            out.bodies.get(Kind::Pool, &exact_pool_hash),
            Some(exact_pool.as_slice())
        );
        assert_eq!(
            out.bodies.get(Kind::Drep, &medium_drep_hash),
            Some(medium_drep.as_slice())
        );
        assert!(out.bodies.get(Kind::Pool, &over_pool_hash).is_none());
        assert!(out.bodies.get(Kind::Pool, &over_stream_hash).is_none());
        assert!(out.bodies.get(Kind::Proposal, &over_drep_hash).is_none());
        assert_eq!(out.report.fetched, 2);
        assert_eq!(out.report.failures.size, 3);
    }

    #[test]
    fn redirects_allow_three_and_refuse_loop_or_four() {
        let body = b"redirected-ok".to_vec();
        let hash = body_hash(&body);
        let body_bg = body.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let body = body_bg.clone();
            async move {
                match path.as_str() {
                    "/r3-0" => http_response("302 Found", "Location: /r3-1\r\n", b""),
                    "/r3-1" => http_response("301 Moved Permanently", "Location: /r3-2\r\n", b""),
                    "/r3-2" => http_response("307 Temporary Redirect", "Location: /r3-3\r\n", b""),
                    "/r3-3" => http_response("200 OK", "", &body),
                    "/loop-a" => http_response("302 Found", "Location: /loop-b\r\n", b""),
                    "/loop-b" => http_response("302 Found", "Location: /loop-a\r\n", b""),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let fetcher = test_fetcher(Vec::new());
        let loop_hash = [0x77u8; 32];
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash,
                    urls: vec![fixture.url("/r3-0")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: loop_hash,
                    urls: vec![fixture.url("/loop-a")],
                },
            ])
            .unwrap();

        assert_eq!(out.bodies.get(Kind::Pool, &hash), Some(body.as_slice()));
        assert!(out.bodies.get(Kind::Pool, &loop_hash).is_none());
        assert_eq!(out.report.failures.connection, 1);
    }

    #[test]
    fn slow_host_times_out_as_connection_failure() {
        let fast = b"fast".to_vec();
        let fast_hash = body_hash(&fast);
        let slow_hash = body_hash(b"slow");
        let fast_bg = fast.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let fast = fast_bg.clone();
            async move {
                if path == "/slow" {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    return http_response("200 OK", "", b"slow");
                }
                http_response("200 OK", "", &fast)
            }
        });

        let fetcher = test_fetcher(Vec::new()).with_request_timeout(Duration::from_millis(150));
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: fast_hash,
                    urls: vec![fixture.url("/fast")],
                },
                Target {
                    kind: Kind::Pool,
                    hash: slow_hash,
                    urls: vec![fixture.url("/slow")],
                },
            ])
            .unwrap();

        assert_eq!(
            out.bodies.get(Kind::Pool, &fast_hash),
            Some(fast.as_slice())
        );
        assert!(out.bodies.get(Kind::Pool, &slow_hash).is_none());
        assert_eq!(out.report.failures.connection, 1);
    }

    #[test]
    fn per_host_limit_caps_concurrent_fetches_at_two() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let in_flight_bg = in_flight.clone();
        let peak_bg = peak.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let in_flight = in_flight_bg.clone();
            let peak = peak_bg.clone();
            async move {
                let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(80)).await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                http_response("200 OK", "", path.as_bytes())
            }
        });

        let targets: Vec<Target> = (0..6)
            .map(|i| {
                let path = format!("/item-{i}");
                Target {
                    kind: Kind::Pool,
                    hash: body_hash(path.as_bytes()),
                    urls: vec![fixture.url(&path)],
                }
            })
            .collect();

        let fetcher = test_fetcher(Vec::new());
        let out = fetcher.fetch(&targets).unwrap();

        assert_eq!(out.report.fetched, 6);
        assert!(out.report.failures.is_empty());
        assert_eq!(peak.load(Ordering::SeqCst), MAX_CONCURRENT_PER_HOST);
    }

    #[test]
    fn deadline_passing_returns_completed_bodies_and_skips_aborted_urls_from_attempted() {
        let fast = b"arrived-in-time".to_vec();
        let fast_hash = body_hash(&fast);
        let slow_hash = body_hash(b"too-late");
        let fast_bg = fast.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let fast = fast_bg.clone();
            async move {
                if path == "/slow" {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    return http_response("200 OK", "", b"too-late");
                }
                http_response("200 OK", "", &fast)
            }
        });

        let fast_url = fixture.url("/fast");
        let slow_url = fixture.url("/slow");
        let fetcher = test_fetcher(Vec::new()).with_deadline(Duration::from_millis(200));
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: fast_hash,
                    urls: vec![fast_url.clone()],
                },
                Target {
                    kind: Kind::Pool,
                    hash: slow_hash,
                    urls: vec![slow_url.clone()],
                },
            ])
            .unwrap();

        assert!(out.report.deadline_reached);
        assert_eq!(
            out.bodies.get(Kind::Pool, &fast_hash),
            Some(fast.as_slice())
        );
        assert!(out.bodies.get(Kind::Pool, &slow_hash).is_none());
        assert!(out.attempted_urls.contains(&fast_url));
        assert!(!out.attempted_urls.contains(&slow_url));
    }

    #[test]
    fn ipfs_and_gateway_urls_resolve_through_configured_gateways() {
        let cid_body = b"ipfs-content".to_vec();
        let cid_hash = body_hash(&cid_body);
        let gw_body = b"gateway-fallback".to_vec();
        let gw_hash = body_hash(&gw_body);

        let cid_bg = cid_body.clone();
        let gw_bg = gw_body.clone();
        // Gateway 1 returns 503; Gateway 2 serves the bodies.
        let gw1 =
            HttpFixture::start(|_, _| async { http_response("503 Service Unavailable", "", b"") });
        let gw2 = HttpFixture::start(move |path, _| {
            let cid = cid_bg.clone();
            let gw = gw_bg.clone();
            async move {
                match path.as_str() {
                    "/ipfs/QmCaseSensitiveCid" => http_response("200 OK", "", &cid),
                    "/ipfs/QmFallbackCid/meta.json" => http_response("200 OK", "", &gw),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let fetcher = test_fetcher(vec![gw1.url(""), gw2.url("")]);
        let out = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Drep,
                    hash: cid_hash,
                    urls: vec!["ipfs://ipfs/QmCaseSensitiveCid".to_owned()],
                },
                Target {
                    kind: Kind::Proposal,
                    hash: gw_hash,
                    urls: vec![format!("{}/ipfs/QmFallbackCid/meta.json", gw1.url(""))],
                },
            ])
            .unwrap();

        assert_eq!(
            out.bodies.get(Kind::Drep, &cid_hash),
            Some(cid_body.as_slice())
        );
        assert_eq!(
            out.bodies.get(Kind::Proposal, &gw_hash),
            Some(gw_body.as_slice())
        );
        assert!(out.report.failures.is_empty());
        assert_eq!(gw1.hit_count("/ipfs/QmCaseSensitiveCid"), 1);
        assert_eq!(gw2.hit_count("/ipfs/QmCaseSensitiveCid"), 1);
        assert_eq!(gw2.hit_count("/ipfs/QmFallbackCid/meta.json"), 1);

        // With no gateways configured, ipfs:// fails with Connection.
        let no_gw = test_fetcher(Vec::new());
        let failed = no_gw
            .fetch(&[Target {
                kind: Kind::Drep,
                hash: cid_hash,
                urls: vec!["ipfs://QmCaseSensitiveCid".to_owned()],
            }])
            .unwrap();
        assert!(failed.bodies.is_empty());
        assert_eq!(failed.report.failures.connection, 1);
    }

    #[test]
    fn one_attempt_per_url_per_run_and_shared_url_satisfies_matching_hash() {
        let updated = b"new-body".to_vec();
        let new_hash = body_hash(&updated);
        let old_hash = body_hash(b"old-body");
        let updated_bg = updated.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let updated = updated_bg.clone();
            async move {
                match path.as_str() {
                    "/dead" => http_response("404 Not Found", "", b"gone"),
                    "/shared" => http_response("200 OK", "", &updated),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let dead_url = fixture.url("/dead");
        let shared_url = fixture.url("/shared");
        let dead_hash = [0x12u8; 32];

        let fetcher = test_fetcher(Vec::new());
        // First sequence: dead fails once; shared serves new_hash while both
        // old_hash and new_hash reference it.
        let first = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: dead_hash,
                    urls: vec![dead_url.clone()],
                },
                Target {
                    kind: Kind::Pool,
                    hash: old_hash,
                    urls: vec![shared_url.clone()],
                },
                Target {
                    kind: Kind::Pool,
                    hash: new_hash,
                    urls: vec![shared_url.clone()],
                },
            ])
            .unwrap();
        assert_eq!(
            first.bodies.get(Kind::Pool, &new_hash),
            Some(updated.as_slice())
        );
        assert!(first.bodies.get(Kind::Pool, &old_hash).is_none());
        assert_eq!(fixture.hit_count("/dead"), 1);
        assert_eq!(fixture.hit_count("/shared"), 1);

        // Second sequence in the same run: dead_url is NOT asked again, and
        // new_hash is satisfied from the run cache without re-fetching.
        let second = fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: dead_hash,
                    urls: vec![dead_url.clone()],
                },
                Target {
                    kind: Kind::Pool,
                    hash: new_hash,
                    urls: vec![shared_url.clone()],
                },
            ])
            .unwrap();
        assert_eq!(
            second.bodies.get(Kind::Pool, &new_hash),
            Some(updated.as_slice())
        );
        assert_eq!(fixture.hit_count("/dead"), 1);
        assert_eq!(fixture.hit_count("/shared"), 1);

        // A new run (new Fetcher) tries dead_url again, unless pre-marked.
        let next_run = test_fetcher(Vec::new());
        next_run.mark_attempted([shared_url.clone()]);
        let _ = next_run
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: dead_hash,
                    urls: vec![dead_url],
                },
                Target {
                    kind: Kind::Pool,
                    hash: new_hash,
                    urls: vec![shared_url],
                },
            ])
            .unwrap();
        assert_eq!(fixture.hit_count("/dead"), 2);
        assert_eq!(fixture.hit_count("/shared"), 1);
    }

    #[test]
    fn public_address_check_refuses_private_literals_schemes_dns_and_redirects() {
        let _ = rustls::crypto::ring::default_provider().install_default();

        // Bound loopback target that must NEVER receive a connection.
        let forbidden = StdTcpListener::bind("127.0.0.1:0").unwrap();
        forbidden.set_nonblocking(true).unwrap();
        let forbidden_addr = forbidden.local_addr().unwrap();

        // Redirector fixture reachable ONLY via exempt hostname `fixture.test`.
        let redir_ip = format!("Location: http://{forbidden_addr}/secret\r\n");
        let redir_dns = format!(
            "Location: http://private.example:{}/secret\r\n",
            forbidden_addr.port()
        );
        let redirector = HttpFixture::start(move |path, _| {
            let redir_ip = redir_ip.clone();
            let redir_dns = redir_dns.clone();
            async move {
                match path.as_str() {
                    "/to-ip" => http_response("302 Found", &redir_ip, b""),
                    "/to-dns" => http_response("302 Found", &redir_dns, b""),
                    "/to-file" => {
                        http_response("302 Found", "Location: file:///etc/passwd\r\n", b"")
                    }
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let mut exempt = HashMap::new();
        exempt.insert("fixture.test".to_owned(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        let dns = TestDns {
            lookup: Some(Arc::new(|host| match host {
                "private.example" => Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
                "private6.example" => Ok(vec![IpAddr::V6(Ipv6Addr::LOCALHOST)]),
                "rfc1918.example" => Ok(vec![IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))]),
                _ => Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain")),
            })),
            exempt_hosts: exempt,
        };

        // Public-address check stays IN PLACE (allow_private_addresses is NOT called).
        let fetcher = Fetcher::new(AnchorsFetchConfig {
            gateways: Vec::new(),
            ..Default::default()
        })
        .with_test_dns(dns);

        let refused_urls = vec![
            format!("http://{forbidden_addr}/literal-v4"),
            format!("http://2130706433:{}/decimal-v4", forbidden_addr.port()),
            "http://10.0.0.1/rfc1918".to_owned(),
            "http://169.254.169.254/latest/meta-data/".to_owned(),
            format!("http://[::1]:{}/literal-v6", forbidden_addr.port()),
            format!(
                "http://[::ffff:127.0.0.1]:{}/mapped-v6",
                forbidden_addr.port()
            ),
            format!("http://localhost:{}/localhost", forbidden_addr.port()),
            format!(
                "http://sub.localhost:{}/sub-localhost",
                forbidden_addr.port()
            ),
            "file:///etc/passwd".to_owned(),
            "ftp://example.com/meta.json".to_owned(),
            format!("http://private.example:{}/dns-v4", forbidden_addr.port()),
            format!("http://private6.example:{}/dns-v6", forbidden_addr.port()),
            "http://rfc1918.example/dns-10".to_owned(),
            format!("http://fixture.test:{}/to-ip", redirector.addr.port()),
            format!("http://fixture.test:{}/to-dns", redirector.addr.port()),
            format!("http://fixture.test:{}/to-file", redirector.addr.port()),
        ];

        let targets: Vec<Target> = refused_urls
            .iter()
            .enumerate()
            .map(|(i, url)| Target {
                kind: Kind::Pool,
                hash: [i as u8 + 1; 32],
                urls: vec![url.clone()],
            })
            .collect();

        let out = fetcher.fetch(&targets).unwrap();
        assert!(out.bodies.is_empty());
        assert_eq!(
            out.report.failures.refused_address,
            refused_urls.len() as u64
        );
        assert_eq!(out.report.failures.connection, 0);
        assert_eq!(out.report.failures.http_status, 0);
        assert_eq!(
            forbidden.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn malformed_unicode_url_is_refused_and_falls_back_to_valid_url() {
        let good = b"good".to_vec();
        let good_hash = body_hash(&good);
        let good_bg = good.clone();
        let fixture = HttpFixture::start(move |path, _| {
            let good = good_bg.clone();
            async move {
                match path.as_str() {
                    "/good" => http_response("200 OK", "", &good),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        let malformed = "a://éé".to_owned();
        let good_url = fixture.url("/good");
        let fetcher = test_fetcher(Vec::new());
        let out = fetcher
            .fetch(&[Target {
                kind: Kind::Pool,
                hash: good_hash,
                urls: vec![malformed.clone(), good_url.clone()],
            }])
            .unwrap();

        assert_eq!(
            out.bodies.get(Kind::Pool, &good_hash),
            Some(good.as_slice())
        );
        assert_eq!(out.report.fetched, 1);
        assert_eq!(out.report.failures.refused_address, 1);
        assert_eq!(out.report.failures.total(), 1);
        assert!(out.attempted_urls.contains(&malformed));
        assert!(out.attempted_urls.contains(&good_url));
    }

    #[test]
    fn gateway_alias_preserves_governance_size_cap_across_calls_and_within_batch() {
        let drep_body = vec![b'g'; 2048];
        let drep_hash = body_hash(&drep_body);
        let drep_bg = drep_body.clone();

        let gw = HttpFixture::start(move |path, _| {
            let body = drep_bg.clone();
            async move {
                match path.as_str() {
                    "/ipfs/QmAliasCid"
                    | "/ipfs/QmReverseCid"
                    | "/ipfs/QmBatchCid"
                    | "/ipfs/QmPoolOnlyCid" => http_response("200 OK", "", &body),
                    _ => http_response("404 Not Found", "", b""),
                }
            }
        });

        // Sequential calls: Pool claims ipfs:// first and rejects 2 KB as Size;
        // later DRep using the equivalent gateway URL still retrieves it, and a
        // third Proposal call serves from the run cache without another hit.
        let fetcher = test_fetcher(vec![gw.url("")]);
        let first = fetcher
            .fetch(&[Target {
                kind: Kind::Pool,
                hash: drep_hash,
                urls: vec!["ipfs://QmAliasCid".to_owned()],
            }])
            .unwrap();
        assert!(first.bodies.is_empty());
        assert_eq!(first.report.failures.size, 1);
        assert_eq!(gw.hit_count("/ipfs/QmAliasCid"), 1);

        let second = fetcher
            .fetch(&[Target {
                kind: Kind::Drep,
                hash: drep_hash,
                urls: vec![format!("{}/ipfs/QmAliasCid", gw.url(""))],
            }])
            .unwrap();
        assert_eq!(
            second.bodies.get(Kind::Drep, &drep_hash),
            Some(drep_body.as_slice())
        );
        assert!(second.report.failures.is_empty());
        assert_eq!(gw.hit_count("/ipfs/QmAliasCid"), 2);

        let third = fetcher
            .fetch(&[Target {
                kind: Kind::Proposal,
                hash: drep_hash,
                urls: vec![format!("{}/ipfs/QmAliasCid", gw.url(""))],
            }])
            .unwrap();
        assert_eq!(
            third.bodies.get(Kind::Proposal, &drep_hash),
            Some(drep_body.as_slice())
        );
        assert_eq!(gw.hit_count("/ipfs/QmAliasCid"), 2);

        // Reverse alias order: Pool hits gateway URL first, DRep follows via ipfs://.
        let rev_fetcher = test_fetcher(vec![gw.url("")]);
        let rev_pool = rev_fetcher
            .fetch(&[Target {
                kind: Kind::Pool,
                hash: drep_hash,
                urls: vec![format!("{}/ipfs/QmReverseCid", gw.url(""))],
            }])
            .unwrap();
        assert!(rev_pool.bodies.is_empty());
        assert_eq!(rev_pool.report.failures.size, 1);

        let rev_drep = rev_fetcher
            .fetch(&[Target {
                kind: Kind::Drep,
                hash: drep_hash,
                urls: vec!["ipfs://QmReverseCid".to_owned()],
            }])
            .unwrap();
        assert_eq!(
            rev_drep.bodies.get(Kind::Drep, &drep_hash),
            Some(drep_body.as_slice())
        );

        // Same-kind alias after Size is NOT retried; non-size failures are NOT
        // retried for governance either.
        let dedup_fetcher = test_fetcher(vec![gw.url("")]);
        let _ = dedup_fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: drep_hash,
                    urls: vec!["ipfs://QmPoolOnlyCid".to_owned()],
                },
                Target {
                    kind: Kind::Pool,
                    hash: [0x55u8; 32],
                    urls: vec!["ipfs://QmMissingCid".to_owned()],
                },
            ])
            .unwrap();
        let _ = dedup_fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: drep_hash,
                    urls: vec![format!("{}/ipfs/QmPoolOnlyCid", gw.url(""))],
                },
                Target {
                    kind: Kind::Drep,
                    hash: [0x55u8; 32],
                    urls: vec![format!("{}/ipfs/QmMissingCid", gw.url(""))],
                },
            ])
            .unwrap();
        assert_eq!(gw.hit_count("/ipfs/QmPoolOnlyCid"), 1);
        assert_eq!(gw.hit_count("/ipfs/QmMissingCid"), 1);

        // Within one batch, aliased Pool and DRep coordinate at resolved-candidate
        // scope: one HTTP GET serves DRep while Pool still refuses >512 B.
        let batch_fetcher = test_fetcher(vec![gw.url("")]);
        let batch = batch_fetcher
            .fetch(&[
                Target {
                    kind: Kind::Pool,
                    hash: drep_hash,
                    urls: vec!["ipfs://QmBatchCid".to_owned()],
                },
                Target {
                    kind: Kind::Drep,
                    hash: drep_hash,
                    urls: vec![format!("{}/ipfs/QmBatchCid", gw.url(""))],
                },
            ])
            .unwrap();
        assert!(batch.bodies.get(Kind::Pool, &drep_hash).is_none());
        assert_eq!(
            batch.bodies.get(Kind::Drep, &drep_hash),
            Some(drep_body.as_slice())
        );
        assert_eq!(gw.hit_count("/ipfs/QmBatchCid"), 1);
    }

    #[test]
    fn deadline_cancellation_retains_completed_failure_counts() {
        let fixture = HttpFixture::start(|path, _| async move {
            match path.as_str() {
                "/missing" => http_response("404 Not Found", "", b"gone"),
                "/slow" => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    http_response("200 OK", "", b"late")
                }
                _ => http_response("404 Not Found", "", b""),
            }
        });

        let missing_url = fixture.url("/missing");
        let slow_url = fixture.url("/slow");
        let fetcher = test_fetcher(Vec::new()).with_deadline(Duration::from_millis(150));
        let out = fetcher
            .fetch(&[Target {
                kind: Kind::Pool,
                hash: body_hash(b"late"),
                urls: vec![missing_url.clone(), slow_url.clone()],
            }])
            .unwrap();

        assert!(out.bodies.is_empty());
        assert!(out.report.deadline_reached);
        assert_eq!(fixture.hit_count("/missing"), 1);
        assert_eq!(out.report.failures.http_status, 1);
        assert!(out.attempted_urls.contains(&missing_url));
        assert!(!out.attempted_urls.contains(&slow_url));
    }

    #[test]
    fn observer_records_attempt_before_outbound_request_and_skips_queued_on_cancel() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let observed_in_handler = observed.clone();
        let cancel = CancellationToken::new();
        let cancel_in_handler = cancel.clone();
        let in_flight = Arc::new(AtomicUsize::new(0));
        let in_flight_handler = in_flight.clone();
        let recorded_before_request = Arc::new(AtomicBool::new(true));
        let recorded_check = recorded_before_request.clone();

        let fixture = HttpFixture::start(move |path, _| {
            let observed = observed_in_handler.clone();
            let cancel = cancel_in_handler.clone();
            let in_flight = in_flight_handler.clone();
            let recorded_check = recorded_check.clone();
            async move {
                let seen_before_request =
                    observed.lock().unwrap().iter().any(|u| u.ends_with(&path));
                if !seen_before_request {
                    recorded_check.store(false, Ordering::SeqCst);
                }
                if in_flight.fetch_add(1, Ordering::SeqCst) + 1 == MAX_CONCURRENT_PER_HOST {
                    cancel.cancel();
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
                http_response("200 OK", "", b"late")
            }
        });

        let urls = [
            fixture.url("/one"),
            fixture.url("/two"),
            fixture.url("/three"),
        ];
        let observed_cb = observed.clone();
        let fetcher = test_fetcher(Vec::new())
            .with_cancel(cancel)
            .with_observer(Arc::new(move |event| {
                if let FetchEvent::UrlAttempted { url } = event {
                    observed_cb.lock().unwrap().push(url.to_owned());
                }
                Ok(())
            }));

        let targets: Vec<Target> = urls
            .iter()
            .enumerate()
            .map(|(i, url)| Target {
                kind: Kind::Pool,
                hash: body_hash(&[i as u8]),
                urls: vec![url.clone()],
            })
            .collect();
        let err = fetcher.fetch(&targets).unwrap_err();
        assert!(matches!(err, Error::FetchCancelled), "{err:?}");
        assert!(
            recorded_before_request.load(Ordering::SeqCst),
            "observer must record UrlAttempted before the outbound HTTP request reaches the origin"
        );

        let observed = observed.lock().unwrap();
        let mut hit_urls = 0usize;
        let mut unhit_urls = 0usize;
        for (path, url) in [("/one", &urls[0]), ("/two", &urls[1]), ("/three", &urls[2])] {
            if fixture.hit_count(path) > 0 {
                hit_urls += 1;
                assert!(
                    observed.contains(url),
                    "in-flight interrupted URL {url} must be recorded before send"
                );
            } else {
                unhit_urls += 1;
                assert!(
                    !observed.contains(url),
                    "queued URL {url} that never sent must not be marked attempted"
                );
            }
        }
        assert_eq!(hit_urls, MAX_CONCURRENT_PER_HOST);
        assert_eq!(unhit_urls, 1);
    }
}
