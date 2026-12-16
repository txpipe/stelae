//! A snapshot in a registry, and the delta transfer that is the reason for it.
//!
//! The manifest's shape is frozen without a network in `tests/manifest.rs`,
//! with the protocol module that builds it. What lives here is the transport:
//!
//! - the unmarked tests need **no network**, and run in CI under
//!   `--all-features` like any other test;
//! - everything marked `#[ignore]` needs a **registry**, and spawns one:
//!   `docker run` of an OCI Distribution server, torn down on the way out. They
//!   are the ones that prove a snapshot survives the round trip, that the
//!   second push moves only what the registry lacks, and that neither direction
//!   holds a layer.
//!
//! Run the second kind with:
//!
//! ```text
//! cargo test -p stelae --all-features --test oci -- --ignored --nocapture
//! ```
//!
//! `STELAE_TEST_REGISTRY_IMAGE` chooses the server (default `registry:2`), so
//! the same suite can be pointed at another implementation — which is the only
//! way to find out whether a given registry accepts an OCI 1.1 `artifactType`.
//!
//! ## The fixture demands credentials
//!
//! Every registry this suite spawns is behind htpasswd, and every transport it
//! opens carries the pair. That is not incidental hardening: the registry this
//! transport is aimed at authenticates every request — access to a snapshot
//! repository is free and identity-less, and still credentialed — so a suite
//! that only ever spoke to an anonymous server would prove the round trip
//! against a server unlike the one it runs against.
//!
//! [`credentials_are_required`] is what keeps that honest. A server the fixture
//! does not know how to configure would run anonymous and every other test here
//! would pass regardless; that one fails instead, and says so.
//!
//! ## Running them over TLS
//!
//! The fixture speaks plaintext by default, which is enough for everything
//! about the *protocol* and evidence for nothing about the transport's crypto.
//! Set both of
//!
//! ```text
//! STELAE_TEST_REGISTRY_TLS_CERT=/abs/path/server.pem
//! STELAE_TEST_REGISTRY_TLS_KEY=/abs/path/server.key
//! ```
//!
//! and the same suite runs against the same server terminating TLS, with the
//! client verifying the certificate for real. The certificate has to cover
//! `127.0.0.1` — that is where the fixture publishes — and its issuer has to be
//! trusted by the process, which on Linux means `SSL_CERT_FILE` pointing at the
//! CA. Nothing here weakens verification to make a self-signed certificate
//! work: a suite that accepted any certificate would pass just as happily with
//! the handshake broken, which is the one thing this mode exists to detect.
//!
//! ## Pointing them at a deployment
//!
//! Set
//!
//! ```text
//! STELAE_TEST_REGISTRY_URL=oci.example.com
//! STELAE_TEST_REGISTRY_USER=publisher
//! STELAE_TEST_REGISTRY_PASSWORD=…
//! ```
//!
//! and the same suite runs against that registry instead of spawning one —
//! over TLS, no exceptions: a deployment is the one place plaintext has no
//! business. The docker knobs above are the container's and are ignored.
//!
//! A deployment persists between runs where a container never does, so every
//! fixture scopes its repositories under a fresh `staging/…` namespace — the
//! assertions written against an empty repository stay true, and a finished
//! run leaves its namespace to the deployment's own garbage collection.
//!
//! `STELAE_TEST_REGISTRY_PULL_USER` / `_PULL_PASSWORD` optionally name a
//! second pair, narrower by contract: expected to read a snapshot and be
//! refused a write, which is what [`the_read_only_pair_pulls_and_cannot_push`]
//! proves. The htpasswd fixture knows one pair, so that proof asks for a
//! deployment.

#![cfg(feature = "oci")]

use std::{
    alloc::System,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::{Duration, Instant},
};

use serde_json::json;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};

use stelae::{
    dir::SnapshotDir,
    frame::{encode, CanonicalCbor, Limits},
    inscription::{link_for, LayerDescriptor},
    manifest::{manifest_bytes, Manifest, DIFF_ID_ANNOTATION},
    oci::{Auth, Options, Registry, DEFAULT_ATTEMPTS, DEFAULT_READ_ATTEMPTS, DEFAULT_READ_DELAY},
    plan::Remaining,
    progress::{Event, Observer, Progress},
    Compression, Digest, Error, Inscription, LayerReader, LayerSpec, Profile, RecordSink,
    SnapshotReader, SnapshotWriter, TIP_SUFFIX,
};

mod fault_registry;

use fault_registry::{Fault, FaultRegistry};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// The envelope a Stelae snapshot's manifest carries, spelled out rather than
/// read from [`stelae::ARTIFACT_TYPE`], so moving the constant and the reader
/// together cannot pass these tests.
const SNAPSHOT_ENVELOPE: &str = "application/vnd.stelae.snapshot.v1";

/// The envelope identifier releases before v2 wrote. Refused, with no alias.
const RETIRED_ENVELOPE: &str = "application/vnd.stelae.stele.v1";

/// Held by every test that spawns a registry.
///
/// Two reasons, and the second is the one that would otherwise be found the
/// hard way: containers are expensive enough that starting five at once is
/// slower than starting them in turn, and the peak-allocation test reads a
/// *process-wide* counter, which cannot tell one test's allocations from
/// another's.
static SERIAL: Mutex<()> = Mutex::new(());

fn exclusive() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

const PROFILE_NAME: &str = "dev.example.toy";
const NOTES_MEDIA_TYPE: &str = "application/vnd.example.stelae.notes.v1+zstd";
const INDEX_MEDIA_TYPE: &str = "application/vnd.example.stelae.index.v1+zstd";
const COMPRESSION_LEVEL: i32 = 9;

/// The same profile the directory tests use, and for the same reason: if the
/// transport had absorbed an assumption from Dolos, a vendor publishing
/// chapters of notes would not be able to use it.
struct ToyProfile;

impl Profile for ToyProfile {
    fn name(&self) -> &str {
        PROFILE_NAME
    }

    fn version(&self) -> u64 {
        1
    }

    fn kinds(&self) -> &[&str] {
        &["notes", "index"]
    }

    fn layer_media_type(&self, kind: &str) -> Result<String, Error> {
        match kind {
            "notes" => Ok(NOTES_MEDIA_TYPE.to_owned()),
            "index" => Ok(INDEX_MEDIA_TYPE.to_owned()),
            other => Err(Error::UnknownLayerKind {
                profile: PROFILE_NAME.to_owned(),
                kind: other.to_owned(),
            }),
        }
    }

    fn tag_for_sequence(&self, sequence: u64) -> Result<String, Error> {
        Ok(format!("chapter-{sequence}"))
    }
}

// ---------------------------------------------------------------------------
// Records and scopes the toy profile writes
// ---------------------------------------------------------------------------

fn digest_of(byte: u8) -> Digest {
    Digest::from_bytes([byte; 32])
}

fn note_record(id: u64) -> CanonicalCbor {
    encode(|e| {
        e.array(2)?.u64(id)?.str("a note")?;
        Ok(())
    })
    .unwrap()
}

fn notes_scope(chapter: u64) -> (CanonicalCbor, serde_json::Value) {
    let header = encode(|e| {
        e.array(2)?.u64(chapter)?.str("notes")?;
        Ok(())
    })
    .unwrap();

    (header, json!({"chapter": chapter}))
}

fn index_scope(chapter: u64) -> (CanonicalCbor, serde_json::Value) {
    let header = encode(|e| {
        e.array(2)?.u64(chapter)?.str("index")?;
        Ok(())
    })
    .unwrap();

    (header, json!({"chapter": chapter, "sortedBy": "title"}))
}

// ---------------------------------------------------------------------------
// A registry the test spawns
// ---------------------------------------------------------------------------

/// The certificate the fixture hands the server, when the environment supplies
/// one.
///
/// Read from the environment rather than generated here, because the half that
/// matters is the one this process cannot do to itself: the issuer has to be
/// trusted *before* the first client is built, and on Linux that is
/// `SSL_CERT_FILE`, which is read once. A test that minted a certificate would
/// have nowhere to put its CA.
struct Tls {
    certificate: String,
    key: String,
}

impl Tls {
    fn from_env() -> Option<Self> {
        match (
            std::env::var("STELAE_TEST_REGISTRY_TLS_CERT"),
            std::env::var("STELAE_TEST_REGISTRY_TLS_KEY"),
        ) {
            (Ok(certificate), Ok(key)) if !certificate.is_empty() && !key.is_empty() => {
                Some(Self { certificate, key })
            }
            (Ok(_), _) | (_, Ok(_)) => {
                panic!("STELAE_TEST_REGISTRY_TLS_CERT and _KEY are set together or not at all")
            }
            _ => None,
        }
    }

    /// The `docker run` arguments that make the server terminate TLS.
    ///
    /// Single-file bind mounts, so the two may live in different directories
    /// and neither directory is exposed whole.
    fn docker_args(&self) -> Vec<String> {
        vec![
            "--volume".to_owned(),
            format!("{}:/tls/certificate.pem:ro", self.certificate),
            "--volume".to_owned(),
            format!("{}:/tls/key.pem:ro", self.key),
            "--env".to_owned(),
            "REGISTRY_HTTP_TLS_CERTIFICATE=/tls/certificate.pem".to_owned(),
            "--env".to_owned(),
            "REGISTRY_HTTP_TLS_KEY=/tls/key.pem".to_owned(),
        ]
    }
}

/// Install `ring` as the process-default crypto provider.
///
/// `oci.rs` documents this as the caller's job — the transport is built on
/// rustls with no provider wired in — so the suite does it explicitly. Doing
/// it here rather than relying on whatever a dependency might have installed
/// is the point: if the precondition were ever dropped from the transport's
/// documentation, this line is what would still be true.
fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();

    ONCE.call_once(|| {
        rustls::crypto::ring::default_provider()
            .install_default()
            .expect("nothing else installed a provider first");
    });
}

/// The credentials the fixture's registry demands.
///
/// A test credential, not a secret: it lives as long as one container.
/// [`HTPASSWD`] is the bcrypt encoding of this pair — `distribution` accepts no
/// other hash algorithm in an htpasswd file — so the two move together or not
/// at all.
const USER: &str = "stelae";
const PASSWORD: &str = "stelae-fixture";

const HTPASSWD: &str = "stelae:$2y$05$1Hb22zONvzLAj4WaYl34/uDWF5rDgQkS9MoewgRvsTlsNrusMYTW6\n";

/// zot's whole configuration, which is a file or nothing: it has no environment
/// equivalent, and the image's own default carries no auth.
const ZOT_CONFIG: &str = r#"{
  "distSpecVersion": "1.1.1",
  "storage": { "rootDirectory": "/var/lib/registry" },
  "http": {
    "address": "0.0.0.0",
    "port": "5000",
    "auth": { "htpasswd": { "path": "/auth/htpasswd" } }
  },
  "log": { "level": "warn" }
}
"#;

/// The registry under test: a container this suite spawned, or a deployment
/// the environment pointed it at.
///
/// `docker` rather than a library when it spawns one: the point of these tests
/// is that the client talks to a *real* registry, and a fake one written here
/// would only ever agree with this implementation's reading of the
/// specification. The remote arm is the same conviction carried further — the
/// registry the transport is actually aimed at, reached the way an operator
/// reaches it.
struct Fixture {
    server: Server,
    tls: bool,
}

/// Where [`Fixture`]'s registry lives.
enum Server {
    /// A container running an OCI Distribution server, removed when the
    /// fixture is dropped.
    Container {
        container: String,
        port: u16,
        /// The htpasswd file and the configuration naming it, held so they
        /// outlive the container that has them mounted.
        _auth: tempfile::TempDir,
    },
    /// A deployed registry, reached over TLS and never torn down.
    Remote {
        host: String,
        push_user: String,
        push_password: String,
        pull: Option<(String, String)>,
        /// This fixture's private corner of a registry that outlives it: a
        /// repository prefix no other run writes to.
        namespace: String,
    },
}

impl Fixture {
    fn spawn() -> Self {
        install_crypto_provider();

        if let Some(fixture) = Self::remote() {
            fixture.wait_until_ready();

            eprintln!(
                "registry: deployment on {}, TLS, basic auth as {:?}",
                fixture.address(),
                fixture.push_user(),
            );

            return fixture;
        }

        let image =
            std::env::var("STELAE_TEST_REGISTRY_IMAGE").unwrap_or_else(|_| "registry:2".to_owned());

        let tls = Tls::from_env();
        let auth = auth_dir();

        let mut args: Vec<String> = ["run", "--detach", "--rm", "--publish", "127.0.0.1::5000"]
            .iter()
            .map(|arg| (*arg).to_owned())
            .collect();

        if let Some(tls) = &tls {
            args.extend(tls.docker_args());
        }

        args.extend(auth_args(auth.path()));
        args.push(image.clone());

        let run = std::process::Command::new("docker")
            .args(&args)
            .output()
            .expect("docker is required to run the registry tests");

        assert!(
            run.status.success(),
            "docker run {image}: {}",
            String::from_utf8_lossy(&run.stderr)
        );

        let container = String::from_utf8(run.stdout).unwrap().trim().to_owned();

        let ports = std::process::Command::new("docker")
            .args(["port", &container, "5000/tcp"])
            .output()
            .expect("docker port");

        let mapped = String::from_utf8(ports.stdout).unwrap();
        let port = mapped
            .lines()
            .find_map(|line| line.rsplit(':').next())
            .and_then(|port| port.trim().parse::<u16>().ok())
            .unwrap_or_else(|| panic!("no published port in {mapped:?}"));

        let fixture = Self {
            server: Server::Container {
                container,
                port,
                _auth: auth,
            },
            tls: tls.is_some(),
        };

        fixture.wait_until_ready();

        eprintln!(
            "registry: {image} on {}, {}, basic auth as {USER:?}",
            fixture.address(),
            if fixture.tls { "TLS" } else { "plaintext" }
        );

        fixture
    }

    /// The deployment the environment names, if it names one.
    ///
    /// A fresh namespace per fixture, because a deployment persists where a
    /// container never does: two fixtures in one test are two namespaces, and
    /// two runs never share one.
    fn remote() -> Option<Self> {
        let host = std::env::var("STELAE_TEST_REGISTRY_URL").ok()?;

        let push_user = std::env::var("STELAE_TEST_REGISTRY_USER")
            .expect("STELAE_TEST_REGISTRY_URL is set, so _USER is too");
        let push_password = std::env::var("STELAE_TEST_REGISTRY_PASSWORD")
            .expect("STELAE_TEST_REGISTRY_URL is set, so _PASSWORD is too");

        let pull = match (
            std::env::var("STELAE_TEST_REGISTRY_PULL_USER"),
            std::env::var("STELAE_TEST_REGISTRY_PULL_PASSWORD"),
        ) {
            (Ok(user), Ok(password)) => Some((user, password)),
            (Ok(_), _) | (_, Ok(_)) => panic!(
                "STELAE_TEST_REGISTRY_PULL_USER and _PULL_PASSWORD are set \
                 together or not at all"
            ),
            _ => None,
        };

        static FIXTURES: AtomicUsize = AtomicUsize::new(0);

        let run = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let namespace = format!(
            "staging/{run:x}-{}",
            FIXTURES.fetch_add(1, Ordering::Relaxed)
        );

        Some(Self {
            server: Server::Remote {
                host,
                push_user,
                push_password,
                pull,
                namespace,
            },
            tls: true,
        })
    }

    fn address(&self) -> String {
        match &self.server {
            Server::Container { port, .. } => format!("127.0.0.1:{port}"),
            Server::Remote { host, .. } => host.clone(),
        }
    }

    /// Wait until the server answers a real request.
    ///
    /// A connect is *not* the readiness signal, however much it looks like one:
    /// Docker's port forwarder accepts on the published port from the moment
    /// the container exists and only then tries to reach the process inside, so
    /// a connect succeeds and the request that follows it dies as an incomplete
    /// message. That failure looks exactly like a registry rejecting the
    /// request, which is the wrong thing to conclude about a registry.
    ///
    /// So the probe is the client under test asking a repository nothing has
    /// ever been written to for its latest snapshot. `Ok(None)` is the answer
    /// only a registry that read the request can give — and under TLS it is
    /// reachable only through a handshake that verified, which makes the same
    /// call the readiness probe and the first assertion.
    fn wait_until_ready(&self) {
        for _ in 0..300 {
            if self
                .registry("stelae/readiness")
                .latest(&ToyProfile)
                .is_ok()
            {
                return;
            }

            std::thread::sleep(std::time::Duration::from_millis(100));
        }

        let refusal = self
            .registry("stelae/readiness")
            .latest(&ToyProfile)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();

        panic!(
            "the registry never answered on {}: {refusal}",
            self.address()
        );
    }

    fn registry(&self, repository: &str) -> Registry {
        self.registry_staging_in(repository, None)
    }

    /// Where `repository` lives on this fixture's registry: as named on a
    /// container, under the run's namespace on a deployment.
    fn path(&self, repository: &str) -> String {
        match &self.server {
            Server::Container { .. } => repository.to_owned(),
            Server::Remote { namespace, .. } => format!("{namespace}/{repository}"),
        }
    }

    /// The manifest stored under `tag`, exactly as the registry serves it.
    ///
    /// Through the registry client directly rather than through [`Registry`],
    /// so what a test reads here has not been through the reader under test.
    fn manifest_raw(&self, repository: &str, tag: &str) -> Vec<u8> {
        let (runtime, client, reference, auth) = self.raw(repository, tag);

        let (body, _digest) = runtime
            .block_on(client.pull_manifest_raw(
                &reference,
                &auth,
                &[oci_client::manifest::OCI_IMAGE_MEDIA_TYPE],
            ))
            .expect("the registry serves the manifest");

        body.to_vec()
    }

    /// Store `body` under `tag`, bypassing every check the writer makes.
    ///
    /// The way to put a manifest the writer would never produce in front of
    /// the real reader.
    fn put_manifest_raw(&self, repository: &str, tag: &str, body: Vec<u8>) {
        let (runtime, client, reference, auth) = self.raw(repository, tag);

        runtime.block_on(client.store_auth_if_needed(reference.resolve_registry(), &auth));
        runtime
            .block_on(client.push_manifest_raw(
                &reference,
                body,
                http::HeaderValue::from_static(oci_client::manifest::OCI_IMAGE_MEDIA_TYPE),
            ))
            .expect("the registry accepts the manifest");
    }

    fn raw(
        &self,
        repository: &str,
        tag: &str,
    ) -> (
        tokio::runtime::Runtime,
        oci_client::Client,
        oci_client::Reference,
        oci_client::secrets::RegistryAuth,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let client = oci_client::Client::new(oci_client::client::ClientConfig {
            protocol: if self.tls {
                oci_client::client::ClientProtocol::Https
            } else {
                oci_client::client::ClientProtocol::Http
            },
            ..Default::default()
        });

        let reference =
            oci_client::Reference::with_tag(self.address(), self.path(repository), tag.to_owned());

        let auth = match self.credentials() {
            Auth::Basic { user, password } => {
                oci_client::secrets::RegistryAuth::Basic(user, password)
            }
            Auth::Bearer(token) => oci_client::secrets::RegistryAuth::Bearer(token),
            Auth::Anonymous => oci_client::secrets::RegistryAuth::Anonymous,
        };

        (runtime, client, reference, auth)
    }

    /// The same transport, with the publish path's concurrency named.
    ///
    /// Only the tests whose subject is the concurrency itself set it; every
    /// other test in this file runs at the default, which is the arrangement
    /// the deployment uses.
    fn registry_at(&self, repository: &str, concurrency: usize) -> Registry {
        self.options(repository, |options| options.concurrency = concurrency)
    }

    /// Every transport in this file is built here, so that whether the fixture
    /// is speaking TLS — and which credentials it presents — is decided in
    /// exactly one place. A test that assembled its own [`Options`] to set a
    /// scratch directory would keep working against a plaintext fixture and
    /// quietly send `http://` at a TLS one.
    fn registry_staging_in(&self, repository: &str, scratch_dir: Option<PathBuf>) -> Registry {
        self.registry_as(repository, scratch_dir, self.credentials())
    }

    /// The pair the fixture's registry accepts writes under.
    fn credentials(&self) -> Auth {
        match &self.server {
            Server::Container { .. } => Auth::Basic {
                user: USER.to_owned(),
                password: PASSWORD.to_owned(),
            },
            Server::Remote {
                push_user,
                push_password,
                ..
            } => Auth::Basic {
                user: push_user.clone(),
                password: push_password.clone(),
            },
        }
    }

    /// The user [`credentials`](Self::credentials) authenticates as — what a
    /// test that presents the right name with the wrong password asks for.
    fn push_user(&self) -> &str {
        match &self.server {
            Server::Container { .. } => USER,
            Server::Remote { push_user, .. } => push_user,
        }
    }

    /// A second pair with narrower rights, where the registry has one.
    ///
    /// `None` against a container: htpasswd grants every authenticated pair
    /// the same thing, so there is no narrower pair to hand out.
    fn pull_credentials(&self) -> Option<Auth> {
        match &self.server {
            Server::Container { .. } => None,
            Server::Remote { pull, .. } => pull.as_ref().map(|(user, password)| Auth::Basic {
                user: user.clone(),
                password: password.clone(),
            }),
        }
    }

    fn registry_as(&self, repository: &str, scratch_dir: Option<PathBuf>, auth: Auth) -> Registry {
        self.open(repository, scratch_dir, auth, |_| {})
    }

    /// The fixture's own transport, with one thing about it changed.
    ///
    /// The knob the tests below reach for. Spelled as an edit rather than as
    /// another argument so that a test naming the concurrency does not also
    /// have to restate the credentials and the scheme this fixture decided.
    fn options(&self, repository: &str, set: impl FnOnce(&mut Options)) -> Registry {
        self.open(repository, None, self.credentials(), set)
    }

    fn open(
        &self,
        repository: &str,
        scratch_dir: Option<PathBuf>,
        auth: Auth,
        set: impl FnOnce(&mut Options),
    ) -> Registry {
        let repository = self.path(repository);

        let mut options = Options {
            insecure: !self.tls,
            scratch_dir,
            auth,
            ..Default::default()
        };

        set(&mut options);

        Registry::open(
            &format!("oci://{}/{repository}", self.address())
                .parse()
                .expect("the fixture named a usable repository"),
            options,
        )
        .unwrap()
    }
}

/// An htpasswd file, plus the configuration a registry that wants one in a file
/// rather than in the environment reads.
///
/// Returned as a directory the caller holds: the container has both mounted,
/// and a `TempDir` dropped early would unlink them out from under it.
fn auth_dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("a temporary directory for the htpasswd file");

    std::fs::write(dir.path().join("htpasswd"), HTPASSWD).expect("writing the htpasswd file");
    std::fs::write(dir.path().join("zot.json"), ZOT_CONFIG).expect("writing the zot config");

    dir
}

/// The `docker run` arguments that make a registry demand
/// [`USER`]/[`PASSWORD`].
///
/// **Both configurations, unconditionally, and no per-image branch.** The two
/// server families this suite is pointed at read their auth from different
/// places and each ignores the other's: `distribution` reads `REGISTRY_AUTH_*`
/// out of the environment and never opens `/etc/zot/config.json`, while `zot`
/// reads that file and knows nothing about `REGISTRY_*`. Applying both is
/// therefore not a guess about which image is running — it is the union of two
/// settings that cannot collide.
///
/// A registry that reads neither would run anonymous, which every other test
/// here would be perfectly happy with. [`credentials_are_required`] is what
/// notices.
fn auth_args(dir: &std::path::Path) -> Vec<String> {
    let path = |name: &str| dir.join(name).display().to_string();

    vec![
        "--volume".to_owned(),
        format!("{}:/auth/htpasswd:ro", path("htpasswd")),
        "--volume".to_owned(),
        format!("{}:/etc/zot/config.json:ro", path("zot.json")),
        "--env".to_owned(),
        "REGISTRY_AUTH=htpasswd".to_owned(),
        "--env".to_owned(),
        "REGISTRY_AUTH_HTPASSWD_REALM=stelae".to_owned(),
        "--env".to_owned(),
        "REGISTRY_AUTH_HTPASSWD_PATH=/auth/htpasswd".to_owned(),
    ]
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Server::Container { container, .. } = &self.server {
            let _ = std::process::Command::new("docker")
                .args(["rm", "--force", container])
                .output();
        }
    }
}

/// Write a small snapshot of the toy profile through any transport.
///
/// One layer handed over whole and one streamed into a sink, so both write
/// paths are exercised against whatever this is pointed at. `chapter` decides
/// what goes in the index layer, which is how the delta test makes two
/// snapshots that share a blob and differ in one.
fn write_snapshot<W: SnapshotWriter>(snapshot: &W, chapter: u64) -> Inscription {
    write_snapshot_fallibly(snapshot, chapter).unwrap()
}

/// The same publish, with every refusal handed back rather than unwrapped.
///
/// For the tests whose subject *is* a refusal. Split out rather than made the
/// only spelling because the twenty callers that expect a snapshot would each
/// grow an `.unwrap()` that says nothing, and the one that does not would stop
/// standing out.
fn write_snapshot_fallibly<W: SnapshotWriter>(
    snapshot: &W,
    chapter: u64,
) -> Result<Inscription, Error> {
    let (notes_header, notes_scope) = notes_scope(3);
    let (index_header, index_scope) = index_scope(chapter);

    let notes: Vec<CanonicalCbor> = (1..=3).map(note_record).collect();

    let written_notes = snapshot.write_layer(
        &ToyProfile,
        &LayerSpec::new("notes", notes_header, notes_scope),
        COMPRESSION_LEVEL,
        &notes,
    )?;

    let mut sink = snapshot.layer_sink(
        &ToyProfile,
        &LayerSpec::new("index", index_header, index_scope),
        COMPRESSION_LEVEL,
    )?;

    for id in 1..=chapter {
        sink.write_record(&note_record(id))?;
    }

    let written_index = sink.finish()?;

    let mut inscription = Inscription::new(
        &ToyProfile,
        chapter,
        json!({"chapter": chapter, "shelf": "east"}),
        json!({"noteWidth": 40}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    inscription.diff = vec![written_notes.descriptor];
    inscription.tip = vec![written_index.descriptor];

    snapshot.seal(&ToyProfile, &inscription)?;

    Ok(inscription)
}

/// Every record of every layer, read back through the streaming reader.
fn records_of<R: SnapshotReader>(snapshot: &R, inscription: &Inscription) -> Vec<Vec<Vec<u8>>> {
    let index = snapshot.blob_index().unwrap();

    inscription
        .layers()
        .map(|descriptor| {
            let mut reader = snapshot
                .stream_layer(&index, &ToyProfile, descriptor, Limits::default())
                .unwrap();

            let mut records = vec![reader.header().encode().unwrap().as_bytes().to_vec()];

            while let Some(record) = reader.next_record() {
                records.push(record.unwrap().to_vec());
            }

            // Only now is the layer proven: the identity digest covers every
            // byte, so nothing above was trustworthy until this returned.
            let digests = reader.finish().unwrap();
            assert_eq!(digests.diff_id, descriptor.diff_id);

            records
        })
        .collect()
}

/// Done criterion 1: a snapshot pushed to a registry and pulled back is the
/// same snapshot.
///
/// "The same" is checked against a directory rather than against itself: the
/// same records go into a `SnapshotDir` and into the registry, and the two are
/// compared on the inscription digest, on the identity of every layer, on the
/// compressed blob digest — the byte string the registry stores against the
/// byte string the directory names its file by — and on the records that come
/// back out.
#[test]
#[ignore = "spawns a registry"]
fn a_snapshot_survives_the_round_trip() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/roundtrip");

    let temp = tempfile::tempdir().unwrap();
    let directory = SnapshotDir::create(temp.path()).unwrap();

    let published = write_snapshot(&registry, 3);
    let on_disk = write_snapshot(&directory, 3);
    let from_disk = directory.pull_latest(&ToyProfile).unwrap();

    assert_eq!(published, on_disk, "one snapshot, two transports");
    println!(
        "identity: {} ({} layers)",
        published.digest().unwrap(),
        published.layers().count()
    );

    // Both tags resolve, and to the same snapshot.
    let latest = registry.pull_latest(&ToyProfile).unwrap();
    let by_sequence = registry
        .pull_sequence(&ToyProfile, published.sequence)
        .unwrap();

    assert_eq!(latest.read_inscription().unwrap(), published);
    assert_eq!(by_sequence.read_inscription().unwrap(), published);
    assert_eq!(
        latest.read_inscription().unwrap().digest().unwrap(),
        on_disk.digest().unwrap(),
    );

    // Both identity→blob maps came off manifests, the registry's and the ones
    // the directory holds. They agree blob for blob.
    let pulled_blobs = latest.blob_index().unwrap();
    let disk_blobs = from_disk.blob_index().unwrap();

    assert_eq!(pulled_blobs.len(), disk_blobs.len());

    for descriptor in published.layers() {
        assert_eq!(
            pulled_blobs.blob_for(&descriptor.diff_id),
            disk_blobs.blob_for(&descriptor.diff_id),
            "layer {:?} is a different blob in the registry",
            descriptor.kind,
        );
    }

    // And the records themselves.
    assert_eq!(
        records_of(&latest, &published),
        records_of(&from_disk, &on_disk),
        "layers differ record for record",
    );

    println!(
        "pulled {} layers, {} compressed bytes",
        published.layers().count(),
        latest.total_compressed_size(),
    );

    // The whole-snapshot figure is the per-layer one summed, which is what makes
    // the per-layer answer usable for a restore's remaining-download estimate:
    // a subset of the layers weighs a subset of the bytes, on the same scale.
    let index = latest.blob_index().unwrap();

    let summed: u64 = published
        .layers()
        .map(|layer| {
            latest
                .compressed_size(&index, layer)
                .unwrap()
                .expect("a pulled snapshot states every layer's compressed size")
        })
        .sum();

    assert_eq!(summed, latest.total_compressed_size());

    // A snapshot of another profile is refused before a layer is fetched.
    struct Other;
    impl Profile for Other {
        fn name(&self) -> &str {
            "com.acme.receipts"
        }
        fn version(&self) -> u64 {
            1
        }
        fn kinds(&self) -> &[&str] {
            &["receipts"]
        }
        fn layer_media_type(&self, kind: &str) -> Result<String, Error> {
            Ok(format!("application/vnd.acme.stelae.{kind}.v1+zstd"))
        }
        fn tag_for_sequence(&self, sequence: u64) -> Result<String, Error> {
            Ok(format!("r-{sequence}"))
        }
    }

    let err = registry.pull(&Other, "latest").unwrap_err();
    assert!(matches!(err, Error::UnknownProfile { .. }), "{err:?}");
}

/// What the writer stores is a Stelae snapshot's envelope, read back off the
/// registry byte for byte and through the reader.
#[test]
#[ignore = "spawns a registry"]
fn the_registry_holds_a_snapshot_envelope() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/envelope");

    let published = write_snapshot(&registry, 3);

    let raw: serde_json::Value =
        serde_json::from_slice(&fixture.manifest_raw("stelae/envelope", "latest")).unwrap();
    assert_eq!(raw["artifactType"], SNAPSHOT_ENVELOPE);

    let latest = registry.pull_latest(&ToyProfile).unwrap();
    assert_eq!(
        latest.manifest().artifact_type.as_deref(),
        Some(SNAPSHOT_ENVELOPE)
    );
    assert_eq!(latest.read_inscription().unwrap(), published);
}

/// A manifest bearing the retired envelope is refused by the real reader,
/// though everything else about it is a valid snapshot the registry holds.
#[test]
#[ignore = "spawns a registry"]
fn the_retired_envelope_is_refused_off_the_registry() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/retired");

    let published = write_snapshot(&registry, 3);
    let valid = registry
        .pull_latest(&ToyProfile)
        .unwrap()
        .manifest()
        .clone();

    // Only the envelope moves: the same config and layers, which the registry
    // already holds, under the moving tag.
    let mut retired = valid;
    retired.artifact_type = Some(RETIRED_ENVELOPE.to_owned());
    fixture.put_manifest_raw(
        "stelae/retired",
        "latest",
        manifest_bytes(&retired).unwrap(),
    );

    let raw: serde_json::Value =
        serde_json::from_slice(&fixture.manifest_raw("stelae/retired", "latest")).unwrap();
    assert_eq!(raw["artifactType"], RETIRED_ENVELOPE);

    let err = registry.pull_latest(&ToyProfile).unwrap_err();
    assert!(
        matches!(&err, Error::ManifestMismatch(m)
            if m.contains("artifactType is") && m.contains(RETIRED_ENVELOPE)),
        "{err:?}"
    );

    // The sequence tag still names the snapshot as written, so the refusal is
    // the envelope's and nothing else's.
    let by_sequence = registry
        .pull_sequence(&ToyProfile, published.sequence)
        .unwrap();
    assert_eq!(by_sequence.read_inscription().unwrap(), published);
}

/// A config whose claimed size no inscription could have is refused before the
/// reader reserves memory for it, by the snapshot reader and the raw one alike.
#[test]
#[ignore = "spawns a registry"]
fn a_config_claiming_an_impossible_size_is_refused_not_allocated() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/oversized");

    write_snapshot(&registry, 3);
    let valid = registry
        .pull_latest(&ToyProfile)
        .unwrap()
        .manifest()
        .clone();

    // The config blob the registry holds is the valid one; only the size the
    // manifest claims for it moves.
    let mut oversized = valid;
    oversized.config.size = i64::MAX;
    // Plain JSON, not `manifest_bytes`: RFC 8785 renders a number past 2^53 as
    // a float, which the registry would refuse before the reader saw it.
    fixture.put_manifest_raw(
        "stelae/oversized",
        "latest",
        serde_json::to_vec(&oversized).unwrap(),
    );

    let err = registry.pull_latest(&ToyProfile).unwrap_err();
    assert!(
        matches!(&err, Error::ManifestMismatch(m) if m.contains("config blob claims")),
        "{err:?}"
    );

    let err = registry.pull_raw("latest").unwrap_err();
    assert!(
        matches!(&err, Error::ManifestMismatch(m) if m.contains("config blob claims")),
        "{err:?}"
    );
}

/// The `diffId` annotations of a manifest's layers, in order.
fn annotated(manifest: &Manifest) -> Vec<String> {
    manifest
        .layers
        .iter()
        .map(|layer| layer.annotations.as_ref().unwrap()[DIFF_ID_ANNOTATION].clone())
        .collect()
}

/// The `diffId`s of a layer array, in order, as the annotations spell them.
fn diff_ids(layers: &[LayerDescriptor]) -> Vec<String> {
    layers
        .iter()
        .map(|layer| layer.diff_id.to_string())
        .collect()
}

/// A sequence is two manifests in the registry: the diff manifest under its
/// tag and the tip manifest under that tag plus `.tip`, both carrying the one
/// inscription blob as their config, and `latest` naming the diff manifest.
///
/// Read off the registry with its own client, so a registry that refused the
/// `.tip` tag, or stored either document differently, fails here.
#[test]
#[ignore = "spawns a registry"]
fn a_sequence_is_a_diff_and_a_tip_manifest_over_one_config() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/pair");

    let published = write_snapshot(&registry, 3);
    let tag = ToyProfile.tag_for_sequence(3).unwrap();
    let tip_tag = format!("{tag}{TIP_SUFFIX}");

    let diff_bytes = fixture.manifest_raw("stelae/pair", &tag);
    let tip_bytes = fixture.manifest_raw("stelae/pair", &tip_tag);

    assert_eq!(
        fixture.manifest_raw("stelae/pair", "latest"),
        diff_bytes,
        "latest is not the diff manifest"
    );

    let diff: Manifest = serde_json::from_slice(&diff_bytes).unwrap();
    let tip: Manifest = serde_json::from_slice(&tip_bytes).unwrap();

    // One config blob, the inscription, under both.
    assert_eq!(diff.config, tip.config);
    assert_eq!(diff.config.digest, published.digest().unwrap().to_string());
    assert_eq!(diff.artifact_type.as_deref(), Some(SNAPSHOT_ENVELOPE));
    assert_eq!(tip.artifact_type.as_deref(), Some(SNAPSHOT_ENVELOPE));

    // Each lists exactly its own array.
    assert_eq!(annotated(&diff), diff_ids(&published.diff));
    assert_eq!(annotated(&tip), diff_ids(&published.tip));

    // And the reader puts the two back together, by sequence and by latest.
    for snapshot in [
        registry.pull_sequence(&ToyProfile, 3).unwrap(),
        registry.pull_latest(&ToyProfile).unwrap(),
    ] {
        assert_eq!(manifest_bytes(snapshot.manifest()).unwrap(), diff_bytes);
        assert_eq!(
            manifest_bytes(snapshot.tip_manifest().unwrap()).unwrap(),
            tip_bytes
        );
        assert_eq!(snapshot.read_inscription().unwrap(), published);
        records_of(&snapshot, &published);
    }

    // A tag ending in the suffix names a tip manifest, never a snapshot.
    let err = registry.pull(&ToyProfile, &tip_tag).unwrap_err();
    assert!(matches!(err, Error::InvalidTag { .. }), "{err:?}");
}

/// A repository nested under another is a repository of its own: each holds
/// its own sequences, tips and moving tag, and reads back whole.
///
/// The layout decision 0080 publishes under, `cardano/<network>/<profile>`
/// beside the older `cardano/<network>`, here as `stelae/nest/inner` beside
/// `stelae/nest`.
#[test]
#[ignore = "spawns a registry"]
fn a_nested_repository_is_a_repository_of_its_own() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let outer = fixture.registry("stelae/nest");
    let inner = fixture.registry("stelae/nest/inner");

    let in_outer = write_snapshot(&outer, 3);
    let in_inner = write_snapshot(&inner, 4);

    for (registry, published) in [(&outer, &in_outer), (&inner, &in_inner)] {
        for snapshot in [
            registry.pull_latest(&ToyProfile).unwrap(),
            registry
                .pull_sequence(&ToyProfile, published.sequence)
                .unwrap(),
        ] {
            assert_eq!(snapshot.read_inscription().unwrap(), *published);
            assert!(snapshot.tip_manifest().is_some());
            records_of(&snapshot, published);
        }
    }

    // Neither holds the other's sequence, and each tells that from a fault.
    let err = outer.pull_sequence(&ToyProfile, 4).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
    let err = inner.pull_sequence(&ToyProfile, 3).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
}

/// A five-sequence chain resolves and restores off a real registry.
///
/// The walk reads one window from the head's link, which reaches below the
/// first sequence, so the registry's own answer for a tag it never held is
/// read as absence there and dropped.
#[test]
#[ignore = "spawns a registry"]
fn a_chain_resolves_off_the_registry() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/chain");
    let published = publish_lineage(&registry, 1, 5);

    for snapshot in [
        registry.resolve_latest(&ToyProfile).unwrap(),
        registry.resolve_sequence(&ToyProfile, 5).unwrap(),
    ] {
        let chain = snapshot.chain().unwrap();
        assert_eq!(chain.inscriptions(), &published[..]);

        let layers: Vec<LayerDescriptor> = chain.descriptors().cloned().collect();
        assert_eq!(restored(&snapshot, &layers), lineage_records(&published));
    }

    let err = registry.resolve_sequence(&ToyProfile, 9).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
}

/// Seal a three-sequence lineage where every inscription carries an empty
/// `diff`: sequences 1 and 2 carry layers in `tip` only, and sequence 3 carries
/// no layer at all (empty `diff` and empty `tip`, so no tip manifest).
fn publish_empty_diff_lineage<W: SnapshotWriter>(registry: &W) -> Vec<Inscription> {
    let mut published = Vec::new();

    for sequence in 1..=3u64 {
        let mut tip = Vec::new();
        if sequence <= 2 {
            let (header, scope) = index_scope(sequence);
            let records: Vec<CanonicalCbor> = (1..=sequence).map(note_record).collect();
            let written = registry
                .write_layer(
                    &ToyProfile,
                    &LayerSpec::new("index", header, scope),
                    COMPRESSION_LEVEL,
                    &records,
                )
                .unwrap();
            tip.push(written.descriptor);
        }

        let mut inscription = Inscription::new(
            &ToyProfile,
            sequence,
            json!({"chapter": sequence}),
            json!({}),
            Compression {
                algo: "zstd".to_owned(),
                level: COMPRESSION_LEVEL as i64,
            },
        );
        inscription.previous = link_for(published.last(), sequence).unwrap();
        inscription.tip = tip;

        registry.seal(&ToyProfile, &inscription).unwrap();
        published.push(inscription);
    }

    published
}

/// An inscription with an empty `diff` — including one with an empty `tip` as
/// well — survives the manifest, pull and chain-resolve checks against a real
/// OCI registry.
#[test]
#[ignore = "spawns a registry"]
fn an_empty_diff_lineage_resolves_off_the_registry() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/empty-diff");
    let published = publish_empty_diff_lineage(&registry);

    // Each diff manifest on the wire carries an empty `layers` array.
    for inscription in &published {
        let tag = ToyProfile.tag_for_sequence(inscription.sequence).unwrap();
        let diff: Manifest =
            serde_json::from_slice(&fixture.manifest_raw("stelae/empty-diff", &tag)).unwrap();
        assert!(diff.layers.is_empty());
        assert_eq!(diff.artifact_type.as_deref(), Some(SNAPSHOT_ENVELOPE));
        assert_eq!(
            diff.config.digest,
            inscription.digest().unwrap().to_string()
        );
    }

    // Sequence 2: empty diff, one tip layer, resolves through sequence 1.
    let seq2 = registry.resolve_sequence(&ToyProfile, 2).unwrap();
    assert!(seq2.manifest().layers.is_empty());
    assert_eq!(seq2.tip_manifest().unwrap().layers.len(), 1);
    let chain2 = seq2.chain().unwrap();
    assert_eq!(chain2.inscriptions(), &published[..2]);
    let layers2: Vec<LayerDescriptor> = chain2.descriptors().cloned().collect();
    assert_eq!(layers2, published[1].tip);
    assert_eq!(
        restored(&seq2, &layers2),
        vec![(1..=2)
            .map(|id| note_record(id).as_bytes().to_vec())
            .collect::<Vec<_>>()]
    );

    // Sequence 3 (latest): empty diff and empty tip, no tip manifest.
    for seq3 in [
        registry.resolve_sequence(&ToyProfile, 3).unwrap(),
        registry.resolve_latest(&ToyProfile).unwrap(),
    ] {
        assert!(seq3.manifest().layers.is_empty());
        assert!(seq3.tip_manifest().is_none());
        let chain3 = seq3.chain().unwrap();
        assert_eq!(chain3.inscriptions(), &published[..]);
        assert!(chain3.layers().is_empty());
    }
}

/// Same empty-`diff` lineage check against the in-process fault registry, so
/// CI exercises it even when the container lane does not run.
#[test]
fn an_empty_diff_lineage_resolves_through_the_oci_transport() {
    let fault = FaultRegistry::spawn();
    let published = publish_empty_diff_lineage(&faulty(&fault, "stelae/empty-diff"));
    let registry = walking(&fault, "stelae/empty-diff", 2);

    let seq2 = registry.resolve_sequence(&ToyProfile, 2).unwrap();
    assert!(seq2.manifest().layers.is_empty());
    assert_eq!(seq2.tip_manifest().unwrap().layers.len(), 1);
    let chain2 = seq2.chain().unwrap();
    assert_eq!(chain2.inscriptions(), &published[..2]);
    let layers2: Vec<LayerDescriptor> = chain2.descriptors().cloned().collect();
    assert_eq!(layers2, published[1].tip);
    assert_eq!(
        restored(&seq2, &layers2),
        vec![(1..=2)
            .map(|id| note_record(id).as_bytes().to_vec())
            .collect::<Vec<_>>()]
    );

    let seq3 = registry.resolve_latest(&ToyProfile).unwrap();
    assert!(seq3.manifest().layers.is_empty());
    assert!(seq3.tip_manifest().is_none());
    let chain3 = seq3.chain().unwrap();
    assert_eq!(chain3.inscriptions(), &published[..]);
    assert!(chain3.layers().is_empty());
}

/// Done criterion 2: the second push moves only what the registry lacks, and
/// the transport says so in a number.
///
/// The two snapshots share their `notes` layer byte for byte — same records,
/// same scope, so the same `diffId` and, at a pinned compression level, the
/// same blob — and differ in their `index` layer. What the registry has to
/// receive is therefore exactly one blob, and what it must be spared is exactly
/// one. A publish no longer lists an earlier snapshot's layer (`SPEC.md`, "Diff
/// and tip"); writing the same bytes twice is only the cheapest way to put a
/// blob the registry already holds in front of the transport.
#[test]
#[ignore = "spawns a registry"]
fn a_second_push_uploads_only_what_is_missing() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/delta");

    let first = write_snapshot(&registry, 3);
    let first_transfer = registry.take_transfer();

    println!("first push:  {first_transfer:?}");

    assert_eq!(first_transfer.layers_uploaded, 2, "an empty repository");
    assert_eq!(first_transfer.layers_skipped, 0);
    assert!(first_transfer.bytes_uploaded > 0);
    assert_eq!(first_transfer.bytes_skipped, 0);

    let second = write_snapshot(&registry, 4);
    let second_transfer = registry.take_transfer();

    println!("second push: {second_transfer:?}");

    assert_eq!(
        second_transfer.layers_skipped, 1,
        "the shared notes layer should not have moved",
    );
    assert_eq!(
        second_transfer.layers_uploaded, 1,
        "only the new index layer should have moved",
    );
    assert!(second_transfer.bytes_skipped > 0);

    // The skip is not a lie: both snapshots pull back whole, and the layer that
    // was skipped is the one the first push put there.
    let notes = &first.diff[0];
    assert_eq!(notes.diff_id, second.diff[0].diff_id);

    for sequence in [first.sequence, second.sequence] {
        let snapshot = registry.pull_sequence(&ToyProfile, sequence).unwrap();
        let inscription = snapshot.read_inscription().unwrap();

        assert_eq!(inscription.sequence, sequence);
        records_of(&snapshot, &inscription);
    }

    // And `latest` followed the second one.
    let latest = registry.pull_latest(&ToyProfile).unwrap();
    assert_eq!(latest.read_inscription().unwrap(), second);
}

// ---------------------------------------------------------------------------
// Peak allocation, in both directions
// ---------------------------------------------------------------------------

/// Records of roughly a kilobyte, the order of a Dolos `indexes` or `state`
/// record.
const BULK_RECORD_BODY: usize = 1000;

/// ~50 MB of layer. Ten times the budget below, so a transport that buffered
/// even a fifth of a layer would show up.
const BULK_RECORDS: u64 = 48 * 1024;

/// [`BULK_RECORDS`], unless the run says otherwise.
///
/// `STELAE_TEST_BULK_RECORDS` exists for the registry deployment's gates,
/// which ask the same question at a mainnet shard's scale — a gibibyte and up
/// — where a default that size would make every local run unbearable. Nothing
/// else moves: the budget stays fixed precisely because the layer does not.
fn bulk_records() -> u64 {
    match std::env::var("STELAE_TEST_BULK_RECORDS") {
        Ok(count) => count
            .parse()
            .expect("STELAE_TEST_BULK_RECORDS is a record count"),
        Err(_) => BULK_RECORDS,
    }
}

/// What either direction may hold at any one moment, on the *streamed* path.
///
/// The push peak is one upload chunk and a little change — 4 MiB and some
/// tens of kilobytes, measured, and stable to a fraction of a percent across
/// runs, because the client splits the chunk it is handed rather than copying
/// it. The pull side sits far below that. 5 MiB is the larger of the two with
/// room over it.
///
/// What matters is not the number but that it does not move when the layer
/// does: the peak is bound by the chunk, and the layer here is ten times the
/// budget. `STELAE_TEST_BULK_RECORDS` below asks the same question at a
/// mainnet shard's scale and this constant does not follow it up.
///
/// It is not the bound on the *single-request* path, which holds a whole layer
/// by construction and is bounded by [`Options::upload_memory`] instead —
/// [`the_single_request_path_is_bounded_by_its_byte_budget`]. Every push test
/// here therefore has to say which path it is measuring, and this one says so
/// by naming a threshold below the layer it sends.
const TRANSPORT_BUDGET: usize = 5 * 1024 * 1024;

/// A record whose body zstd cannot shrink.
///
/// This matters more here than it does in `tests/memory.rs`. That file measures
/// the framing and the codec, where a compressible body only makes the layer
/// cheaper to hold. Here the layer has to cross a socket, and a body that
/// compresses to nothing would leave the *transfer* — the part this test exists
/// to bound — moving a few kilobytes while the assertions talked about fifty
/// megabytes. So the body is a splitmix64 stream: cheap to generate,
/// deterministic, and incompressible.
fn bulk_record(i: u64) -> CanonicalCbor {
    /// The splitmix64 finalizer.
    fn mix(x: u64) -> u64 {
        let z = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    // Chained on the *state* rather than on a shared additive counter. The
    // obvious version — seed by `i`, then step by a constant — makes record
    // `i + 1` a one-word shift of record `i`, which zstd finds across its
    // window and compresses seventy-fold. Every record here is its own orbit.
    let mut state = mix(i);
    let mut body = Vec::with_capacity(BULK_RECORD_BODY + 8);

    while body.len() < BULK_RECORD_BODY {
        state = mix(state ^ 0x9e37_79b9_7f4a_7c15);
        body.extend_from_slice(&state.to_le_bytes());
    }

    body.truncate(BULK_RECORD_BODY);

    encode(|e| {
        e.array(2)?.u64(i)?.bytes(&body)?;
        Ok(())
    })
    .unwrap()
}

/// Bytes allocated and not yet returned, sampled from another thread for as
/// long as it is alive.
///
/// A `Region` can only be read from the thread that owns it, and the peak that
/// matters here is *inside* a single call — the upload in `finish`, the
/// download in `stream_layer` — where there is nowhere to put a sample. So the
/// process-wide counters are polled instead, against a baseline taken when the
/// sampler starts.
struct Peak {
    stop: std::sync::Arc<AtomicBool>,
    peak: std::sync::Arc<AtomicUsize>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Peak {
    fn start() -> Self {
        let base = GLOBAL.stats();
        let stop = std::sync::Arc::new(AtomicBool::new(false));
        let peak = std::sync::Arc::new(AtomicUsize::new(0));

        let handle = {
            let stop = std::sync::Arc::clone(&stop);
            let peak = std::sync::Arc::clone(&peak);

            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let now = GLOBAL.stats();
                    let allocated = now.bytes_allocated.saturating_sub(base.bytes_allocated);
                    let freed = now.bytes_deallocated.saturating_sub(base.bytes_deallocated);

                    peak.fetch_max(allocated.saturating_sub(freed), Ordering::Relaxed);

                    std::thread::sleep(std::time::Duration::from_micros(200));
                }
            })
        };

        Self {
            stop,
            peak,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> usize {
        self.stop.store(true, Ordering::Relaxed);

        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }

        self.peak.load(Ordering::Relaxed)
    }
}

/// Done criterion 4: neither direction scales with the layer, on the streamed
/// path.
///
/// The layer is fifty times the budget and never fits in it, so a transport
/// that held one — buffering a blob before uploading it, or decompressing a
/// pulled one into memory — cannot pass. This is the `tests/memory.rs`
/// discipline extended to the transport; it lives here rather than there
/// because it needs a registry, and a bound measured against a mock would only
/// be a bound on the mock.
///
/// The threshold is named rather than left at its default, and that is the
/// whole reason this test still means what it meant: at the default a fifty
/// megabyte layer is *under* [`Options::monolithic_max`] and goes up in one
/// request, holding itself while it does. Sending it as a chain is now a
/// decision a caller makes, so a test about the chain has to make it.
#[test]
#[ignore = "spawns a registry"]
fn neither_direction_holds_a_layer() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.options("stelae/memory", |options| options.monolithic_max = 0);

    let (header_scope, scope) = notes_scope(1);
    let spec = LayerSpec::new("notes", header_scope, scope);

    // --- up ---------------------------------------------------------------
    let sampler = Peak::start();
    let started = std::time::Instant::now();

    let mut sink = registry
        .layer_sink(&ToyProfile, &spec, COMPRESSION_LEVEL)
        .unwrap();

    for i in 0..bulk_records() {
        sink.write_record(&bulk_record(i)).unwrap();
    }

    let layer = sink.finish().unwrap();

    let mut inscription = Inscription::new(
        &ToyProfile,
        1,
        json!({"chapter": 1}),
        json!({}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );
    inscription.diff = vec![layer.descriptor.clone()];

    registry.seal(&ToyProfile, &inscription).unwrap();

    let pushed = sampler.finish();

    let size = layer.descriptor.uncompressed_size;
    let compressed = layer.digests.compressed_size;

    println!(
        "push: {size} uncompressed / {compressed} compressed bytes, \
         peak {pushed} bytes held, {:.1?} elapsed",
        started.elapsed(),
    );

    assert!(
        size > 8 * TRANSPORT_BUDGET as u64,
        "the layer has to dwarf the budget for this to prove anything: \
         {size} against {TRANSPORT_BUDGET}",
    );

    // And so does what actually crossed the socket. A compressible fixture
    // would leave every assertion here true and none of them about the
    // transfer.
    assert!(
        compressed > 8 * TRANSPORT_BUDGET as u64,
        "the blob has to dwarf the budget too, or the upload proved nothing: \
         {compressed} against {TRANSPORT_BUDGET}",
    );

    assert!(
        pushed < TRANSPORT_BUDGET,
        "pushing a {size}-byte layer held {pushed} bytes at peak; \
         the budget is {TRANSPORT_BUDGET}",
    );

    // --- down -------------------------------------------------------------
    let sampler = Peak::start();
    let started = std::time::Instant::now();

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    let read = snapshot.read_inscription().unwrap();
    let blobs = snapshot.blob_index().unwrap();

    let mut reader = snapshot
        .stream_layer(&blobs, &ToyProfile, &read.diff[0], Limits::default())
        .unwrap();

    let mut count = 1u64; // the header record, already consumed
    while let Some(record) = reader.next_record() {
        assert!(!record.unwrap().is_empty());
        count += 1;
    }

    let digests = reader.finish().unwrap();
    let pulled = sampler.finish();

    println!(
        "pull: {count} records, peak {pulled} bytes held, {:.1?} elapsed",
        started.elapsed(),
    );

    assert_eq!(count, layer.descriptor.records);
    assert_eq!(digests.diff_id, layer.descriptor.diff_id);

    assert!(
        pulled < TRANSPORT_BUDGET,
        "pulling a {size}-byte layer held {pulled} bytes at peak; \
         the budget is {TRANSPORT_BUDGET}",
    );
}

/// Every [`Event::Bytes`] the transport emitted, in order.
///
/// The only in-process view of *how many requests* an upload took. The
/// streamed path emits one of these per chunk handed to the client and a chunk
/// is one `PATCH` — its own documentation says so — while the single-request
/// path has nothing finer to report and emits once. So a sequence of deltas is
/// the shape of the upload, and comparing two of them compares two paths.
///
/// Not a request count read off the wire, and it should not be mistaken for
/// one: a registry's own log would say more, and none of the three servers this
/// fixture runs against says it the same way.
#[derive(Default)]
struct Chunks(Mutex<Vec<u64>>);

impl Progress for Chunks {
    fn on(&self, event: Event<'_>) {
        if let Event::Bytes(n) = event {
            self.0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(n);
        }
    }
}

impl Chunks {
    fn seen(&self) -> Vec<u64> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

/// A layer that fits goes up in one request; one that does not still streams;
/// and neither is a different layer for it.
///
/// The second half is the one decision 0026 rests on. A snapshot carries its
/// predecessor's layers forward by identity, so a layer republished through a
/// different transport path has to *be* the same layer — same `diffId` over the
/// same uncompressed bytes, same blob under the same digest — or every snapshot
/// after this change would carry nothing forward and every publish would be a
/// full upload.
///
/// Both layers go into one publish, past one threshold, so neither the
/// registry's blob-skip nor a second server can be what the difference is: the
/// small layer is under [`Options::monolithic_max`] and the bulk layer is over
/// it, and they are new blobs in an empty repository either way.
///
/// Serial on purpose. The deltas carry no layer identity, so attributing them
/// needs the uploads not to overlap — which is what a concurrency of one buys,
/// and the only thing this test wants from it.
#[test]
#[ignore = "spawns a registry"]
fn a_layer_under_the_threshold_goes_up_in_one_request() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    // Between the two layers below: the small one under it, the bulk one over.
    const THRESHOLD: u64 = 1024 * 1024;

    // The transport's `UPLOAD_CHUNK`, which the crate keeps private. It is what
    // sets the streamed event count — one per chunk handed to the client — and
    // it is not the threshold: what makes the bulk layer a *chain* is being
    // over this, and a "chain" of one would prove nothing.
    const CHUNK: u64 = 4 * 1024 * 1024;

    // Comfortably over one upload chunk once compressed — the bodies are
    // incompressible, so this is close to what crosses the socket.
    const BULK: u64 = 6 * 1024;

    let chunks = std::sync::Arc::new(Chunks::default());

    let registry = fixture.options("stelae/one-request", |options| {
        options.monolithic_max = THRESHOLD;
        options.concurrency = 1;
    });

    registry.observe(Observer::new(chunks.clone()));

    let (notes_header, notes_scope) = notes_scope(1);
    let notes: Vec<CanonicalCbor> = (1..=3).map(note_record).collect();

    let small = registry
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("notes", notes_header, notes_scope),
            COMPRESSION_LEVEL,
            &notes,
        )
        .unwrap();

    let (index_header, index_scope) = index_scope(1);

    let mut sink = registry
        .layer_sink(
            &ToyProfile,
            &LayerSpec::new("index", index_header, index_scope),
            COMPRESSION_LEVEL,
        )
        .unwrap();

    // Its own range of the record space. Two of the three registries this runs
    // against address blobs across the whole registry rather than per
    // repository, so a layer that happened to be another test's layer would be
    // skipped rather than uploaded and there would be nothing to count.
    for i in 0..BULK {
        sink.write_record(&bulk_record(2_000_000 + i)).unwrap();
    }

    let bulk = sink.finish().unwrap();

    let mut inscription = Inscription::new(
        &ToyProfile,
        1,
        json!({"chapter": 1}),
        json!({}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    inscription.diff = vec![small.descriptor.clone(), bulk.descriptor.clone()];

    registry.seal(&ToyProfile, &inscription).unwrap();

    let small_size = small.digests.compressed_size;
    let bulk_size = bulk.digests.compressed_size;

    assert!(
        small_size <= THRESHOLD,
        "the small layer has to be under the threshold: {small_size} against {THRESHOLD}",
    );
    assert!(
        bulk_size > CHUNK,
        "the bulk layer has to be over one upload chunk, or it streams as a \
         single delta and the chain below is a chain of one: \
         {bulk_size} against {CHUNK}",
    );

    let seen = chunks.seen();

    assert_eq!(
        seen.first().copied(),
        Some(small_size),
        "the layer under the threshold reported {seen:?}; \
         one request is one delta, and it is the whole layer",
    );
    assert!(
        seen.len() > 2,
        "the layer over the threshold reported {seen:?}; \
         a chain is more than one chunk",
    );
    assert_eq!(
        seen.iter().sum::<u64>(),
        small_size + bulk_size,
        "the deltas do not add up to what was published: {seen:?}",
    );

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    let read = snapshot.read_inscription().unwrap();

    assert_eq!(read, inscription, "the inscription came back different");

    let blobs = snapshot.blob_index().unwrap();

    for (described, written) in read.layers().zip([&small, &bulk]) {
        let mut reader = snapshot
            .stream_layer(&blobs, &ToyProfile, described, Limits::default())
            .unwrap();

        while let Some(record) = reader.next_record() {
            record.unwrap();
        }

        // Recomputed over every byte the registry gave back, so this is the
        // identity the carry-forward will look for and not a number copied out
        // of the descriptor that claimed it.
        assert_eq!(
            reader.finish().unwrap().diff_id,
            written.descriptor.diff_id,
            "the {} layer is not the layer that was pushed",
            described.kind,
        );
    }
}

/// The single-request path holds its budget, not its concurrency.
///
/// The one thing this change can break in production. A monolithic push is
/// resident in full, so a bound counted in *layers* would let
/// [`Options::concurrency`] multiply a hundred megabytes by thirty-two and take
/// the publisher pod down mid-publish — which costs an epoch and looks like a
/// registry failure. The bound is counted in bytes instead, and this is the
/// assertion that it is.
///
/// Eight layers, all under the threshold so all resident, against a budget of
/// one and a half of them. A transport bounded by the layer count would hold
/// eight; one bounded by the budget holds two and makes the rest wait.
#[test]
#[ignore = "spawns a registry"]
fn the_single_request_path_is_bounded_by_its_byte_budget() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    /// Layers, all in flight at once as far as the permits are concerned.
    const LAYERS: u64 = 8;

    /// Records each, ~4 MB compressed — incompressible bodies, so the layer and
    /// the blob are the same order of magnitude.
    const BULK: u64 = 4 * 1024;

    /// What the transport may hold. Under two layers, so seven eighths of the
    /// publish cannot be resident whatever the concurrency says.
    const BUDGET: u64 = 6 * 1024 * 1024;

    let registry = fixture.options("stelae/budget", |options| {
        options.concurrency = LAYERS as usize;
        options.upload_memory = BUDGET;
    });

    let sampler = Peak::start();

    let mut inscription = Inscription::new(
        &ToyProfile,
        1,
        json!({"chapter": 1}),
        json!({}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    for layer in 0..LAYERS {
        let (header, scope) = notes_scope(layer);

        let mut sink = registry
            .layer_sink(
                &ToyProfile,
                &LayerSpec::new("notes", header, scope),
                COMPRESSION_LEVEL,
            )
            .unwrap();

        // Offset per layer so no two layers are the same blob, and offset again
        // past every other test in this file so no *other* test's blob is one
        // of these: two of the three registries this runs against address blobs
        // across the whole registry, and a skipped layer would leave the budget
        // untested.
        for i in 0..BULK {
            sink.write_record(&bulk_record(3_000_000 + layer * BULK + i))
                .unwrap();
        }

        let written = sink.finish().unwrap();

        // The threshold here is `BUDGET` — `monolithic_max` is left at its
        // default and clamped down to it — so a layer over this line would
        // stream, hold one chunk, and sail under the ceiling below without the
        // byte budget ever being asked for. The assertion is what stops a
        // change in what `bulk_record` compresses to from quietly turning this
        // test into one that measures nothing.
        assert!(
            written.digests.compressed_size <= BUDGET,
            "layer {layer} has to be resident for this to measure the budget: \
             {} against {BUDGET}",
            written.digests.compressed_size,
        );

        inscription.diff.push(written.descriptor);
    }

    registry.seal(&ToyProfile, &inscription).unwrap();

    let held = sampler.finish();

    let published: u64 = inscription
        .layers()
        .map(|layer| layer.uncompressed_size)
        .sum();

    println!("budget: {published} bytes published, peak {held} bytes held");

    assert_eq!(
        registry.transfer().layers_uploaded,
        LAYERS,
        "every layer has to have been uploaded, or the budget was never asked for",
    );

    // The budget plus the streaming allowance: the staging, the compressor and
    // the client's own buffers are not what this bounds, and `TRANSPORT_BUDGET`
    // is already the measured size of them.
    let ceiling = BUDGET as usize + TRANSPORT_BUDGET;

    assert!(
        held < ceiling,
        "publishing {LAYERS} layers held {held} bytes at peak against a \
         {BUDGET}-byte budget; a bound counted in layers would hold about \
         {}",
        LAYERS as usize * (published as usize / LAYERS as usize),
    );
}

/// A blob that is not a layer never reaches the reader as one.
///
/// The registry is content-addressed, so tampering with a stored blob is not
/// possible without changing its name — which is exactly what makes the
/// interesting failure a *manifest* that points at the wrong blob.
///
/// Both refusals here land in `LayerReader::new`, before a single record past
/// the header is read: one because the header names another kind, one because
/// the index has no blob under that identity at all. The check at the *other*
/// end of the layer — the identity digest over every byte — is out of reach
/// from here for the reason the first case shows, and is
/// [`a_same_kind_blob_is_refused_when_the_layer_ends`].
#[test]
#[ignore = "spawns a registry"]
fn a_layer_that_is_not_the_one_described_is_refused() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/tamper");

    let inscription = write_snapshot(&registry, 3);

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    let blobs = snapshot.blob_index().unwrap();

    // The notes layer's blob, under the index layer's descriptor: a real blob,
    // correctly named, holding the wrong layer.
    let mut swapped = inscription.tip[0].clone();
    swapped.diff_id = inscription.diff[0].diff_id;

    let err = snapshot
        .stream_layer(&blobs, &ToyProfile, &swapped, Limits::default())
        .unwrap_err();

    assert!(matches!(err, Error::LayerMismatch { .. }), "{err:?}");

    // And a descriptor naming a layer the snapshot does not carry.
    let mut absent = inscription.diff[0].clone();
    absent.diff_id = digest_of(0xee);

    let err = snapshot
        .stream_layer(&blobs, &ToyProfile, &absent, Limits::default())
        .unwrap_err();

    assert!(matches!(err, Error::LayerNotFound { .. }), "{err:?}");
}

/// The identity check at the end of a layer, reached.
///
/// A `diffId` annotation lives in the manifest, outside the inscription, so
/// nothing about a snapshot's *identity* covers it — which makes a manifest
/// that points a descriptor at the wrong blob the tamper this format has to
/// survive on its own. Point it at a blob of another kind and the header record
/// settles it immediately, which is what
/// [`a_layer_that_is_not_the_one_described_is_refused`] shows. Point it at a
/// blob of its own kind and the header has nothing to say: only the hash of
/// every byte, once the layer ends, can tell the two apart.
#[test]
#[ignore = "spawns a registry"]
fn a_same_kind_blob_is_refused_when_the_layer_ends() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/tamper-same-kind");

    // Two layers of one kind with byte-identical headers, differing in how
    // many records they hold, so their identities are not the same. The
    // inscription lists each under its own scope, as it lists every layer;
    // the header records cannot tell them apart.
    let write = |count: u64, scope: serde_json::Value| {
        let (header, _) = notes_scope(3);

        let mut sink = registry
            .layer_sink(
                &ToyProfile,
                &LayerSpec::new("notes", header, scope),
                COMPRESSION_LEVEL,
            )
            .unwrap();

        for id in 1..=count {
            sink.write_record(&note_record(id)).unwrap();
        }

        sink.finish().unwrap()
    };

    let short = write(3, json!({"chapter": 3}));
    let long = write(6, json!({"chapter": 3, "edition": 2}));

    let mut inscription = Inscription::new(
        &ToyProfile,
        1,
        json!({"chapter": 1, "shelf": "east"}),
        json!({"noteWidth": 40}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    inscription.diff = vec![short.descriptor.clone(), long.descriptor.clone()];
    registry.seal(&ToyProfile, &inscription).unwrap();

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();

    // The long layer's identity, pointed at the short layer's blob. The short
    // one is the target on purpose: reading it stays inside the size the long
    // descriptor claims, so the meter cannot refuse this before the digest
    // does, and it is the digest that is under test.
    let mut tampered = snapshot.blob_index().unwrap();
    tampered.insert(long.descriptor.diff_id, short.digests.blob_digest);

    let mut reader = snapshot
        .stream_layer(&tampered, &ToyProfile, &long.descriptor, Limits::default())
        .unwrap();

    // Every record reads cleanly. Nothing up to here is wrong; the layer is
    // simply not the one that was asked for.
    while let Some(record) = reader.next_record() {
        record.unwrap();
    }

    let err = reader.finish().unwrap_err();

    // Named exactly, because a `DigestMismatch` is also what a blob that
    // arrived corrupt would produce: this one has to be the identity check,
    // reporting the layer that was asked for against the one that was read.
    assert!(
        matches!(
            &err,
            Error::DigestMismatch { subject, expected, actual }
                if subject.contains("notes")
                    && *expected == long.descriptor.diff_id.to_string()
                    && *actual == short.descriptor.diff_id.to_string()
        ),
        "{err:?}"
    );
}

/// The scratch directory is honoured, and nothing survives a push.
///
/// A mainnet state shard is hundreds of megabytes compressed, and sixteen of
/// them staged in the platform temporary directory is how a publish fills a
/// volume nobody was watching. Staging files are unlinked at creation, so this
/// checks the directory is used and left empty rather than that files are
/// cleaned up afterwards.
#[test]
#[ignore = "spawns a registry"]
fn staging_stays_in_the_scratch_directory_and_leaves_nothing() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    let scratch = tempfile::tempdir().unwrap();
    let registry = fixture.registry_staging_in("stelae/scratch", Some(scratch.path().to_owned()));

    let inscription = write_snapshot(&registry, 3);
    let snapshot = registry.pull_latest(&ToyProfile).unwrap();

    records_of(&snapshot, &inscription);

    let left: Vec<_> = std::fs::read_dir(scratch.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();

    assert!(left.is_empty(), "{left:?}");

    // A sink that is abandoned mid-layer takes its staging with it.
    let (header_scope, scope) = notes_scope(9);
    let mut sink = registry
        .layer_sink(
            &ToyProfile,
            &LayerSpec::new("notes", header_scope, scope),
            COMPRESSION_LEVEL,
        )
        .unwrap();

    sink.write_record(&note_record(1)).unwrap();
    drop(sink);

    let left: Vec<_> = std::fs::read_dir(scratch.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();

    assert!(left.is_empty(), "{left:?}");
}

/// A staging directory that cannot be used says which one, in both directions.
///
/// Both directions, because one [`Options::scratch_dir`] serves both — a sink
/// on the way up and a pulled blob on the way down — and fixing the direction
/// somebody happened to test first is how this defect would come back.
///
/// `an_unusable_staging_directory_names_itself` in `src/oci.rs` makes the same
/// claim without a container, and says why the unusable directory is an
/// existing regular file; this one makes it through a real publish and a real
/// pull.
#[test]
#[ignore = "spawns a registry"]
fn a_staging_directory_that_cannot_be_used_names_itself() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    let root = tempfile::tempdir().unwrap();
    let occupied = root.path().join("not-a-directory");
    std::fs::write(&occupied, b"").unwrap();

    let names_it = |err: &Error| {
        assert!(
            matches!(err, Error::Scratch { dir, .. } if dir == &occupied),
            "fell through to the catch-all: {err:?}",
        );

        let message = err.to_string();
        assert!(
            message.contains(&occupied.display().to_string()),
            "{message}",
        );
        assert!(message.contains("staging directory"), "{message}");
    };

    // Up: the sink stages the layer it is building.
    let (header_scope, scope) = notes_scope(3);
    let Err(err) = fixture
        .registry_staging_in("stelae/occupied", Some(occupied.clone()))
        .layer_sink(
            &ToyProfile,
            &LayerSpec::new("notes", header_scope, scope),
            COMPRESSION_LEVEL,
        )
    else {
        panic!("staged a layer in a regular file")
    };

    names_it(&err);

    // Down: the same directory, against a snapshot that is really there. Published
    // through a staging directory that works, so what fails below is the pull.
    let staged = tempfile::tempdir().unwrap();
    let published = write_snapshot(
        &fixture.registry_staging_in("stelae/occupied", Some(staged.path().to_owned())),
        3,
    );

    let reader = fixture.registry_staging_in("stelae/occupied", Some(occupied.clone()));
    let snapshot = reader.pull_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let err = snapshot
        .stream_layer(&index, &ToyProfile, &published.diff[0], Limits::default())
        .expect_err("staged a pulled blob in a regular file");

    names_it(&err);
}

/// `latest` tells "this repository holds nothing" apart from "this repository
/// could not be read", which is the distinction a publisher's chain of links
/// rests on.
///
/// Both halves against a real server, because the shape a registry uses to say
/// "no such manifest" is exactly the thing that cannot be established by
/// reading a client's source.
#[test]
#[ignore = "spawns a registry"]
fn latest_is_absent_until_something_is_published() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();
    let registry = fixture.registry("stelae/eventually");

    assert!(
        registry.latest(&ToyProfile).unwrap().is_none(),
        "an empty repository holds no snapshot, and that is not an error"
    );

    let published = write_snapshot(&registry, 3);

    let found = registry
        .latest(&ToyProfile)
        .unwrap()
        .expect("the repository holds a snapshot now");

    assert_eq!(found.read_inscription().unwrap(), published);

    // A repository that never existed is absent too, and by a different
    // registry error code than a missing tag in one that does.
    let empty = fixture.registry("stelae/never-written-to");
    assert!(empty.latest(&ToyProfile).unwrap().is_none());
}

/// The registry the fixture spawns actually demands credentials, and a refusal
/// is never read as absence.
///
/// Two claims, and the second is the one with teeth. `Registry::latest` turns
/// "no such manifest" into `None`, and a publisher reads `None` as "nothing to
/// chain to" and starts a fresh lineage — so a 401 widening into absence would
/// silently restart the attestation chain against a registry that simply did
/// not recognise the caller. `is_absent` is written not to, and this is that
/// claim against a server that really answers 401 rather than against a
/// hand-built error value.
///
/// The first claim is what keeps the rest of this file honest: the fixture
/// configures htpasswd for the two server families it knows, and a registry
/// that read neither would run anonymous with every other test here passing
/// exactly as before. This one fails instead — which, for an operator pointing
/// `STELAE_TEST_REGISTRY_IMAGE` at a fourth implementation, is the fixture
/// saying it does not know how to make that one ask for credentials.
#[test]
#[ignore = "spawns a registry"]
fn credentials_are_required() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    // The pair the fixture configured reads the repository, which is the
    // baseline every other test in this file rests on.
    let allowed = fixture.registry("stelae/credentials");
    assert!(allowed.latest(&ToyProfile).unwrap().is_none());

    for (who, auth) in [
        ("anonymous", Auth::Anonymous),
        (
            "the wrong password",
            Auth::Basic {
                user: fixture.push_user().to_owned(),
                password: "not-the-password".to_owned(),
            },
        ),
    ] {
        let refused = fixture.registry_as("stelae/credentials", None, auth);

        let err = refused
            .latest(&ToyProfile)
            .expect_err("the registry answered an unauthenticated request");

        println!("{who}: {err}");

        // And a publish through this transport is refused rather than starting
        // a chain, which is the consequence that matters.
        assert!(refused.pull_latest(&ToyProfile).is_err(), "{who}");
    }
}

/// The published read-only pair reads a snapshot whole and cannot write one.
///
/// The deployment this suite points at hands consumers a pull-only pair —
/// free, identity-less, and still credentialed — and its access policy rests
/// on the registry enforcing that narrowness: a pull-only pair that could
/// push would make the published credential a write credential. So both
/// halves run against the real enforcement: a snapshot published under the full
/// pair pulls back whole under the narrow one, and the same narrow pair is
/// refused an upload.
///
/// Only a deployment names a second pair; htpasswd grants every pair the same
/// thing. Against a container this says so and proves nothing.
#[test]
#[ignore = "spawns a registry"]
fn the_read_only_pair_pulls_and_cannot_push() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    let Some(pull) = fixture.pull_credentials() else {
        eprintln!(
            "no pull-only pair here: set STELAE_TEST_REGISTRY_PULL_USER and \
             _PULL_PASSWORD to run this against a deployment"
        );
        return;
    };

    let published = write_snapshot(&fixture.registry("stelae/read-only"), 3);

    let reading = fixture.registry_as("stelae/read-only", None, pull);
    let snapshot = reading.pull_latest(&ToyProfile).unwrap();
    let inscription = snapshot.read_inscription().unwrap();

    assert_eq!(inscription, published);
    records_of(&snapshot, &inscription);

    // Through the seal, because that is where an upload's refusal is now
    // reported: `finish` closes the layer and hands the round trips to the
    // pool, so the credential is not asked about them until they are joined.
    // The claim is unchanged — this pair cannot put a snapshot in this
    // repository — and the seal is the honest place to make it, since a
    // publish that seals is a publish that happened.
    let refused = write_snapshot_fallibly(&reading, 4)
        .expect_err("a pull-only pair was allowed to publish a snapshot");

    println!("write through the pull-only pair: {refused}");
}

/// Concurrency changes what a publish costs and nothing about what it
/// produces.
///
/// The claim the whole change rests on. The same records, published through the
/// serial path and through eight-way concurrency, must give the same
/// inscription — the same identity — the same manifest bytes, and the same
/// transfer counters, because none of those is a function of the order the
/// blobs happened to land in.
///
/// Two repositories in one registry rather than two registries, so the
/// comparison is not also comparing two servers — with the one consequence
/// that the *counters* cannot be compared to each other. `zot` addresses
/// blobs across the whole registry rather than per repository — it answers
/// `HEAD` for a blob under a repository it was never pushed to, where
/// `distribution` answers 404 — so on that registry the second publish skips
/// what the first one uploaded. What is asserted instead is the property that
/// holds on either kind and is the one worth having: every layer and every byte
/// the snapshot describes is accounted for, whichever way the registry
/// answered.
#[test]
#[ignore = "spawns a registry"]
fn concurrency_changes_the_cost_of_a_publish_and_not_the_snapshot() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    let serial = fixture.registry_at("stelae/serial", 1);
    let concurrent = fixture.registry_at("stelae/concurrent", 8);

    let one = write_snapshot(&serial, 5);
    let other = write_snapshot(&concurrent, 5);

    assert_eq!(one, other, "the inscriptions differ");
    assert_eq!(
        one.digest().unwrap(),
        other.digest().unwrap(),
        "the identities differ",
    );

    let from_serial = serial.pull_latest(&ToyProfile).unwrap();
    let from_concurrent = concurrent.pull_latest(&ToyProfile).unwrap();

    assert_eq!(
        manifest_bytes(from_serial.manifest()).unwrap(),
        manifest_bytes(from_concurrent.manifest()).unwrap(),
        "the diff manifests differ",
    );
    assert_eq!(
        from_serial.tip_manifest(),
        from_concurrent.tip_manifest(),
        "the tip manifests differ",
    );

    // The serial publish is the first into this registry, so nothing can have
    // been there before it: two layers, both uploaded.
    let counted = serial.transfer();

    assert_eq!(counted.layers_uploaded, one.layers().count() as u64);
    assert_eq!(counted.layers_skipped, 0);

    // And the concurrent one accounts for exactly the same layers and the same
    // bytes, however the registry split them between "uploaded" and "the far
    // side already had it".
    let against = concurrent.transfer();

    assert_eq!(
        against.layers_uploaded + against.layers_skipped,
        counted.layers_uploaded + counted.layers_skipped,
        "a layer went unaccounted for",
    );
    assert_eq!(
        against.bytes_uploaded + against.bytes_skipped,
        counted.bytes_uploaded + counted.bytes_skipped,
        "the bytes do not add up",
    );
    assert_eq!(against.layers_reused, 0, "nothing was carried forward");

    // And it reads back, which is the property the manifest exists to serve.
    let inscription = from_concurrent.read_inscription().unwrap();

    assert_eq!(inscription, one);
    records_of(&from_concurrent, &inscription);
}

/// A publish abandoned while its layers are still in flight leaves the snapshot
/// before it standing.
///
/// The concurrent path's version of the ordering argument, and the reason the
/// join is at the seal rather than anywhere later: layers go up in parallel,
/// but nothing is tagged until all of them are up, so a publisher that dies in
/// the middle — here, a transport dropped without a seal — leaves untagged
/// blobs the registry reclaims and a moving tag still pointing at a snapshot
/// that restores.
#[test]
#[ignore = "spawns a registry"]
fn a_publish_dropped_mid_flight_leaves_the_previous_snapshot_standing() {
    let _serial = exclusive();

    let fixture = Fixture::spawn();

    let standing = write_snapshot(&fixture.registry("stelae/abandoned"), 3);

    {
        let abandoning = fixture.registry_at("stelae/abandoned", 8);

        let (header, scope) = notes_scope(4);
        let mut sink = abandoning
            .layer_sink(
                &ToyProfile,
                &LayerSpec::new("notes", header, scope),
                COMPRESSION_LEVEL,
            )
            .unwrap();

        for id in 1..=64 {
            sink.write_record(&note_record(id)).unwrap();
        }

        sink.finish().unwrap();

        // And dropped here, with the upload deferred and no seal to join it.
    }

    let reopened = fixture.registry("stelae/abandoned");
    let snapshot = reopened.pull_latest(&ToyProfile).unwrap();

    assert_eq!(snapshot.read_inscription().unwrap(), standing);
}

/// A deferred upload's failure is the seal's failure, and it stays the seal's
/// failure.
///
/// No registry: the transport is pointed at a port nothing is listening on, so
/// every round trip it defers is refused. That is enough to hold the two
/// properties that matter about the deferral, and it holds them under plain
/// `cargo test` rather than only where a container can be spawned.
///
/// 1. **`finish` succeeds.** Closing a layer is a fact about bytes the sink
///    already has; a transport that could not reach the registry still hands
///    back the descriptor, because the caller's next act is to read more of its
///    store and not to wait on a socket.
/// 2. **`seal` fails, and every seal after it fails too.** The join empties the
///    handles it awaited, so a transport that forgot would find nothing
///    outstanding the second time, agree that every layer was up, and publish a
///    manifest naming a blob that never landed. That is the one document this
///    transport must never write, and it is exactly the document a concurrent
///    publish makes reachable — so the refusal is remembered rather than
///    recomputed.
/// 3. **The failure was retried first, and said so.** A connection nobody
///    answers is the transient class, so the round trip is made again before it
///    is anybody's failure — and the retry is announced, because a transport
///    that absorbed a registry's bad minute in silence would have hidden the
///    measurement that motivated absorbing it. Two attempts here rather than
///    the default four, so the test proves the loop runs without waiting out
///    the whole of its patience.
#[test]
fn a_deferred_upload_that_fails_fails_every_seal() {
    let _serial = exclusive();

    install_crypto_provider();

    // Bound and dropped: the kernel just told us a port nobody has, and
    // refusing a connection is faster and more portable than any other way of
    // failing one.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = closed.local_addr().unwrap();
    drop(closed);

    let registry = Registry::open(
        &format!("oci://{address}/stelae/nowhere").parse().unwrap(),
        Options {
            insecure: true,
            concurrency: 4,
            attempts: 2,
            ..Default::default()
        },
    )
    .unwrap();

    let retries = std::sync::Arc::new(Retries::default());
    registry.observe(Observer::new(retries.clone()));

    let (header, scope) = notes_scope(1);
    let notes: Vec<CanonicalCbor> = (1..=3).map(note_record).collect();

    let written = registry
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("notes", header, scope),
            COMPRESSION_LEVEL,
            &notes,
        )
        .expect("closing a layer waited on the registry");

    let mut inscription = Inscription::new(
        &ToyProfile,
        1,
        json!({"chapter": 1}),
        json!({"noteWidth": 40}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    inscription.diff = vec![written.descriptor];

    let refused = registry
        .seal(&ToyProfile, &inscription)
        .expect_err("sealed against a port nothing is listening on");

    // The *cause*, not the sticky refusal — and asserting which way round that
    // is, is the point. `LayerNotWritten` is what every seal *after* this one
    // answers; a first seal that reported it would have thrown away what the
    // network actually said, leaving an operator to debug a connection failure
    // from a message about a layer.
    assert!(
        matches!(refused, Error::Registry(_)),
        "the first seal reported the refusal instead of its cause: {refused:?}",
    );

    println!("the seal collected the deferred failure: {refused}");

    // And it is remembered: nothing is outstanding any more, so a transport
    // that only asked what was in flight would seal this snapshot over a blob that
    // never landed.
    let again = registry
        .seal(&ToyProfile, &inscription)
        .expect_err("the second seal published a manifest over a blob that never landed");

    assert!(
        matches!(again, Error::LayerNotWritten(_)),
        "the second seal did not remember the first: {again:?}",
    );

    // Carrying the cause, so the operator reading the second refusal is not
    // told less than the one who read the first.
    let Error::LayerNotWritten(why) = &again else {
        unreachable!()
    };

    assert!(!why.is_empty(), "the refusal names no cause");

    println!("and every seal after it: {again}");

    // One round trip was deferred — the existence check for the one layer — and
    // it was made twice. The second seal had nothing outstanding to retry, so
    // this also says the sticky refusal is answered without touching the
    // network again.
    assert_eq!(
        retries.seen(),
        vec![(1, 1)],
        "a refused connection was not retried before the layer was declared lost",
    );
}

/// What a transport said about the round trips it made again, and why.
#[derive(Default)]
struct Retries(Mutex<Vec<(u32, u32)>>, Mutex<Vec<String>>);

impl Progress for Retries {
    fn on(&self, event: Event<'_>) {
        if let Event::Retry {
            attempt,
            remaining,
            reason,
        } = event
        {
            self.0.lock().unwrap().push((attempt, remaining));
            self.1.lock().unwrap().push(reason.to_owned());
        }
    }
}

impl Retries {
    fn seen(&self) -> Vec<(u32, u32)> {
        self.0.lock().unwrap().clone()
    }

    fn reasons(&self) -> Vec<String> {
        self.1.lock().unwrap().clone()
    }
}

/// Explicitly opted-in live test; uploads only into the fixture's fresh staging
/// repository.
#[test]
#[ignore]
fn direct_s3_blobs_are_readable_through_zot() {
    let _exclusive = exclusive();
    let Ok(path) = std::env::var("STELAE_TEST_DIRECT_S3_CONFIG") else {
        eprintln!("direct S3 live check skipped: STELAE_TEST_DIRECT_S3_CONFIG is unset");
        return;
    };
    let config: stelae::oci::s3_upload::Config =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let fixture = Fixture::spawn();
    eprintln!("direct object repository: {}", fixture.path("direct-s3"));
    let registry = fixture.open("direct-s3", None, fixture.credentials(), |o| {
        o.direct_s3 = Some(Box::new(config))
    });
    let inscription = write_snapshot(&registry, 3);
    let latest = registry.pull_latest(&ToyProfile).unwrap();
    assert_eq!(latest.read_inscription().unwrap(), inscription);
    let directory = tempfile::tempdir().unwrap();
    let disk = SnapshotDir::create(directory.path()).unwrap();
    let expected = write_snapshot(&disk, 3);
    assert_eq!(
        records_of(&latest, &inscription),
        records_of(&disk.pull_latest(&ToyProfile).unwrap(), &expected)
    );
    let again = write_snapshot(&registry, 3);
    assert_eq!(again, inscription);
}

/// A transport on the fault registry, with the read waits shortened so a test
/// spends milliseconds where a restore would spend a minute.
fn faulty(fault: &FaultRegistry, repository: &str) -> Registry {
    faulty_waiting(fault, repository, std::time::Duration::from_millis(1))
}

/// [`faulty`], with the first read wait the test chooses.
fn faulty_waiting(
    fault: &FaultRegistry,
    repository: &str,
    read_delay: std::time::Duration,
) -> Registry {
    install_crypto_provider();

    Registry::open(
        &fault.url(repository).parse().unwrap(),
        Options {
            insecure: true,
            read_delay,
            ..Default::default()
        },
    )
    .unwrap()
}

/// A snapshot published to a fresh fault registry, and the transport that did
/// it, watched for retries.
fn published(repository: &str) -> (FaultRegistry, Registry, Inscription, Arc<Retries>) {
    published_waiting(repository, std::time::Duration::from_millis(1))
}

/// [`published`], with the first read wait the test chooses.
fn published_waiting(
    repository: &str,
    read_delay: std::time::Duration,
) -> (FaultRegistry, Registry, Inscription, Arc<Retries>) {
    let fault = FaultRegistry::spawn();
    let registry = faulty_waiting(&fault, repository, read_delay);
    let inscription = write_snapshot(&registry, 3);

    let retries = Arc::new(Retries::default());
    registry.observe(Observer::new(retries.clone()));

    (fault, registry, inscription, retries)
}

/// The first layer's stream, or the error that ended its download.
fn first_layer(registry: &Registry, inscription: &Inscription) -> Result<(), Error> {
    let snapshot = registry.pull_latest(&ToyProfile)?;
    let index = snapshot.blob_index()?;

    snapshot
        .stream_layer(&index, &ToyProfile, &inscription.diff[0], Limits::default())
        .map(drop)
}

/// A layer whose transfer is cut off once is fetched again, and the restore
/// goes on with exactly one retry to show for it.
#[test]
fn a_layer_reset_mid_transfer_is_fetched_again() {
    let _serial = exclusive();

    let (fault, registry, inscription, retries) = published("stelae/reset");
    let layer = fault.layers()[0].clone();

    fault.fail_next(&layer, &[Fault::Truncate]);

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    let expected = records_of(&snapshot, &inscription);

    assert_eq!(retries.seen(), vec![(1, DEFAULT_READ_ATTEMPTS - 1)]);
    assert_eq!(fault.gets(&layer), 2, "the retry was not a new request");

    // And what came back is the snapshot, not the snapshot plus a broken prefix.
    assert_eq!(records_of(&snapshot, &inscription), expected);
}

/// The first read wait the transport was opened with is the one a retry
/// waits: the option reaches the round trip rather than stopping at `Options`.
/// The delay sits between the publish wait (500 ms) and the default read wait,
/// so a retry that waited either of those instead fails one bound or the other.
#[test]
fn a_read_retry_waits_the_configured_delay() {
    let _serial = exclusive();

    let delay = std::time::Duration::from_secs(1);
    let (fault, registry, inscription, retries) = published_waiting("stelae/waited", delay);
    let layer = fault.layers()[0].clone();

    fault.fail_next(&layer, &[Fault::Truncate]);

    let started = std::time::Instant::now();
    first_layer(&registry, &inscription).unwrap();
    let elapsed = started.elapsed();

    assert_eq!(retries.seen(), vec![(1, DEFAULT_READ_ATTEMPTS - 1)]);
    assert!(
        elapsed >= delay && elapsed < DEFAULT_READ_DELAY,
        "the retry waited {elapsed:?}, not the configured {delay:?}",
    );
}

/// A blob that arrives short of its descriptor — announced short, so the
/// transfer itself completes — is fetched again rather than refused.
#[test]
fn a_blob_served_short_is_fetched_again() {
    let _serial = exclusive();

    let (fault, registry, inscription, retries) = published("stelae/short");
    let layer = fault.layers()[0].clone();

    fault.fail_next(&layer, &[Fault::Short]);

    first_layer(&registry, &inscription).unwrap();

    assert_eq!(retries.seen(), vec![(1, DEFAULT_READ_ATTEMPTS - 1)]);
    assert_eq!(fault.gets(&layer), 2);
}

/// The manifest and the config blob are read under the same budget as a layer.
#[test]
fn every_read_round_trip_is_retried() {
    let _serial = exclusive();

    let (fault, registry, _inscription, retries) = published("stelae/every");

    fault.fail_next("manifests/latest", &[Fault::Truncate]);
    fault.fail_next(&fault.config(), &[Fault::Truncate]);

    registry.pull_latest(&ToyProfile).unwrap();

    let first = (1, DEFAULT_READ_ATTEMPTS - 1);
    assert_eq!(retries.seen(), vec![first, first]);
    assert_eq!(fault.gets("manifests/latest"), 2);
    assert_eq!(fault.gets(&fault.config()), 2);
}

/// A blob that never arrives whole is given up on after the read budget, and
/// the error says which blob, how many attempts, and why.
#[test]
fn a_blob_that_always_fails_exhausts_the_read_budget() {
    let _serial = exclusive();

    let (fault, registry, inscription, retries) = published("stelae/exhausted");
    let layer = fault.layers()[0].clone();

    fault.fail_always(&layer, Fault::Truncate);

    let failed = first_layer(&registry, &inscription).unwrap_err();

    let Error::RetriesExhausted {
        attempts, source, ..
    } = &failed
    else {
        panic!("not an exhausted read: {failed:?}");
    };

    assert_eq!(*attempts, 6);
    assert!(matches!(**source, Error::Registry(_)), "{source:?}");

    let message = failed.to_string();
    assert!(message.contains(&layer), "the digest is missing: {message}");
    assert!(
        message.contains("6 attempt"),
        "the count is missing: {message}"
    );
    // The transport's own cause, from below `reqwest`'s top-level text.
    let cause = "end of file before message length reached";
    assert!(message.contains(cause), "the cause is missing: {message}");
    println!("{message}");

    for reason in retries.reasons() {
        assert!(reason.contains(cause), "a retry hid its cause: {reason}");
    }

    assert_eq!(fault.gets(&layer), 6);
    assert_eq!(
        retries.seen(),
        vec![(1, 5), (2, 4), (3, 3), (4, 2), (5, 1)],
        "every attempt but the last was announced",
    );

    // A transfer that kept breaking is not a snapshot that was wrong.
    assert!(!failed.is_blob_refusal());
}

/// A registry's refusal of the request is the caller's on the first attempt.
#[test]
fn a_refused_blob_read_is_not_retried() {
    let _serial = exclusive();

    for (code, repository) in [(404, "stelae/missing"), (429, "stelae/rationed")] {
        let (fault, registry, inscription, retries) = published(repository);
        let layer = fault.layers()[0].clone();

        fault.fail_always(&layer, Fault::Status(code));

        let failed = first_layer(&registry, &inscription).unwrap_err();

        assert!(
            matches!(failed, Error::Registry(_)),
            "a {code} was wrapped or reclassified: {failed:?}",
        );
        assert_eq!(fault.gets(&layer), 1, "a {code} was retried");
        assert!(
            retries.seen().is_empty(),
            "a {code} was announced as a retry"
        );
    }
}

/// The publish side keeps its own budget: [`DEFAULT_ATTEMPTS`] per round trip,
/// whatever the read budget says.
#[test]
fn a_publish_round_trip_keeps_its_attempt_count() {
    let _serial = exclusive();

    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/publish");

    let retries = Arc::new(Retries::default());
    registry.observe(Observer::new(retries.clone()));

    fault.fail_heads(500);

    write_snapshot_fallibly(&registry, 3).expect_err("published past a registry answering 500");

    let heads = fault.heads();
    assert!(!heads.is_empty(), "the publish made no existence check");
    for (digest, count) in &heads {
        assert_eq!(
            *count, DEFAULT_ATTEMPTS as usize,
            "{digest} was asked about the wrong number of times",
        );
    }

    let seen = retries.seen();
    assert!(!seen.is_empty());
    assert!(
        seen.iter()
            .all(|&(attempt, remaining)| attempt + remaining == DEFAULT_ATTEMPTS),
        "a publish retry counted against another budget: {seen:?}",
    );
}

// ---------------------------------------------------------------------------
// Reading layers ahead of the caller
// ---------------------------------------------------------------------------

/// `count` notes layers, each its own blob, published as one snapshot: more
/// layers than a read-ahead's depth.
fn write_layers<W: SnapshotWriter>(snapshot: &W, count: u64) -> Inscription {
    let layers = (0..count)
        .map(|chapter| {
            let (header, scope) = notes_scope(chapter);
            let records: Vec<CanonicalCbor> = (0..=chapter).map(note_record).collect();

            snapshot
                .write_layer(
                    &ToyProfile,
                    &LayerSpec::new("notes", header, scope),
                    COMPRESSION_LEVEL,
                    &records,
                )
                .unwrap()
                .descriptor
        })
        .collect();

    let mut inscription = Inscription::new(
        &ToyProfile,
        count,
        json!({"chapter": count, "shelf": "east"}),
        json!({"noteWidth": 40}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    );

    inscription.diff = layers;
    snapshot.seal(&ToyProfile, &inscription).unwrap();

    inscription
}

/// `count` sequences from 1, sealed in turn and each linked to the one before,
/// each adding one notes layer to `diff`: a chain whose layer set is more
/// layers than a read-ahead's depth, one per inscription. Returns that layer
/// set, in chain order.
fn write_chain(registry: &Registry, count: u64) -> Vec<LayerDescriptor> {
    let mut previous: Option<Inscription> = None;
    let mut layers = Vec::new();

    for sequence in 1..=count {
        let (header, scope) = notes_scope(sequence);
        let records: Vec<CanonicalCbor> = (0..=sequence).map(note_record).collect();

        let layer = registry
            .write_layer(
                &ToyProfile,
                &LayerSpec::new("notes", header, scope),
                COMPRESSION_LEVEL,
                &records,
            )
            .unwrap()
            .descriptor;

        let mut inscription = chapter_inscription(sequence);
        inscription.previous = link_for(previous.as_ref(), sequence).unwrap();
        inscription.diff = vec![layer.clone()];
        registry.seal(&ToyProfile, &inscription).unwrap();

        layers.push(layer);
        previous = Some(inscription);
    }

    layers
}

/// What a transport reported while it read: bytes landed, and each retry with
/// its reason.
#[derive(Default)]
struct Moved {
    bytes: AtomicU64,
    retries: Mutex<Vec<(u32, u32, String)>>,
}

impl Progress for Moved {
    fn on(&self, event: Event<'_>) {
        match event {
            Event::Bytes(bytes) => {
                self.bytes.fetch_add(bytes, Ordering::SeqCst);
            }
            Event::Retry {
                attempt,
                remaining,
                reason,
            } => self
                .retries
                .lock()
                .unwrap()
                .push((attempt, remaining, reason.to_owned())),
            _ => {}
        }
    }
}

impl Moved {
    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::SeqCst)
    }

    fn retries(&self) -> Vec<(u32, u32, String)> {
        self.retries.lock().unwrap().clone()
    }
}

/// A transport on `fault` with the read waits shortened, staging where
/// `scratch_dir` says.
fn faulty_in(fault: &FaultRegistry, repository: &str, scratch_dir: Option<PathBuf>) -> Registry {
    install_crypto_provider();

    Registry::open(
        &fault.url(repository).parse().unwrap(),
        Options {
            insecure: true,
            read_delay: Duration::from_millis(1),
            scratch_dir,
            ..Default::default()
        },
    )
    .unwrap()
}

/// A chain of `count` one-layer sequences on a fresh fault registry, its
/// layer set, and the transport that published it, watched from then on.
fn published_layers(
    repository: &str,
    count: u64,
    scratch_dir: Option<PathBuf>,
) -> (FaultRegistry, Registry, Vec<LayerDescriptor>, Arc<Moved>) {
    let fault = FaultRegistry::spawn();
    let registry = faulty_in(&fault, repository, scratch_dir);
    let layers = write_chain(&registry, count);

    let moved = Arc::new(Moved::default());
    registry.observe(Observer::new(moved.clone()));

    (fault, registry, layers, moved)
}

/// The layer `GET`s the registry has seen, as a set: pulls started together
/// reach it in any order.
fn fetched(fault: &FaultRegistry) -> Vec<String> {
    let mut arrived = fault.arrived();
    arrived.sort();
    arrived
}

/// `blobs`, sorted to compare with [`fetched`].
fn sorted(blobs: &[String]) -> Vec<String> {
    let mut blobs = blobs.to_vec();
    blobs.sort();
    blobs
}

/// Read a taken layer to its end and prove it against its descriptor.
fn prove(mut reader: LayerReader<std::fs::File>, descriptor: &LayerDescriptor) {
    while let Some(record) = reader.next_record() {
        record.unwrap();
    }

    assert_eq!(reader.finish().unwrap().diff_id, descriptor.diff_id);
}

/// Wait until `done` holds, failing after a few seconds.
fn eventually(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);

    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

// ---------------------------------------------------------------------------
// A publish writes only its own layers
// ---------------------------------------------------------------------------

/// Chapter `sequence`'s notes: three records no other chapter writes.
fn chapter_notes(sequence: u64) -> Vec<CanonicalCbor> {
    (1..=3).map(|n| note_record(sequence * 10 + n)).collect()
}

/// Write the layers of chapter `sequence` as the diff chain lists them: its
/// notes, which are final, in `diff`, and an index rebuilt whole each time in
/// `tip`. Nothing is sealed.
fn write_chapter_layers<W: SnapshotWriter>(snapshot: &W, sequence: u64) -> Inscription {
    let (notes_header, notes_scope) = notes_scope(sequence);
    let (index_header, index_scope) = index_scope(sequence);

    let notes = snapshot
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("notes", notes_header, notes_scope),
            COMPRESSION_LEVEL,
            &chapter_notes(sequence),
        )
        .unwrap();

    let index: Vec<CanonicalCbor> = (1..=sequence).map(note_record).collect();
    let index = snapshot
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("index", index_header, index_scope),
            COMPRESSION_LEVEL,
            &index,
        )
        .unwrap();

    let mut inscription = chapter_inscription(sequence);
    inscription.diff = vec![notes.descriptor];
    inscription.tip = vec![index.descriptor];

    inscription
}

/// Chapter `sequence`'s inscription, with no layers and no link.
fn chapter_inscription(sequence: u64) -> Inscription {
    Inscription::new(
        &ToyProfile,
        sequence,
        json!({"chapter": sequence, "shelf": "east"}),
        json!({"noteWidth": 40}),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        },
    )
}

/// An inscription that lists a layer of the snapshot before it, which this
/// publish neither wrote nor carried, is refused at the seal, and nothing is
/// tagged.
///
/// This is the manifest–inscription agreement in `SPEC.md`, refused after the
/// layer blobs are up and before the inscription or a manifest is pushed. It
/// is not a chain rule: a publish that writes the earlier layer's bytes again,
/// or carries its blob with `adopt_carried`, seals. Keeping an earlier layer
/// out is the export's part, by asking only for its own layers.
#[test]
fn a_seal_refuses_an_earlier_layer_this_publish_did_not_write() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/chain");

    let mut first = write_chapter_layers(&registry, 3);
    registry.seal(&ToyProfile, &first).unwrap();
    let published = registry.pull_latest(&ToyProfile).unwrap();
    first = published.read_inscription().unwrap();

    let mut second = write_chapter_layers(&registry, 4);
    second.previous = stelae::inscription::link_for(Some(&first), 4).unwrap();
    second.diff.insert(0, first.diff[0].clone());

    let err = registry.seal(&ToyProfile, &second).unwrap_err();

    assert!(
        matches!(&err, Error::ManifestMismatch(why) if why.contains("never written")),
        "{err:?}"
    );
    assert_eq!(
        registry
            .pull_latest(&ToyProfile)
            .unwrap()
            .read_inscription()
            .unwrap(),
        first,
        "a refused seal moved the moving tag",
    );
}

/// A publish resuming after an interruption reuses a blob the interrupted
/// attempt uploaded, and builds again one whose blob is gone.
///
/// The record a host keeps is the [`stelae::WrittenLayer`] the first attempt's
/// sink returned. Carrying it costs one `HEAD` and no upload, and the counters
/// call it reused rather than skipped.
#[test]
fn a_resumed_publish_reuses_the_blobs_it_already_uploaded() {
    let fault = FaultRegistry::spawn();

    // The interrupted attempt: one layer written and up, then the transport
    // is dropped without a seal.
    let recorded = {
        let interrupted = faulty(&fault, "stelae/resume");
        let (header, scope) = notes_scope(4);

        let written = interrupted
            .write_layer(
                &ToyProfile,
                &LayerSpec::new("notes", header, scope),
                COMPRESSION_LEVEL,
                &chapter_notes(4),
            )
            .unwrap();

        let blob = written.digests.blob_digest.to_string();
        eventually("the interrupted layer's upload", || {
            fault.pushed().contains(&blob)
        });

        written
    };

    let registry = faulty(&fault, "stelae/resume");
    let before = fault.pushed().len();

    assert!(registry.adopt_carried(recorded.clone()).unwrap());

    let (header, scope) = index_scope(4);
    let index = registry
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("index", header, scope),
            COMPRESSION_LEVEL,
            &[note_record(1)],
        )
        .unwrap();

    let mut inscription = chapter_inscription(4);
    inscription.diff = vec![recorded.descriptor.clone()];
    inscription.tip = vec![index.descriptor.clone()];

    registry.seal(&ToyProfile, &inscription).unwrap();

    let transfer = registry.take_transfer();
    assert_eq!(transfer.layers_reused, 1);
    assert_eq!(transfer.bytes_reused, recorded.digests.compressed_size);
    assert_eq!(transfer.layers_uploaded, 1, "only the index went up");

    let resumed = &fault.pushed()[before..];
    assert!(
        !resumed.contains(&recorded.digests.blob_digest.to_string()),
        "the recorded layer was uploaded again: {resumed:?}"
    );
    assert_eq!(
        fault.layers(),
        vec![
            recorded.digests.blob_digest.to_string(),
            index.digests.blob_digest.to_string(),
        ],
    );

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    records_of(&snapshot, &inscription);

    // A record whose blob this repository never held carries nothing, and the
    // transport has nothing pending for the next seal.
    let elsewhere = FaultRegistry::spawn();
    let empty = faulty(&elsewhere, "stelae/resume");

    assert!(!empty.adopt_carried(recorded.clone()).unwrap());
    assert!(empty.carried(&recorded.descriptor.diff_id).is_none());
    assert_eq!(empty.transfer().layers_reused, 0);
}

// ---------------------------------------------------------------------------
// A sequence's two manifests
// ---------------------------------------------------------------------------

/// Chapter 3 sealed as the first of a lineage, and chapter 4 linked to it,
/// both through `registry`.
fn publish_chapters(registry: &Registry) -> (Inscription, Inscription) {
    let first = write_chapter_layers(registry, 3);
    registry.seal(&ToyProfile, &first).unwrap();

    let second = linked_chapter(registry, &first);
    registry.seal(&ToyProfile, &second).unwrap();

    (first, second)
}

/// Chapter 4's layers written, and its inscription linked to `first`. Nothing
/// is sealed.
fn linked_chapter(registry: &Registry, first: &Inscription) -> Inscription {
    let mut second = write_chapter_layers(registry, 4);
    second.previous = link_for(Some(first), 4).unwrap();
    second
}

/// Every tag the fault registry holds, with the manifest under it.
fn tagged(fault: &FaultRegistry) -> Vec<(String, Vec<u8>)> {
    fault
        .tags()
        .into_iter()
        .map(|tag| {
            let body = fault.manifest(&tag).unwrap();
            (tag, body)
        })
        .collect()
}

/// A seal writes the tip manifest, the diff manifest and the moving tag, and a
/// pull reads the two manifests back as one snapshot. A sequence whose `tip`
/// is empty is one manifest, and its pull never asks for a tip.
#[test]
fn a_seal_writes_a_tip_and_a_diff_manifest_and_a_pull_reads_both() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/pair");

    let (_, second) = publish_chapters(&registry);

    assert_eq!(
        fault.tags(),
        [
            "chapter-3",
            "chapter-3.tip",
            "chapter-4",
            "chapter-4.tip",
            "latest"
        ],
    );
    assert_eq!(fault.manifest("latest"), fault.manifest("chapter-4"));

    let diff: Manifest = serde_json::from_slice(&fault.manifest("chapter-4").unwrap()).unwrap();
    let tip: Manifest = serde_json::from_slice(&fault.manifest("chapter-4.tip").unwrap()).unwrap();

    assert_eq!(diff.config, tip.config);
    assert_eq!(diff.config.digest, second.digest().unwrap().to_string());
    assert_eq!(annotated(&diff), diff_ids(&second.diff));
    assert_eq!(annotated(&tip), diff_ids(&second.tip));

    let snapshot = registry.pull_sequence(&ToyProfile, 4).unwrap();
    assert_eq!(snapshot.manifest(), &diff);
    assert_eq!(snapshot.tip_manifest(), Some(&tip));
    assert_eq!(snapshot.blob_index().unwrap().len(), 2);
    assert_eq!(
        snapshot.total_compressed_size(),
        (diff.layers[0].size + tip.layers[0].size) as u64,
    );
    records_of(&snapshot, &second);

    // No tip: one manifest, and a pull that does not look for a second.
    let bare = FaultRegistry::spawn();
    let registry = faulty(&bare, "stelae/bare");
    let only_diff = write_layers(&registry, 2);

    assert_eq!(bare.tags(), ["chapter-2", "latest"]);

    let snapshot = registry.pull_latest(&ToyProfile).unwrap();
    assert_eq!(snapshot.tip_manifest(), None);
    assert_eq!(bare.gets("manifests/chapter-2.tip"), 0);
    records_of(&snapshot, &only_diff);
}

/// A sequence whose tip manifest is gone is not an absent sequence: its pull
/// says the tip is gone, and `latest` does not read as an empty repository.
#[test]
fn a_gone_tip_is_not_an_absent_sequence() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/gone");

    publish_chapters(&registry);
    fault.forget_manifest("chapter-4.tip");

    for err in [
        registry.pull_sequence(&ToyProfile, 4).unwrap_err(),
        registry.pull_latest(&ToyProfile).unwrap_err(),
        registry.latest(&ToyProfile).unwrap_err(),
    ] {
        assert!(
            matches!(&err, Error::TipGone { sequence: 4, tag } if tag == "chapter-4.tip"),
            "{err:?}"
        );
        assert!(!err.is_absent());
    }

    // Its inscription is still published, and reading it asks for no tip.
    let tip_reads = fault.gets("manifests/chapter-4.tip");
    let inscription = registry.pull_inscription(&ToyProfile, 4).unwrap();
    assert_eq!(inscription.sequence, 4);
    assert!(!inscription.tip.is_empty());
    assert_eq!(fault.gets("manifests/chapter-4.tip"), tip_reads);

    // The sequence before still has its tip, and one never published is absent.
    registry.pull_sequence(&ToyProfile, 3).unwrap();

    let err = registry.pull_sequence(&ToyProfile, 9).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
    let err = registry.pull_inscription(&ToyProfile, 9).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
}

/// A repository's tags are listed whole, page after page, and a registry that
/// ignores the paging is listed whole too, without repeats.
#[test]
fn every_tag_is_listed_across_pages() {
    // Thousands of tags: kept off the timing tests' turns.
    let _serial = exclusive();

    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/tags");
    publish_chapters(&registry);
    let manifest = fault.manifest("chapter-4").unwrap();
    for n in 0..2500 {
        fault.put_manifest(&format!("extra-{n:04}"), manifest.clone());
    }

    let expected = fault.tags();
    assert!(expected.len() > 2000);
    assert_eq!(registry.tags().unwrap(), expected);

    fault.list_tags_unpaged();
    assert_eq!(registry.tags().unwrap(), expected);
}

/// A raw pull reads a tag's manifest as stored and the config blob it names,
/// whatever the document holds; an absent tag is the registry's absence.
#[test]
fn a_raw_pull_is_the_stored_manifest_and_its_config() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/raw");
    let (_, second) = publish_chapters(&registry);

    let tag = ToyProfile.tag_for_sequence(second.sequence).unwrap();
    let raw = registry.pull_raw(&tag).unwrap();
    let stored = fault.manifest(&tag).unwrap();
    assert_eq!(raw.digest, Digest::compute(&stored));
    assert_eq!(
        raw.manifest,
        serde_json::from_slice::<Manifest>(&stored).unwrap()
    );
    assert_eq!(raw.config, second.canonicalize().unwrap());

    let err = registry.pull_raw("chapter-9").unwrap_err();
    assert!(err.is_absent(), "{err:?}");
    assert!(registry.pull_raw("not a tag").is_err());
}

/// A tip manifest the registry fails to serve is not a gone tip. Its read has
/// the diff manifest's budget: cut off once, it is read again; cut off every
/// time, the budget runs out; a refusal other than a 404 is itself, once.
#[test]
fn a_tip_the_registry_cannot_serve_is_not_a_gone_tip() {
    let _serial = exclusive();

    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/flaky-tip");
    publish_chapters(&registry);

    let retries = Arc::new(Retries::default());
    registry.observe(Observer::new(retries.clone()));
    let key = "manifests/chapter-4.tip";

    fault.fail_next(key, &[Fault::Truncate]);
    let snapshot = registry.pull_sequence(&ToyProfile, 4).unwrap();
    assert!(snapshot.tip_manifest().is_some());
    assert_eq!(fault.gets(key), 2, "the tip manifest was not read again");
    assert_eq!(retries.seen(), vec![(1, DEFAULT_READ_ATTEMPTS - 1)]);

    fault.fail_always(key, Fault::Truncate);
    let before = fault.gets(key);
    let err = registry.pull_sequence(&ToyProfile, 4).unwrap_err();
    assert!(
        matches!(&err, Error::RetriesExhausted { attempts, .. } if *attempts == DEFAULT_READ_ATTEMPTS),
        "{err:?}"
    );
    assert!(err.to_string().contains("chapter-4.tip"), "{err}");
    assert!(!err.is_absent());
    assert_eq!(fault.gets(key) - before, DEFAULT_READ_ATTEMPTS as usize);

    for code in [403, 429] {
        fault.fail_always(key, Fault::Status(code));
        let before = fault.gets(key);
        for err in [
            registry.pull_sequence(&ToyProfile, 4).unwrap_err(),
            registry.latest(&ToyProfile).unwrap_err(),
        ] {
            assert!(matches!(err, Error::Registry(_)), "a {code} became {err:?}");
            assert!(!err.is_absent());
        }
        assert_eq!(fault.gets(key) - before, 2, "a {code} was retried");
    }
}

/// A tip manifest of another inscription under this sequence's `.tip` tag is
/// refused, rather than read as this sequence's tip.
#[test]
fn a_tip_manifest_of_another_inscription_is_refused() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/foreign");
    write_snapshot(&registry, 3);

    // Another sequence 3, with other layers, published elsewhere.
    let elsewhere = FaultRegistry::spawn();
    let other = faulty(&elsewhere, "stelae/foreign");
    other
        .seal(&ToyProfile, &write_chapter_layers(&other, 3))
        .unwrap();

    fault.put_manifest(
        "chapter-3.tip",
        elsewhere.manifest("chapter-3.tip").unwrap(),
    );

    let err = registry.pull_sequence(&ToyProfile, 3).unwrap_err();
    assert!(
        matches!(&err, Error::ManifestMismatch(m) if m.contains("the tip manifest's config is")),
        "{err:?}"
    );
}

/// A tip manifest whose layer lists `urls`, for a blob the repository lacks,
/// is refused, and no request leaves for them: not on the pull, and not on a
/// raw blob read, which checks no envelope.
#[test]
fn a_layer_listing_urls_is_refused_and_never_followed() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/urls");
    write_snapshot(&registry, 3);

    // Somewhere a writer chose, counting every connection made to it.
    let elsewhere = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = elsewhere.local_addr().unwrap();
    let called = Arc::new(AtomicUsize::new(0));
    let counting = Arc::clone(&called);
    std::thread::spawn(move || {
        for stream in elsewhere.incoming() {
            counting.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

    let mut tip: Manifest =
        serde_json::from_slice(&fault.manifest("chapter-3.tip").unwrap()).unwrap();
    tip.layers[0].digest = digest_of(0xee).to_string();
    tip.layers[0].urls = Some(vec![format!("http://{address}/blob")]);
    fault.put_manifest("chapter-3.tip", manifest_bytes(&tip).unwrap());

    let err = registry.pull_sequence(&ToyProfile, 3).unwrap_err();
    assert!(
        matches!(&err, Error::ManifestMismatch(m) if m.contains("lists urls")),
        "{err:?}"
    );

    // The registry answers 404 for the blob; a client handed the `urls` would
    // try them next.
    assert!(registry.pull_raw_blob(&tip.layers[0]).is_err());

    assert_eq!(called.load(Ordering::SeqCst), 0, "a request left for urls");
}

/// A seal interrupted after each of its steps resumes to the same result.
///
/// The steps are the seal's own: the layer blobs, the config blob, the tip
/// manifest, the diff manifest and the moving tag. Each case refuses one
/// write, so the steps before it are done and none after it is. That leaves no
/// sequence tag without its tip, and `latest` on the sequence before. Then the
/// same transport seals again, or a new one publishes the sequence again, and
/// the registry holds exactly what an uninterrupted publish leaves.
///
/// A refused layer upload is the one case only a new publish recovers, as
/// [`Error::LayerNotWritten`] says.
#[test]
fn a_seal_interrupted_after_each_step_resumes_to_the_same_result() {
    let clean = FaultRegistry::spawn();
    let (_, second) = publish_chapters(&faulty(&clean, "stelae/steps"));
    let expected = tagged(&clean);
    let standing = clean.manifest("chapter-3").unwrap();

    let notes_blob = clean.layers()[0].clone();
    let config = second.digest().unwrap().to_string();

    // The write refused, and the tags the interrupted seal leaves for 4.
    let steps: [(&str, String, &[&str]); 5] = [
        ("during the layers", notes_blob.clone(), &[]),
        ("after the layers", config.clone(), &[]),
        (
            "after the config",
            "manifests/chapter-4.tip".to_owned(),
            &[],
        ),
        (
            "after the tip manifest",
            "manifests/chapter-4".to_owned(),
            &["chapter-4.tip"],
        ),
        (
            "after the diff manifest",
            "manifests/latest".to_owned(),
            &["chapter-4", "chapter-4.tip"],
        ),
    ];

    for (index, (step, refused, left)) in steps.iter().enumerate() {
        for again in ["sealing again", "publishing again"] {
            if index == 0 && again == "sealing again" {
                continue;
            }

            let fault = FaultRegistry::spawn();
            let registry = faulty(&fault, "stelae/steps");

            let first = write_chapter_layers(&registry, 3);
            registry.seal(&ToyProfile, &first).unwrap();

            fault.refuse_puts(refused, 400);

            let interrupted = linked_chapter(&registry, &first);
            registry
                .seal(&ToyProfile, &interrupted)
                .expect_err("a refused write was not the seal's failure");

            let mut tags: Vec<String> = ["chapter-3", "chapter-3.tip", "latest"]
                .into_iter()
                .chain(left.iter().copied())
                .map(str::to_owned)
                .collect();
            tags.sort();

            assert_eq!(fault.tags(), tags, "{step}");
            assert_eq!(fault.manifest("latest").unwrap(), standing, "{step}");
            assert_eq!(fault.blob(&config).is_some(), index >= 2, "{step}");

            fault.accept_puts();

            if again == "sealing again" {
                registry.seal(&ToyProfile, &interrupted).unwrap();
            } else {
                drop(registry);
                let registry = faulty(&fault, "stelae/steps");
                let resumed = linked_chapter(&registry, &first);
                assert_eq!(resumed, interrupted);
                registry.seal(&ToyProfile, &resumed).unwrap();
            }

            assert!(
                tagged(&fault) == expected,
                "{step}, {again}: the result differs"
            );
        }
    }
}

/// Chapter `sequence`'s layers for the size test: three notes in `diff` and an
/// index of three entries in `tip`, every number the same width at every
/// sequence from 100 to 999. Nothing is sealed.
fn sized_chapter<W: SnapshotWriter>(snapshot: &W, sequence: u64) -> Inscription {
    let (notes_header, notes_scope) = notes_scope(sequence);
    let (index_header, index_scope) = index_scope(sequence);

    let records = |from: u64| -> Vec<CanonicalCbor> {
        (from..from + 3)
            .map(|n| note_record(sequence * 10 + n))
            .collect()
    };

    let notes = snapshot
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("notes", notes_header, notes_scope),
            COMPRESSION_LEVEL,
            &records(1),
        )
        .unwrap();

    let index = snapshot
        .write_layer(
            &ToyProfile,
            &LayerSpec::new("index", index_header, index_scope),
            COMPRESSION_LEVEL,
            &records(4),
        )
        .unwrap();

    let mut inscription = chapter_inscription(sequence);
    inscription.diff = vec![notes.descriptor];
    inscription.tip = vec![index.descriptor];

    inscription
}

/// Done criterion 1: neither manifest nor the inscription grows with the
/// chain.
///
/// Fifty sequences are published, each linked to the one before. Each adds one
/// notes layer to `diff` and carries one index in `tip`. Every document of the
/// fiftieth is exactly the size of the second's, the first with a link. What a
/// publish writes depends on what its sequence adds, not on how many came
/// before.
///
/// The lineage starts at 100 (a lineage may start at any sequence), so every
/// number the documents carry has the same width throughout: sequences, links,
/// scopes, record ids and sizes. That is what makes "the same size" exact.
#[test]
fn neither_manifest_nor_the_inscription_grows_with_the_chain() {
    const FIRST: u64 = 100;
    const SEQUENCES: u64 = 50;

    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/sizes");

    let mut previous: Option<Inscription> = None;
    let mut sizes = Vec::new();

    for sequence in FIRST..FIRST + SEQUENCES {
        let mut inscription = sized_chapter(&registry, sequence);
        inscription.previous = link_for(previous.as_ref(), sequence).unwrap();

        let identity = registry.seal(&ToyProfile, &inscription).unwrap();

        let tag = ToyProfile.tag_for_sequence(sequence).unwrap();
        let diff = fault.manifest(&tag).unwrap().len();
        let tip = fault.manifest(&format!("{tag}{TIP_SUFFIX}")).unwrap().len();
        let config = fault.blob(&identity.to_string()).unwrap().len();

        sizes.push((diff, tip, config));
        previous = Some(inscription);
    }

    let last = previous.unwrap();
    assert_eq!(last.sequence, FIRST + SEQUENCES - 1);
    assert_eq!(last.previous.unwrap().sequence, FIRST + SEQUENCES - 2);
    assert_eq!((last.diff.len(), last.tip.len()), (1, 1));

    let (second, fiftieth) = (sizes[1], sizes[sizes.len() - 1]);

    println!(
        "diff manifest, tip manifest, inscription: {second:?} bytes at the second \
         sequence, {fiftieth:?} at the fiftieth"
    );

    assert_eq!(fiftieth, second, "a document grew with the chain");

    for (offset, size) in sizes.iter().enumerate().skip(1) {
        assert_eq!(*size, second, "sequence {}", FIRST + offset as u64);
    }
}

// ---------------------------------------------------------------------------
// A snapshot resolved through its chain
// ---------------------------------------------------------------------------

/// Chapters `first..=last` sealed in turn through `registry`, each linked to
/// the one before: its notes in `diff`, its index in `tip`, and parameters of
/// its own.
fn publish_lineage<W: SnapshotWriter>(registry: &W, first: u64, last: u64) -> Vec<Inscription> {
    let mut published: Vec<Inscription> = Vec::new();

    for sequence in first..=last {
        let mut inscription = write_chapter_layers(registry, sequence);
        inscription.parameters = json!({"noteWidth": 40 + sequence});
        inscription.previous = link_for(published.last(), sequence).unwrap();

        registry.seal(&ToyProfile, &inscription).unwrap();
        published.push(inscription);
    }

    published
}

/// A transport on `fault` that walks a chain `window` sequences at a time.
fn walking(fault: &FaultRegistry, repository: &str, window: usize) -> Registry {
    install_crypto_provider();

    Registry::open(
        &fault.url(repository).parse().unwrap(),
        Options {
            insecure: true,
            read_delay: Duration::from_millis(1),
            chain_window: window,
            ..Default::default()
        },
    )
    .unwrap()
}

/// The content records of each layer of `layers`, streamed from `snapshot`
/// ahead of the caller and each proven against its descriptor.
fn restored<R: SnapshotReader>(snapshot: &R, layers: &[LayerDescriptor]) -> Vec<Vec<Vec<u8>>> {
    let index = snapshot.blob_index().unwrap();

    snapshot
        .stream_layers(&index, &ToyProfile, layers.to_vec(), Limits::default(), 4)
        .zip(layers)
        .map(|(reader, descriptor)| {
            let mut reader = reader.unwrap();
            let mut records = Vec::new();

            while let Some(record) = reader.next_record() {
                records.push(record.unwrap().to_vec());
            }

            assert_eq!(reader.finish().unwrap().diff_id, descriptor.diff_id);

            records
        })
        .collect()
}

/// What [`publish_lineage`] wrote into the layer set of its last chapter:
/// every chapter's notes, then the last chapter's index.
fn lineage_records(published: &[Inscription]) -> Vec<Vec<Vec<u8>>> {
    let bytes = |records: Vec<CanonicalCbor>| -> Vec<Vec<u8>> {
        records.iter().map(|r| r.as_bytes().to_vec()).collect()
    };
    let head = published.last().unwrap().sequence;

    published
        .iter()
        .map(|chapter| bytes(chapter_notes(chapter.sequence)))
        .chain([bytes((1..=head).map(note_record).collect())])
        .collect()
}

/// Done criterion 1: a five-sequence chain restores from a registry through
/// the toy profile.
///
/// The walk reads two sequences at a time, so it takes two windows. The
/// result is the whole snapshot: every inscription back to the first, the
/// layer set in order, each layer's own inscription, a blob index and
/// compressed sizes over all of it, and the records.
#[test]
fn a_five_sequence_chain_restores_through_the_toy_profile() {
    let fault = FaultRegistry::spawn();
    let published = publish_lineage(&faulty(&fault, "stelae/five"), 1, 5);
    let registry = walking(&fault, "stelae/five", 2);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let chain = snapshot.chain().unwrap();

    assert_eq!(chain.inscriptions(), &published[..]);
    assert_eq!(chain.identity(), published[4].digest().unwrap());
    assert_eq!(snapshot.read_inscription().unwrap(), published[4]);

    let layers: Vec<LayerDescriptor> = chain.descriptors().cloned().collect();
    let expected: Vec<LayerDescriptor> = published
        .iter()
        .map(|chapter| chapter.diff[0].clone())
        .chain([published[4].tip[0].clone()])
        .collect();
    assert_eq!(layers, expected);

    for layer in chain.layers() {
        assert_eq!(
            chain.origin(layer).unwrap().parameters,
            json!({"noteWidth": 40 + layer.sequence}),
        );
    }

    let index = snapshot.blob_index().unwrap();
    assert_eq!(index.len(), 6);

    let remaining = Remaining::of(&snapshot, &index, &layers).unwrap();
    assert_eq!((remaining.layers, remaining.unsized_layers), (6, 0));
    assert_eq!(remaining.compressed_bytes, snapshot.total_compressed_size());

    assert_eq!(restored(&snapshot, &layers), lineage_records(&published));

    // Each earlier diff manifest once, no earlier tip, nothing below the
    // first sequence.
    for sequence in 1..=4 {
        assert_eq!(fault.gets(&format!("manifests/chapter-{sequence}")), 1);
        assert_eq!(fault.gets(&format!("manifests/chapter-{sequence}.tip")), 0);
    }
    assert_eq!(fault.gets("manifests/chapter-0"), 0);

    // A sequence inside the chain resolves to its own tip.
    let fourth = registry.resolve_sequence(&ToyProfile, 4).unwrap();
    let chain = fourth.chain().unwrap();
    assert_eq!(chain.inscriptions(), &published[..4]);

    let layers: Vec<LayerDescriptor> = chain.descriptors().cloned().collect();
    assert_eq!(layers.last(), Some(&published[3].tip[0]));
    assert_eq!(restored(&fourth, &layers), lineage_records(&published[..4]));

    // A pull follows no link.
    let pulled = registry.pull_latest(&ToyProfile).unwrap();
    assert!(pulled.chain().is_none());
    assert_eq!(pulled.blob_index().unwrap().len(), 2);
}

/// Copy the layout at `root` into `repository` on `registry`, blob for blob:
/// every blob as it is stored, then every tag `index.json` holds, tips first
/// and `latest` last, each manifest pushed as the bytes the layout stores.
fn push_layout(registry: &str, repository: &str, auth: &Auth, tls: bool, root: &std::path::Path) {
    install_crypto_provider();

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let client = oci_client::Client::new(oci_client::client::ClientConfig {
        protocol: if tls {
            oci_client::client::ClientProtocol::Https
        } else {
            oci_client::client::ClientProtocol::Http
        },
        use_monolithic_push: true,
        ..Default::default()
    });

    let auth = match auth {
        Auth::Basic { user, password } => {
            oci_client::secrets::RegistryAuth::Basic(user.clone(), password.clone())
        }
        Auth::Bearer(token) => oci_client::secrets::RegistryAuth::Bearer(token.clone()),
        Auth::Anonymous => oci_client::secrets::RegistryAuth::Anonymous,
    };

    let reference = |tag: &str| {
        oci_client::Reference::with_tag(registry.to_owned(), repository.to_owned(), tag.to_owned())
    };

    runtime.block_on(client.store_auth_if_needed(reference("latest").resolve_registry(), &auth));

    for entry in std::fs::read_dir(root.join("blobs").join(Digest::ALGORITHM)).unwrap() {
        let entry = entry.unwrap();
        let digest = format!("sha256:{}", entry.file_name().to_string_lossy());

        runtime
            .block_on(client.push_blob(
                &reference("latest"),
                std::fs::read(entry.path()).unwrap(),
                &digest,
            ))
            .unwrap();
    }

    let layout = SnapshotDir::open(root).unwrap();
    let mut tags: Vec<_> = layout.tags().unwrap().into_iter().collect();
    tags.sort_by_key(|(tag, _)| match tag.as_str() {
        "latest" => 2,
        tag if tag.ends_with(TIP_SUFFIX) => 0,
        _ => 1,
    });

    for (tag, entry) in tags {
        let body = std::fs::read(layout.blob_path(&entry.digest.parse().unwrap())).unwrap();

        runtime
            .block_on(client.push_manifest_raw(
                &reference(&tag),
                body,
                http::HeaderValue::from_static(oci_client::manifest::OCI_IMAGE_MEDIA_TYPE),
            ))
            .unwrap();
    }
}

/// The registry repository a layout was copied into holds the same snapshot:
/// it serves the layout's own manifest bytes under every tag, and resolves to
/// the same chain, blob map, compressed sizes and records.
fn assert_parity(
    layout: &SnapshotDir,
    registry: &Registry,
    served: impl Fn(&str) -> Vec<u8>,
    published: &[Inscription],
) {
    for (tag, entry) in layout.tags().unwrap() {
        let stored = std::fs::read(layout.blob_path(&entry.digest.parse().unwrap())).unwrap();
        assert_eq!(served(&tag), stored, "{tag}");
    }

    let from_disk = layout.resolve_latest(&ToyProfile).unwrap();
    let pulled = registry.resolve_latest(&ToyProfile).unwrap();

    assert_eq!(pulled.chain().unwrap(), from_disk.chain().unwrap());
    assert_eq!(pulled.chain().unwrap().inscriptions(), published);
    assert_eq!(pulled.manifest(), from_disk.manifest());
    assert_eq!(pulled.tip_manifest(), from_disk.tip_manifest());

    let layers: Vec<LayerDescriptor> = from_disk.chain().unwrap().descriptors().cloned().collect();
    let (pulled_index, disk_index) = (
        pulled.blob_index().unwrap(),
        from_disk.blob_index().unwrap(),
    );

    assert_eq!(pulled_index.len(), disk_index.len());

    for layer in &layers {
        assert_eq!(
            pulled_index.blob_for(&layer.diff_id),
            disk_index.blob_for(&layer.diff_id),
            "{:?}",
            layer.scope,
        );
        assert_eq!(
            pulled.compressed_size(&pulled_index, layer).unwrap(),
            from_disk.compressed_size(&disk_index, layer).unwrap(),
            "{:?}",
            layer.scope,
        );
    }

    assert_eq!(restored(&pulled, &layers), restored(&from_disk, &layers));
    assert_eq!(restored(&pulled, &layers), lineage_records(published));
}

/// Parity: a lineage sealed into a directory and pushed blob for blob to the
/// in-process registry pulls back identical.
#[test]
fn a_layout_pushed_blob_for_blob_pulls_back_identical() {
    let temp = tempfile::tempdir().unwrap();
    let layout = SnapshotDir::create(temp.path()).unwrap();
    let published = publish_lineage(&layout, 1, 3);

    let fault = FaultRegistry::spawn();
    push_layout(
        &fault.address(),
        "stelae/layout",
        &Auth::Anonymous,
        false,
        temp.path(),
    );

    assert_parity(
        &layout,
        &faulty(&fault, "stelae/layout"),
        |tag| fault.manifest(tag).unwrap(),
        &published,
    );
}

/// The same parity against a real registry.
#[test]
#[ignore = "spawns a registry"]
fn a_layout_pushed_to_a_registry_pulls_back_identical() {
    let _serial = exclusive();

    let temp = tempfile::tempdir().unwrap();
    let layout = SnapshotDir::create(temp.path()).unwrap();
    let published = publish_lineage(&layout, 1, 3);

    let fixture = Fixture::spawn();
    push_layout(
        &fixture.address(),
        &fixture.path("stelae/layout"),
        &fixture.credentials(),
        fixture.tls,
        temp.path(),
    );

    assert_parity(
        &layout,
        &fixture.registry("stelae/layout"),
        |tag| fixture.manifest_raw("stelae/layout", tag),
        &published,
    );
}

/// A lineage may start at a later sequence. The walk ends at its first
/// inscription, and the sequences it read ahead below it were absent and are
/// dropped.
#[test]
fn a_chain_that_starts_at_a_later_sequence_resolves() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/late");
    let published = publish_lineage(&registry, 100, 104);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let chain = snapshot.chain().unwrap();

    assert_eq!(chain.inscriptions(), &published[..]);
    assert_eq!(chain.first().sequence, 100);
    assert_eq!(chain.first().previous, None);

    // One window from the head's link, 103 down to 88.
    assert_eq!(fault.gets("manifests/chapter-99"), 1);
    assert_eq!(fault.gets("manifests/chapter-88"), 1);
    assert_eq!(fault.gets("manifests/chapter-87"), 0);

    let layers: Vec<LayerDescriptor> = chain.descriptors().cloned().collect();
    assert_eq!(restored(&snapshot, &layers), lineage_records(&published));
}

/// Done criterion 2, the first failure: a document missing inside the chain
/// is its own error, naming both sequences, and not absence.
#[test]
fn a_document_missing_inside_the_chain_is_not_an_absent_snapshot() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/missing");
    publish_lineage(&registry, 1, 5);

    fault.forget_manifest("chapter-2");

    for err in [
        registry.resolve_latest(&ToyProfile).unwrap_err(),
        registry.resolve_sequence(&ToyProfile, 3).unwrap_err(),
    ] {
        assert!(
            matches!(
                err,
                Error::MissingLink {
                    from: 3,
                    sequence: 2
                }
            ),
            "{err:?}"
        );
        assert!(!err.is_absent());
    }

    // The head alone still reads, and the snapshot before the gap resolves.
    assert!(registry.latest(&ToyProfile).unwrap().is_some());
    let first = registry.resolve_sequence(&ToyProfile, 1).unwrap();
    assert_eq!(first.chain().unwrap().inscriptions().len(), 1);
}

/// A diff manifest whose inscription is gone is a document missing inside the
/// chain as well. The head's own inscription gone is the registry's error, and
/// not absence either: the repository holds a snapshot there.
#[test]
fn a_missing_inscription_inside_the_chain_is_a_missing_link() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/missing-inscription");
    let published = publish_lineage(&registry, 1, 5);

    fault.fail_always(
        &published[1].digest().unwrap().to_string(),
        Fault::Status(404),
    );

    let err = registry.resolve_latest(&ToyProfile).unwrap_err();
    assert!(
        matches!(
            err,
            Error::MissingLink {
                from: 3,
                sequence: 2
            }
        ),
        "{err:?}"
    );
    assert!(!err.is_absent());

    fault.fail_always(
        &published[4].digest().unwrap().to_string(),
        Fault::Status(404),
    );

    let err = registry.latest(&ToyProfile).unwrap_err();
    assert!(matches!(err, Error::Registry(_)), "{err:?}");
    assert!(!err.is_absent(), "{err:?}");
}

/// A link the registry cannot read ends the resolve with the registry's own
/// failure, never as a broken chain: a body cut off on every attempt, or a
/// refusal, of the diff manifest or of the inscription.
#[test]
fn a_link_the_registry_cannot_read_is_not_a_missing_link() {
    let unreadable = |key: fn(&[Inscription]) -> String, spoil: Fault| -> Error {
        let fault = FaultRegistry::spawn();
        let registry = faulty(&fault, "stelae/unreadable");
        let published = publish_lineage(&registry, 1, 5);

        let key = key(&published);
        fault.fail_always(&key, spoil);

        let err = registry.resolve_latest(&ToyProfile).unwrap_err();
        assert!(!err.is_absent(), "{key}: {err:?}");
        assert!(!matches!(err, Error::MissingLink { .. }), "{key}: {err:?}");
        err
    };
    let keys: [fn(&[Inscription]) -> String; 2] = [
        |_| "manifests/chapter-2".to_owned(),
        |published| published[1].digest().unwrap().to_string(),
    ];

    for key in keys {
        let err = unreadable(key, Fault::Truncate);
        assert!(
            matches!(&err, Error::RetriesExhausted { attempts, .. }
                if *attempts == DEFAULT_READ_ATTEMPTS),
            "{err:?}"
        );

        let err = unreadable(key, Fault::Status(403));
        assert!(matches!(err, Error::Registry(_)), "{err:?}");
    }
}

/// A profile refusing the tag of a sequence the chain needs ends the resolve
/// with that refusal.
#[test]
fn a_linked_tag_the_profile_refuses_ends_the_resolve() {
    struct Refusing;

    impl Profile for Refusing {
        fn name(&self) -> &str {
            ToyProfile.name()
        }

        fn version(&self) -> u64 {
            ToyProfile.version()
        }

        fn kinds(&self) -> &[&str] {
            ToyProfile.kinds()
        }

        fn layer_media_type(&self, kind: &str) -> Result<String, Error> {
            ToyProfile.layer_media_type(kind)
        }

        fn tag_for_sequence(&self, sequence: u64) -> Result<String, Error> {
            match sequence {
                2 => Err(Error::InvalidTag {
                    value: "chapter-2".to_owned(),
                    reason: "refused".to_owned(),
                }),
                _ => ToyProfile.tag_for_sequence(sequence),
            }
        }
    }

    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/refused");
    publish_lineage(&registry, 1, 5);

    let err = registry.resolve_latest(&Refusing).unwrap_err();
    assert!(
        matches!(&err, Error::InvalidTag { value, reason }
            if value == "chapter-2" && reason == "refused"),
        "{err:?}"
    );
    assert_eq!(fault.gets("manifests/chapter-2"), 0);
}

/// Done criterion 2, the second failure: a deleted tip refuses a restore at
/// its own sequence and at no later one, because only the head's tip is read.
#[test]
fn a_deleted_tip_refuses_only_its_own_sequence() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/deleted");
    publish_lineage(&registry, 1, 5);

    fault.forget_manifest("chapter-3.tip");

    let err = registry.resolve_sequence(&ToyProfile, 3).unwrap_err();
    assert!(
        matches!(&err, Error::TipGone { sequence: 3, tag } if tag == "chapter-3.tip"),
        "{err:?}"
    );
    assert!(!err.is_absent());

    let latest = registry.resolve_latest(&ToyProfile).unwrap();
    assert_eq!(latest.chain().unwrap().inscriptions().len(), 5);

    fault.forget_manifest("chapter-5.tip");

    let err = registry.resolve_latest(&ToyProfile).unwrap_err();
    assert!(matches!(err, Error::TipGone { sequence: 5, .. }), "{err:?}");
}

/// Done criterion 2, the third failure: a head the repository does not hold
/// is absence, and only that is.
#[test]
fn an_absent_head_is_absence() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/absent");

    let err = registry.resolve_latest(&ToyProfile).unwrap_err();
    assert!(err.is_absent(), "{err:?}");

    publish_lineage(&registry, 1, 5);

    let err = registry.resolve_sequence(&ToyProfile, 9).unwrap_err();
    assert!(err.is_absent(), "{err:?}");
    assert!(matches!(err, Error::Registry(_)), "{err:?}");
}

/// A link answered with another document is refused: one already in the
/// chain is a loop, and any other is a digest the link does not name.
#[test]
fn a_link_answered_with_another_document_is_refused() {
    let fault = FaultRegistry::spawn();
    let registry = faulty(&fault, "stelae/substituted");
    publish_lineage(&registry, 1, 5);

    fault.put_manifest("chapter-3", fault.manifest("chapter-5").unwrap());

    let err = registry.resolve_latest(&ToyProfile).unwrap_err();
    assert!(
        matches!(&err, Error::LinkInvariant(why) if why.contains("loop")),
        "{err:?}"
    );

    fault.put_manifest("chapter-3", fault.manifest("chapter-2").unwrap());

    let err = registry.resolve_latest(&ToyProfile).unwrap_err();
    assert!(
        matches!(&err, Error::DigestMismatch { subject, .. }
            if subject.contains("sequence 3, linked from sequence 4")),
        "{err:?}"
    );
}

/// A walk reads a window of sequences at once, and the window is the bound:
/// with every manifest answered slowly, three at once and never more.
#[test]
fn a_walk_reads_its_documents_in_bounded_windows() {
    let _serial = exclusive();

    let fault = FaultRegistry::spawn();
    publish_lineage(&faulty(&fault, "stelae/windows"), 1, 8);

    let slow: Vec<String> = (0..=7)
        .map(|sequence| format!("manifests/chapter-{sequence}"))
        .collect();
    fault.delay(&slow, Duration::from_millis(100));

    let registry = walking(&fault, "stelae/windows", 3);
    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();

    assert_eq!(snapshot.chain().unwrap().inscriptions().len(), 8);
    assert_eq!(fault.manifests_peak(), 3, "the window was not the bound");

    for key in &slow {
        assert_eq!(fault.gets(key), 1, "{key} was read twice");
    }
}

/// Layers come back in the order they were named when later downloads finish
/// first, and each one proves its own layer. The order is the caller's: here
/// the chain's layer set, newest first.
#[test]
fn a_read_ahead_hands_layers_back_in_order() {
    let _serial = exclusive();

    let (fault, registry, mut layers, _) = published_layers("stelae/ahead-order", 4, None);
    layers.reverse();
    let mut blobs = fault.listed();
    blobs.reverse();

    // The earliest layer named is the slowest, so the downloads land back to
    // front.
    for (position, blob) in blobs.iter().enumerate() {
        let delay = Duration::from_millis(100 * (blobs.len() - position) as u64);
        fault.delay(std::slice::from_ref(blob), delay);
    }

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut taken = 0;
    for (reader, descriptor) in snapshot
        .stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 8)
        .zip(&layers)
    {
        prove(reader.unwrap(), descriptor);
        taken += 1;
    }

    assert_eq!(taken, layers.len());

    let mut back_to_front = blobs.clone();
    back_to_front.reverse();
    assert_eq!(
        fault.served(),
        back_to_front,
        "the downloads did not finish out of order",
    );
}

/// No more than the depth of layers are downloading or staged beyond the one
/// the caller holds: a staged layer the caller has not taken holds back the
/// next pull.
#[test]
fn a_read_ahead_is_bounded_by_its_depth() {
    let _serial = exclusive();

    let (fault, registry, layers, _) = published_layers("stelae/ahead-bound", 8, None);
    fault.delay(&fault.listed(), Duration::from_millis(50));

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 3);

    // Holding the first layer, the two behind it land and are staged, and
    // nothing past them starts.
    let first = stream.next().unwrap().unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(fetched(&fault), sorted(&fault.listed()[..3]));
    prove(first, &layers[0]);

    for descriptor in &layers[1..] {
        prove(stream.next().unwrap().unwrap(), descriptor);
    }
    assert!(stream.next().is_none());

    assert_eq!(
        fault.peak(),
        3,
        "the depth was not the bound on GETs at once"
    );
    assert_eq!(
        fetched(&fault),
        sorted(&fault.listed()),
        "a layer was fetched twice",
    );
}

/// The profile a read-ahead is handed, noting the thread of every layer
/// opened against it: opening a layer asks the profile its name once.
#[derive(Default)]
struct Opening(Mutex<Vec<std::thread::ThreadId>>);

impl Opening {
    fn opened(&self) -> Vec<std::thread::ThreadId> {
        self.0.lock().unwrap().clone()
    }
}

impl Profile for Opening {
    fn name(&self) -> &str {
        self.0.lock().unwrap().push(std::thread::current().id());

        PROFILE_NAME
    }

    fn version(&self) -> u64 {
        ToyProfile.version()
    }

    fn kinds(&self) -> &[&str] {
        &["notes", "index"]
    }

    fn layer_media_type(&self, kind: &str) -> Result<String, Error> {
        ToyProfile.layer_media_type(kind)
    }

    fn tag_for_sequence(&self, sequence: u64) -> Result<String, Error> {
        ToyProfile.tag_for_sequence(sequence)
    }
}

/// A layer is opened when the caller takes it, on the caller's thread; until
/// then a staged blob is a file.
#[test]
fn a_read_ahead_opens_a_layer_only_when_it_is_taken() {
    let _serial = exclusive();

    let (_fault, registry, layers, moved) = published_layers("stelae/ahead-open", 4, None);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();
    let total = snapshot.total_compressed_size();
    let opening = Opening::default();
    let caller = std::thread::current().id();

    let mut stream = snapshot.stream_layers(&index, &opening, layers.clone(), Limits::default(), 4);
    let first = stream.next().unwrap().unwrap();

    eventually("every blob to land", || moved.bytes() == total);
    assert_eq!(opening.opened(), vec![caller], "a layer was opened untaken");

    for descriptor in &layers[1..] {
        prove(stream.next().unwrap().unwrap(), descriptor);
    }
    prove(first, &layers[0]);

    assert_eq!(opening.opened(), vec![caller; layers.len()]);
}

/// Each take opens the layer it hands over and no other, however many staged
/// layers behind it have finished.
#[test]
fn a_read_ahead_opens_only_the_layer_each_take_hands_over() {
    let _serial = exclusive();

    let (_fault, registry, layers, moved) = published_layers("stelae/ahead-open-each", 4, None);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();
    let total = snapshot.total_compressed_size();
    let opening = Opening::default();
    let caller = std::thread::current().id();

    let mut stream = snapshot.stream_layers(&index, &opening, layers.clone(), Limits::default(), 4);

    for (taken, descriptor) in layers.iter().enumerate() {
        let reader = stream.next().unwrap().unwrap();

        if taken == 0 {
            // Landed is not yet finished: give the pulls time to hand their
            // files back, so the next take finds them all staged.
            eventually("every blob to land", || moved.bytes() == total);
            std::thread::sleep(Duration::from_millis(100));
        }

        assert_eq!(
            opening.opened(),
            vec![caller; taken + 1],
            "take {taken} opened a layer it did not hand over",
        );
        prove(reader, descriptor);
    }
}

/// A layer that fails on every attempt is reported at its own turn, after
/// every layer before it, and the stream ends there with nothing left running.
#[test]
fn a_read_ahead_reports_a_failed_layer_at_its_turn() {
    let _serial = exclusive();

    let (fault, registry, layers, moved) = published_layers("stelae/ahead-error", 5, None);
    let blobs = fault.listed();

    // The failing layer gives up well before the two in front of it land.
    fault.delay(&blobs[..2], Duration::from_millis(200));
    fault.fail_always(&blobs[2], Fault::Truncate);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 8);

    prove(stream.next().unwrap().unwrap(), &layers[0]);
    prove(stream.next().unwrap().unwrap(), &layers[1]);

    let failed = stream.next().unwrap().unwrap_err();
    let Error::RetriesExhausted { attempts, .. } = &failed else {
        panic!("not an exhausted read: {failed:?}");
    };
    assert_eq!(*attempts, DEFAULT_READ_ATTEMPTS);
    assert!(failed.to_string().contains(&blobs[2]), "{failed}");
    assert!(
        stream.next().is_none(),
        "a layer was handed over after the error"
    );

    let served = fault.served();
    let gave_up = served.iter().rposition(|blob| *blob == blobs[2]).unwrap();
    let first = served.iter().position(|blob| *blob == blobs[0]).unwrap();
    assert!(
        gave_up < first,
        "the failure was not ready before its turn: {served:?}"
    );

    drop(stream);

    let (gets, bytes) = (fault.arrived().len(), moved.bytes());
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(fault.arrived().len(), gets, "a pull was still fetching");
    assert_eq!(moved.bytes(), bytes, "a pull was still writing");
}

/// A layer the manifest does not place is refused at its own turn on a
/// read-ahead as well, and nothing named after it is fetched.
#[test]
fn a_read_ahead_refuses_an_unplaced_layer_at_its_turn() {
    let _serial = exclusive();

    let (fault, registry, layers, _) = published_layers("stelae/ahead-absent", 4, None);
    let blobs = fault.listed();

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut absent = layers[0].clone();
    absent.diff_id = Digest::from_bytes([0xab; 32]);
    let layers = vec![
        layers[0].clone(),
        absent,
        layers[1].clone(),
        layers[2].clone(),
    ];

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 8);

    prove(stream.next().unwrap().unwrap(), &layers[0]);

    // Time for any pull started past the refusal to reach the registry.
    std::thread::sleep(Duration::from_millis(100));

    assert!(matches!(
        stream.next(),
        Some(Err(Error::LayerNotFound { .. }))
    ));
    assert!(
        stream.next().is_none(),
        "a layer was handed over after the refusal"
    );
    assert_eq!(
        fault.arrived(),
        vec![blobs[0].clone()],
        "a layer named after the refusal was fetched",
    );
}

/// Dropping the stream partway cancels the pulls in flight and drops the staged
/// ones: nothing is fetched or written after the drop returns, and the staging
/// directory holds nothing.
#[test]
fn dropping_a_read_ahead_cancels_its_pulls() {
    let _serial = exclusive();

    let scratch = tempfile::tempdir().unwrap();
    let staging = scratch.path().join("staging");
    let (fault, registry, layers, moved) =
        published_layers("stelae/ahead-drop", 8, Some(staging.clone()));

    let delay = Duration::from_millis(500);
    fault.delay(&fault.listed(), delay);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 4);

    // Two taken: the third and fourth are staged, the fifth is still waiting
    // on the registry.
    for descriptor in &layers[..2] {
        prove(stream.next().unwrap().unwrap(), descriptor);
    }
    eventually("the fifth pull to reach the registry", || {
        fault.arrived().len() == 5
    });
    assert_eq!(fetched(&fault), sorted(&fault.listed()[..5]));

    let dropping = Instant::now();
    drop(stream);
    assert!(
        dropping.elapsed() < delay,
        "the drop waited out a download instead of cancelling it",
    );

    let (gets, bytes) = (fault.arrived().len(), moved.bytes());

    // Past the delay, so a pull that had not been cancelled would have landed.
    std::thread::sleep(delay + Duration::from_millis(200));
    assert_eq!(fault.arrived().len(), gets, "a GET started after the drop");
    assert_eq!(moved.bytes(), bytes, "a pull wrote after the drop");
    assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 0);
}

/// Dropping the stream cancels a pull that is waiting out its retry backoff:
/// the drop returns at once, and the pull never makes its next attempt.
#[test]
fn dropping_a_read_ahead_cancels_a_pull_waiting_to_retry() {
    let _serial = exclusive();

    let backoff = Duration::from_secs(1);
    let fault = FaultRegistry::spawn();
    let registry = faulty_waiting(&fault, "stelae/ahead-drop-retry", backoff);
    let layers = write_chain(&registry, 8);
    let moved = Arc::new(Moved::default());
    registry.observe(Observer::new(moved.clone()));

    // The fifth layer's first transfer is cut off, so its pull is waiting to
    // try again when the stream is dropped.
    let blob = fault.listed()[4].clone();
    fault.fail_next(&blob, &[Fault::Truncate]);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 4);

    for descriptor in &layers[..2] {
        prove(stream.next().unwrap().unwrap(), descriptor);
    }
    eventually("the fifth pull to be cut off", || {
        moved.retries().len() == 1
    });

    let dropping = Instant::now();
    drop(stream);
    assert!(
        dropping.elapsed() < backoff / 5,
        "the drop waited out a retry's backoff instead of cancelling it",
    );

    // Past the backoff, so a pull that had not been cancelled would have tried
    // again by now.
    std::thread::sleep(backoff + Duration::from_millis(200));
    assert_eq!(fault.gets(&blob), 1, "the cancelled pull tried again");
}

/// A transfer cut off once inside a read-ahead is fetched again: exactly one
/// retry, naming the blob it retries, and the stream completes.
#[test]
fn a_retry_inside_a_read_ahead_is_announced_once() {
    let _serial = exclusive();

    let (fault, registry, layers, moved) = published_layers("stelae/ahead-retry", 8, None);
    let blob = fault.listed()[3].clone();

    fault.fail_next(&blob, &[Fault::Truncate]);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut taken = 0;
    for (reader, descriptor) in snapshot
        .stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 8)
        .zip(&layers)
    {
        prove(reader.unwrap(), descriptor);
        taken += 1;
    }
    assert_eq!(taken, layers.len());

    let retries = moved.retries();
    assert_eq!(retries.len(), 1, "{retries:?}");

    let (attempt, remaining, reason) = &retries[0];
    assert_eq!((*attempt, *remaining), (1, DEFAULT_READ_ATTEMPTS - 1));
    assert!(reason.contains(&blob), "the retry names no blob: {reason}");
    assert_eq!(fault.gets(&blob), 2);
}

/// At a depth of one or none a stream makes the requests a `stream_layer` loop
/// makes, in the same order, and fetches nothing ahead of the caller.
#[test]
fn a_read_ahead_of_one_is_a_stream_layer_loop() {
    let _serial = exclusive();

    let (fault, registry, layers, _) = published_layers("stelae/ahead-serial", 4, None);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    for descriptor in &layers {
        let reader = snapshot
            .stream_layer(&index, &ToyProfile, descriptor, Limits::default())
            .unwrap();
        prove(reader, descriptor);
    }

    let looped = fault.arrived();
    assert_eq!(looped, fault.listed());

    for ahead in [0, 1] {
        fault.forget();

        let mut stream = snapshot.stream_layers(
            &index,
            &ToyProfile,
            layers.clone(),
            Limits::default(),
            ahead,
        );

        let first = stream.next().unwrap().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(fault.arrived().len(), 1, "depth {ahead} fetched ahead");
        prove(first, &layers[0]);

        for (reader, descriptor) in stream.zip(&layers[1..]) {
            prove(reader.unwrap(), descriptor);
        }

        assert_eq!(fault.arrived(), looped, "depth {ahead} is not the loop");
    }
}

/// At a depth of two, the smallest that reads ahead, one layer is fetched
/// while the caller holds another, and no more.
#[test]
fn a_read_ahead_of_two_fetches_one_layer_ahead() {
    let _serial = exclusive();

    let (fault, registry, layers, _) = published_layers("stelae/ahead-two", 4, None);

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let mut stream =
        snapshot.stream_layers(&index, &ToyProfile, layers.clone(), Limits::default(), 2);

    let first = stream.next().unwrap().unwrap();
    eventually("the second pull to reach the registry", || {
        fault.arrived().len() == 2
    });
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        fetched(&fault),
        sorted(&fault.listed()[..2]),
        "depth 2 did not fetch exactly one layer ahead",
    );
    prove(first, &layers[0]);

    for descriptor in &layers[1..] {
        prove(stream.next().unwrap().unwrap(), descriptor);
    }
    assert!(
        stream.next().is_none(),
        "a layer past the last was handed over"
    );
}

/// The wall clock the read-ahead buys: 200 small layers, each behind a 300 ms
/// wait for its first byte (a registry redirect and an object store's first
/// byte), streamed at depths 1, 4 and 8. Depth 8 takes at most a quarter of
/// depth 1.
///
/// About ninety seconds, so it runs only when asked for:
///
/// ```text
/// STELAE_MEASURE_READ_AHEAD=1 cargo test -p stelae --all-features --test oci \
///     read_ahead_wall_clock -- --ignored --nocapture
/// ```
#[test]
#[ignore = "a measurement of about ninety seconds"]
fn read_ahead_wall_clock() {
    if std::env::var_os("STELAE_MEASURE_READ_AHEAD").is_none() {
        eprintln!("read-ahead measurement skipped: STELAE_MEASURE_READ_AHEAD is unset");
        return;
    }

    let _serial = exclusive();

    let (fault, registry, layers, _) = published_layers("stelae/ahead-wall", 200, None);
    fault.delay(&fault.listed(), Duration::from_millis(300));

    let snapshot = registry.resolve_latest(&ToyProfile).unwrap();
    let index = snapshot.blob_index().unwrap();

    let walls: Vec<Duration> = [1, 4, 8]
        .into_iter()
        .map(|ahead| {
            let started = Instant::now();

            for (reader, descriptor) in snapshot
                .stream_layers(
                    &index,
                    &ToyProfile,
                    layers.clone(),
                    Limits::default(),
                    ahead,
                )
                .zip(&layers)
            {
                prove(reader.unwrap(), descriptor);
            }

            let wall = started.elapsed();
            println!("depth {ahead}: {wall:.2?} for {} layers", layers.len());

            wall
        })
        .collect();

    assert!(
        walls[2] * 4 <= walls[0],
        "depth 8 took more than a quarter of depth 1: {walls:?}",
    );
}
