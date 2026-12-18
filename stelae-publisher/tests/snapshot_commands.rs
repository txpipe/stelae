use std::{
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

use stelae::{inscription::Inscription, progress::Observer};
use stelae_cardano::{
    publisher::{publish_once, Destination},
    snapshot::{read_position, Published},
    testing::{loopback::Loopback, open_repository, seal_blank_blocks, Node},
    Auth, Genesis, Point, RestoreSource, Selection,
};

/// A node at its first boundary, published into a network root on disk: the
/// blocks snapshot in its `blocks` layout and the Dolos snapshot in its `dolos`
/// one.
struct Fixture {
    node: Node,
    root: PathBuf,
}

impl Fixture {
    fn published() -> Self {
        let node = Node::new();
        let (genesis, _) = node.replay_to_the_first_boundary();
        let root = node.path().join("root");
        publish_into(&node, &genesis, &root);
        Self { node, root }
    }

    /// [`Fixture::published`], then replayed on to the second boundary and
    /// published again: the root holds sequences 1 and 2, the stores stand
    /// at 2.
    fn published_twice() -> Self {
        let node = Node::new();
        let (genesis, first) = node.replay_to_the_first_boundary();
        let root = node.path().join("root");
        publish_into(&node, &genesis, &root);
        node.replay_to_the_second_boundary(&genesis, &first);
        publish_into(&node, &genesis, &root);
        Self { node, root }
    }

    fn repo(&self) -> String {
        format!("file://{}", self.root.display())
    }

    fn dolos(&self) -> PathBuf {
        self.root.join("dolos")
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"));
        command
            .arg("--config")
            .arg(self.node.config_path())
            .args(args)
            .env_remove("DOLOS_STELAE_USER")
            .env_remove("DOLOS_STELAE_PASSWORD")
            .env_remove("DOLOS_STELAE_TOKEN");
        command
    }

    /// The canonical inscription the `dolos` layout holds at `latest`.
    fn inscription(&self) -> Vec<u8> {
        self.inscription_at(Point::Latest)
    }

    fn inscription_at(&self, point: Point) -> Vec<u8> {
        Published::open(
            &self.node.config,
            &RestoreSource::Dir(self.root.clone()),
            false,
            Auth::Anonymous,
        )
        .unwrap()
        .inspect(point)
        .unwrap()
        .inscription
        .canonicalize()
        .unwrap()
    }

    fn rewrite_inscription(&self, edit: impl FnOnce(&mut Inscription)) {
        rewrite_config(&self.dolos(), |bytes| {
            let mut inscription = Inscription::parse(bytes).unwrap();
            edit(&mut inscription);
            inscription.canonicalize().unwrap()
        });
    }

    /// The largest blob of the `dolos` layout, which is a layer's.
    fn layer_blob(&self) -> PathBuf {
        std::fs::read_dir(self.dolos().join("blobs").join("sha256"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .max_by_key(|blob| std::fs::metadata(blob).unwrap().len())
            .unwrap()
    }
}

/// Publish the stores' boundary into the network root `root` on disk.
fn publish_into(node: &Node, genesis: &Genesis, root: &Path) {
    publish_once(
        &node.config,
        genesis,
        Selection::default(),
        Destination::Directory {
            path: root.to_owned(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();
}

/// Drop `tag` from the layout at `layout`'s index, as a repository that no
/// longer keeps it would.
fn drop_tag(layout: &Path, tag: &str) {
    let path = layout.join("index.json");
    let mut index: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let entries = index["manifests"].as_array_mut().unwrap();
    let held = entries.len();
    entries.retain(|entry| entry["annotations"]["org.opencontainers.image.ref.name"] != tag);
    assert_eq!(entries.len(), held - 1, "{tag} was not in the index once");
    std::fs::write(&path, serde_json::to_vec(&index).unwrap()).unwrap();
}

/// Replace the inscription every manifest of the layout at `layout` carries
/// with `rewrite`'s bytes, and the manifests and tags that name it, as a
/// writer of other documents would leave them.
fn rewrite_config(layout: &Path, rewrite: impl FnOnce(&[u8]) -> Vec<u8>) {
    use serde_json::{json, Value};

    let blob = |digest: &str| {
        let hex = digest.trim_start_matches("sha256:");
        layout.join("blobs").join("sha256").join(hex)
    };
    let put = |bytes: &[u8]| {
        let digest = stelae::Digest::compute(bytes);
        std::fs::write(blob(&digest.to_string()), bytes).unwrap();
        (digest.to_string(), bytes.len())
    };

    let index_path = layout.join("index.json");
    let mut index: Value = serde_json::from_slice(&std::fs::read(&index_path).unwrap()).unwrap();
    let mut rewrite = Some(rewrite);
    let mut config = None;
    for entry in index["manifests"].as_array_mut().unwrap() {
        let path = blob(entry["digest"].as_str().unwrap());
        let mut manifest: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let (digest, size) = config.get_or_insert_with(|| {
            let held = std::fs::read(blob(manifest["config"]["digest"].as_str().unwrap())).unwrap();
            put(&rewrite.take().unwrap()(&held))
        });
        manifest["config"]["digest"] = json!(digest);
        manifest["config"]["size"] = json!(size);
        let (digest, size) = put(&serde_json::to_vec(&manifest).unwrap());
        entry["digest"] = json!(digest);
        entry["size"] = json!(size);
    }
    std::fs::write(&index_path, serde_json::to_vec(&index).unwrap()).unwrap();
}

fn code(output: &Output) -> i32 {
    output.status.code().unwrap()
}

fn json(output: &Output) -> serde_json::Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "{error}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Stderr's words, rejoined across miette's wrapping.
fn stderr_words(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr)
        .split_whitespace()
        .filter(|word| *word != "│")
        .collect::<Vec<_>>()
        .join(" ")
}

fn flip_a_byte(blob: &Path) {
    let mut bytes = std::fs::read(blob).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(blob, bytes).unwrap();
}

#[test]
fn help_lists_the_three_commands() {
    let output = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--help")
        .output()
        .unwrap();
    assert_eq!(code(&output), 0);
    let help = String::from_utf8(output.stdout).unwrap();
    for command in ["digest", "verify", "inspect"] {
        assert!(
            help.lines()
                .any(|line| line.trim_start().starts_with(command)),
            "{command}: {help}"
        );
    }
}

#[test]
fn verify_exits_zero_on_the_published_directory_and_three_on_an_altered_layer() {
    let fixture = Fixture::published();
    let repo = fixture.repo();

    let text = fixture.run(&["verify", "--repo", &repo]);
    assert_eq!(code(&text), 0, "{}", String::from_utf8_lossy(&text.stderr));
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(stdout.contains("sequence: 1"), "{stdout}");
    assert!(
        stdout.contains("previous: none; this snapshot starts a lineage"),
        "{stdout}"
    );

    let report = json(&fixture.run(&["verify", "--repo", &repo, "--format", "json"]));
    assert_eq!(report["sequence"], 1);
    assert_eq!(report["previous"], serde_json::Value::Null);
    assert_eq!(report["reproduced"], serde_json::Value::Null);

    let reproduced = fixture.run(&["verify", "--repo", &repo, "--reproduce", "--format", "json"]);
    assert_eq!(
        code(&reproduced),
        0,
        "{}",
        String::from_utf8_lossy(&reproduced.stderr)
    );
    let report = json(&reproduced);
    assert_eq!(report["reproduced"]["layers"], report["layers"]);

    flip_a_byte(&fixture.layer_blob());

    let altered = fixture.run(&["verify", "--repo", &repo, "--format", "json"]);
    assert_eq!(
        code(&altered),
        3,
        "{}",
        String::from_utf8_lossy(&altered.stderr)
    );
    assert!(altered.stdout.is_empty());
}

/// A reproduction held to a link the published snapshot doesn't carry.
#[test]
fn a_reproduction_held_to_another_previous_exits_three() {
    let fixture = Fixture::published();
    let other = stelae::Digest::compute(b"another snapshot").to_string();

    let output = fixture.run(&[
        "verify",
        "--repo",
        &fixture.repo(),
        "--reproduce",
        "--previous",
        &other,
    ]);
    assert_eq!(code(&output), 3, "{}", stderr_words(&output));
    assert!(
        stderr_words(&output).contains("--previous"),
        "{}",
        stderr_words(&output)
    );
}

#[test]
fn inspect_and_digest_print_the_published_inscription() {
    let fixture = Fixture::published();
    let repo = fixture.repo();

    let text = fixture.run(&["inspect", "--repo", &repo]);
    assert_eq!(code(&text), 0, "{}", String::from_utf8_lossy(&text.stderr));
    let stdout = String::from_utf8(text.stdout).unwrap();
    assert!(stdout.contains("sequence: 1"), "{stdout}");
    assert!(stdout.contains("diff and"), "{stdout}");

    let inspected = fixture.run(&["inspect", "--repo", &repo, "--format", "json"]);
    assert_eq!(code(&inspected), 0);
    assert_eq!(json(&inspected)["sequence"], 1);
    assert_eq!(inspected.stdout, fixture.inscription());

    let digested = fixture.run(&["digest", "--repo", &repo, "--format", "json"]);
    assert_eq!(
        code(&digested),
        0,
        "{}",
        String::from_utf8_lossy(&digested.stderr)
    );
    json(&digested);
    assert_eq!(digested.stdout, fixture.inscription());
}

/// A digest is chained and named by what the root holds, or by the flags in
/// their place, and says which.
#[test]
fn a_digest_takes_its_link_and_blocks_from_the_root_or_the_flags() {
    let fixture = Fixture::published();
    let published = fixture.inscription();
    let position = Inscription::parse(&published).unwrap().position;
    let blocks = read_position(&position)
        .unwrap()
        .blocks
        .unwrap()
        .to_string();

    // What the root holds: a lineage's first snapshot, naming its blocks.
    let from_root = fixture.run(&["digest", "--repo", &fixture.repo()]);
    assert_eq!(code(&from_root), 0, "{}", stderr_words(&from_root));
    assert_eq!(from_root.stdout, published);
    let words = stderr_words(&from_root);
    assert!(words.contains("previous: none"), "{words}");
    assert!(words.contains(&format!("blocks: {blocks}")), "{words}");

    // The same inputs given as flags.
    let given = fixture.run(&["digest", "--blocks", &blocks]);
    assert_eq!(code(&given), 0, "{}", stderr_words(&given));
    assert_eq!(given.stdout, published);

    // Neither: a Dolos snapshot naming no blocks snapshot, which is another
    // document.
    let neither = fixture.run(&["digest"]);
    assert_eq!(code(&neither), 0, "{}", stderr_words(&neither));
    assert_ne!(neither.stdout, published);
    assert!(
        stderr_words(&neither).contains("blocks: none named"),
        "{}",
        stderr_words(&neither)
    );

    // A link given in place of the root's.
    let other = stelae::Digest::compute(b"another snapshot").to_string();
    let linked = fixture.run(&["digest", "--repo", &fixture.repo(), "--previous", &other]);
    assert_eq!(code(&linked), 0, "{}", stderr_words(&linked));
    assert_ne!(linked.stdout, published);
    let reproduced = Inscription::parse(&linked.stdout).unwrap();
    let link = reproduced.previous.unwrap();
    assert_eq!(
        (link.sequence, link.inscription_digest.to_string()),
        (0, other.clone())
    );
    assert!(
        stderr_words(&linked).contains(&format!("previous: sequence 0 ({other})")),
        "{}",
        stderr_words(&linked)
    );

    // A blocks snapshot given in place of the root's.
    let named = fixture.run(&["digest", "--repo", &fixture.repo(), "--blocks", &other]);
    assert_eq!(code(&named), 0, "{}", stderr_words(&named));
    let position = Inscription::parse(&named.stdout).unwrap().position;
    let named = read_position(&position)
        .unwrap()
        .blocks
        .unwrap()
        .to_string();
    assert_eq!(named, other);

    // The flag leaves the root's blocks repository unread, so a root whose
    // blocks layout does not open still digests with it, and only with it.
    std::fs::remove_file(fixture.root.join("blocks").join("oci-layout")).unwrap();
    let unread = fixture.run(&["digest", "--repo", &fixture.repo(), "--blocks", &blocks]);
    assert_eq!(code(&unread), 0, "{}", stderr_words(&unread));
    assert_eq!(unread.stdout, published);
    let refused = fixture.run(&["digest", "--repo", &fixture.repo()]);
    assert_eq!(code(&refused), 1, "{}", stderr_words(&refused));
}

/// Past a lineage's first snapshot, a digest follows the one before it as the
/// root holds it, whether or not the root still keeps that snapshot's tip, and
/// `--previous` stands in for it.
#[test]
fn a_digest_follows_the_snapshot_before_with_or_without_its_tip() {
    let fixture = Fixture::published_twice();
    let repo = fixture.repo();
    let first = Inscription::parse(&fixture.inscription_at(Point::Epoch(1)))
        .unwrap()
        .digest()
        .unwrap();
    let published = fixture.inscription_at(Point::Epoch(2));

    let follows = |what: &str| {
        let digested = fixture.run(&["digest", "--repo", &repo]);
        assert_eq!(code(&digested), 0, "{what}: {}", stderr_words(&digested));
        assert_eq!(digested.stdout, published, "{what}");
        let words = stderr_words(&digested);
        assert!(
            words.contains(&format!("previous: sequence 1 ({first})")),
            "{what}: {words}"
        );
    };
    follows("with its tip");
    drop_tag(&fixture.dolos(), "epoch-1.tip");
    follows("without its tip");

    let other = stelae::Digest::compute(b"another snapshot").to_string();
    let linked = fixture.run(&["digest", "--repo", &repo, "--previous", &other]);
    assert_eq!(code(&linked), 0, "{}", stderr_words(&linked));
    let link = Inscription::parse(&linked.stdout)
        .unwrap()
        .previous
        .unwrap();
    assert_eq!(
        (link.sequence, link.inscription_digest.to_string()),
        (1, other)
    );
}

/// `--previous` names the snapshot before the published one, so stores at
/// another sequence are refused as themselves, not blamed on the flag.
#[test]
fn a_reproduction_from_stores_at_another_sequence_says_where_they_stand() {
    let fixture = Fixture::published_twice();
    let first = Inscription::parse(&fixture.inscription_at(Point::Epoch(1)))
        .unwrap()
        .digest()
        .unwrap()
        .to_string();
    let behind = Fixture {
        node: Node::new(),
        root: fixture.root.clone(),
    };
    behind.node.replay_to_the_first_boundary();

    let output = behind.run(&[
        "verify",
        "--repo",
        &behind.repo(),
        "--point",
        "epoch-2",
        "--reproduce",
        "--previous",
        &first,
    ]);
    assert_eq!(code(&output), 3, "{}", stderr_words(&output));
    let words = stderr_words(&output);
    assert!(words.contains("stores stand at sequence 1"), "{words}");
    assert!(!words.contains("--previous"), "{words}");
}

/// A root without a blocks snapshot at the stores' sequence gives no digest:
/// a publish there would refuse, so the document is none it could publish.
#[test]
fn a_digest_refuses_a_root_without_its_blocks_snapshot() {
    let fixture = Fixture::published();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();

    let output = fixture.run(&[
        "digest",
        "--repo",
        &loopback.repository("cardano/empty"),
        "--insecure",
    ]);
    assert_eq!(code(&output), 1, "{}", stderr_words(&output));
    let words = stderr_words(&output);
    assert!(
        words.contains("holds no blocks snapshot at epoch-1"),
        "{words}"
    );
    assert!(words.contains("cardano/empty/blocks"), "{words}");
}

#[test]
fn an_unreadable_snapshot_exits_one_and_a_bad_invocation_two() {
    let fixture = Fixture::published();
    let missing = format!("file://{}", fixture.node.path().join("missing").display());
    assert_eq!(code(&fixture.run(&["verify", "--repo", &missing])), 1);
    assert_eq!(code(&fixture.run(&["inspect", "--repo", &missing])), 1);
    assert_eq!(code(&fixture.run(&["digest", "--repo", &missing])), 1);

    let repo = fixture.repo();
    let other = stelae::Digest::compute(b"another snapshot").to_string();
    assert_eq!(
        code(&fixture.run(&["verify", "--repo", &repo, "--epochs", "1"])),
        2
    );
    assert_eq!(
        code(&fixture.run(&["verify", "--repo", &repo, "--previous", &other])),
        2
    );
    assert_eq!(code(&fixture.run(&["digest", "--insecure"])), 2);
    assert_eq!(
        code(&fixture.run(&["digest", "--previous", "sha256:no"])),
        2
    );
}

#[test]
fn a_blob_whose_bytes_differ_from_its_name_exits_three() {
    let fixture = Fixture::published();
    // A skippable zstd frame decompresses to nothing, so the layer still reads
    // as its descriptor says and only the blob's name disagrees with it.
    let blob = fixture.layer_blob();
    let mut bytes = std::fs::read(&blob).unwrap();
    bytes.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 0]);
    std::fs::write(&blob, bytes).unwrap();

    let output = fixture.run(&["verify", "--repo", &fixture.repo()]);
    assert_eq!(code(&output), 3, "{}", stderr_words(&output));
}

#[test]
fn a_non_canonical_inscription_exits_three() {
    let fixture = Fixture::published();
    rewrite_config(&fixture.dolos(), |bytes| {
        let document: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        serde_json::to_vec_pretty(&document).unwrap()
    });

    let output = fixture.run(&["verify", "--repo", &fixture.repo()]);
    assert_eq!(code(&output), 3, "{}", stderr_words(&output));
}

#[test]
fn a_directory_inscription_of_another_profile_is_refused() {
    let edits: [fn(&mut Inscription); 2] = [
        |inscription| inscription.profile.version += 1,
        |inscription| inscription.profile.name = "io.example.other".to_owned(),
    ];
    for edit in edits {
        let fixture = Fixture::published();
        fixture.rewrite_inscription(edit);
        let repo = fixture.repo();

        let verified = fixture.run(&["verify", "--repo", &repo]);
        assert_eq!(code(&verified), 3, "{}", stderr_words(&verified));
        let inspected = fixture.run(&["inspect", "--repo", &repo]);
        assert_eq!(code(&inspected), 1, "{}", stderr_words(&inspected));
    }
}

#[test]
fn a_point_the_directory_does_not_hold_is_refused_before_a_layer_is_read() {
    let fixture = Fixture::published();
    flip_a_byte(&fixture.layer_blob());

    let output = fixture.run(&["verify", "--repo", &fixture.repo(), "--point", "epoch-99"]);
    assert_eq!(code(&output), 1, "{}", stderr_words(&output));
    assert!(
        stderr_words(&output).contains("epoch-99"),
        "{}",
        stderr_words(&output)
    );
}

#[test]
fn a_blob_that_cannot_be_read_exits_one() {
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = Fixture::published();
    let blob = fixture.layer_blob();
    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&blob).is_ok() {
        // Privileged: permissions do not stop this process.
        return;
    }

    let output = fixture.run(&["verify", "--repo", &fixture.repo()]);
    assert_eq!(code(&output), 1, "{}", stderr_words(&output));
}

#[test]
fn a_command_off_the_registry_ignores_its_credentials() {
    let fixture = Fixture::published();
    let repo = fixture.repo();

    let commands: [&[&str]; 4] = [
        &["verify", "--repo", &repo],
        &["inspect", "--repo", &repo],
        &["digest", "--repo", &repo],
        &["digest"],
    ];
    for args in commands {
        let output = fixture
            .command(args)
            .env("DOLOS_STELAE_PASSWORD", "secret")
            .output()
            .unwrap();
        assert_eq!(code(&output), 0, "{}: {}", args[0], stderr_words(&output));
    }
}

/// Bytes the directory holds under a blob's name that do not decompress are
/// the snapshot's, however the decoder gives up on them.
#[test]
fn a_blob_that_does_not_decompress_exits_three() {
    type Alter = fn(&mut Vec<u8>);
    let alterations: [(&str, Alter); 4] = [
        ("truncated", |bytes| bytes.truncate(bytes.len() / 2)),
        ("emptied", Vec::clear),
        ("first byte flipped", |bytes| bytes[0] ^= 0xff),
        ("replaced", |bytes| *bytes = b"not a zstd frame".to_vec()),
    ];
    for (alteration, alter) in alterations {
        let fixture = Fixture::published();
        let blob = fixture.layer_blob();
        let mut bytes = std::fs::read(&blob).unwrap();
        alter(&mut bytes);
        std::fs::write(&blob, bytes).unwrap();

        let output = fixture.run(&["verify", "--repo", &fixture.repo()]);
        assert_eq!(code(&output), 3, "{alteration}: {}", stderr_words(&output));
    }
}

/// Plain verify never reads the position; a reproduction does, and refuses
/// one that names its network wrongly before walking the stores.
#[test]
fn a_malformed_position_is_refused_by_a_reproduction() {
    let fixture = Fixture::published();
    fixture.rewrite_inscription(|inscription| {
        inscription.position["network"]["name"] = "not-this-network".into();
    });
    let repo = fixture.repo();

    let plain = fixture.run(&["verify", "--repo", &repo]);
    assert_eq!(code(&plain), 0, "{}", stderr_words(&plain));

    let reproduced = fixture.run(&["verify", "--repo", &repo, "--reproduce"]);
    assert_eq!(code(&reproduced), 3, "{}", stderr_words(&reproduced));
    assert!(
        stderr_words(&reproduced).contains("position"),
        "{}",
        stderr_words(&reproduced)
    );
}

#[test]
fn a_json_report_stdout_will_not_take_exits_one() {
    let fixture = Fixture::published();
    let mut child = fixture
        .command(&["verify", "--repo", &fixture.repo(), "--format", "json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Closed before the stores open, so the report's write meets a broken pipe.
    drop(child.stdout.take());
    let output = child.wait_with_output().unwrap();
    assert_eq!(code(&output), 1, "{}", stderr_words(&output));
    assert!(
        stderr_words(&output).contains("writing to stdout"),
        "{}",
        stderr_words(&output)
    );
}

#[test]
fn a_directory_publish_spools_under_the_scratch_directory_it_is_given() {
    let fixture = Fixture::published();
    let spool = fixture.node.path().join("named-spool");
    let output = fixture.node.path().join("again");
    assert!(!spool.exists());

    let run = fixture.run(&[
        "publish",
        "--output-dir",
        output.to_str().unwrap(),
        "--scratch-dir",
        spool.to_str().unwrap(),
    ]);
    assert_eq!(code(&run), 0, "{}", stderr_words(&run));
    assert!(spool.is_dir());
    for layout in ["dolos", "blocks"] {
        assert!(output.join(layout).join("oci-layout").is_file(), "{layout}");
    }
}

/// Naming a spool keeps the publish away from the default under the stores.
#[test]
fn a_directory_publish_needs_no_room_on_the_store_volume_once_it_names_a_spool() {
    let fixture = Fixture::published();
    let scratch = fixture.node.config.storage.path.join("scratch");
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::write(&scratch, b"not a directory").unwrap();
    let spool = fixture.node.path().join("named-spool");
    let output = fixture.node.path().join("again");

    let run = fixture.run(&[
        "publish",
        "--output-dir",
        output.to_str().unwrap(),
        "--scratch-dir",
        spool.to_str().unwrap(),
    ]);
    assert_eq!(code(&run), 0, "{}", stderr_words(&run));
}

#[test]
fn a_digest_spools_under_the_scratch_dir_it_is_given() {
    let fixture = Fixture::published();
    let spool = fixture.node.path().join("named-spool");
    assert!(!spool.exists());

    let output = fixture.run(&[
        "digest",
        "--format",
        "json",
        "--scratch-dir",
        spool.to_str().unwrap(),
    ]);
    assert_eq!(
        code(&output),
        0,
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(spool.is_dir());
}

#[test]
fn a_reproduction_spools_under_the_scratch_dir_it_is_given() {
    let fixture = Fixture::published();
    let spool = fixture.node.path().join("named-spool");
    assert!(!spool.exists());

    let output = fixture.run(&[
        "verify",
        "--repo",
        &fixture.repo(),
        "--reproduce",
        "--scratch-dir",
        spool.to_str().unwrap(),
    ]);
    assert_eq!(
        code(&output),
        0,
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(spool.is_dir());
}

/// The flag reaches both a repository publish's spool and its staging: nothing
/// lands on the store volume.
#[test]
fn a_repository_publish_spools_under_the_scratch_directory_it_is_given() {
    let fixture = Fixture::published();
    let default = fixture.node.config.storage.path.join("scratch");
    std::fs::remove_dir_all(&default).unwrap();
    let spool = fixture.node.path().join("named-spool");
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    seed_first_blocks(&fixture, &loopback, "cardano/test");

    let run = fixture.run(&[
        "publish",
        "--repo",
        &loopback.repository("cardano/test"),
        "--insecure",
        "--scratch-dir",
        spool.to_str().unwrap(),
    ]);

    assert_eq!(code(&run), 0, "{}", stderr_words(&run));
    assert!(spool.is_dir(), "{}", stderr_words(&run));
    assert!(!default.exists(), "{}", stderr_words(&run));
    assert!(loopback.manifest("cardano/test/dolos", "epoch-1").is_some());
}

/// A repository publish names the blocks snapshot under the same network root,
/// and refuses without one, writing nothing.
#[test]
fn a_repository_publish_refuses_without_its_blocks_snapshot() {
    let fixture = Fixture::published();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let repo = loopback.repository("cardano/test");

    let refused = fixture.run(&["publish", "--repo", &repo, "--insecure"]);
    assert_eq!(code(&refused), 1, "{}", stderr_words(&refused));
    let words = stderr_words(&refused);
    assert!(
        words.contains("holds no blocks snapshot at epoch-1"),
        "{words}"
    );
    assert!(words.contains("cardano/test/blocks"), "{words}");
    assert!(loopback.manifests("cardano/test/dolos").is_empty());

    let blocks = seed_first_blocks(&fixture, &loopback, "cardano/test");
    let published = fixture.run(&["publish", "--repo", &repo, "--insecure"]);
    assert_eq!(code(&published), 0, "{}", stderr_words(&published));
    let inspected = fixture.run(&["inspect", "--repo", &repo, "--insecure", "--format", "json"]);
    let position = Inscription::parse(&inspected.stdout).unwrap().position;
    let named = read_position(&position).unwrap().blocks;
    assert_eq!(named, Some(blocks));
}

/// Neither a publish nor a digest names a blocks snapshot of another sequence
/// or network than the stores', whatever tag the root holds it under; the
/// publish writes nothing.
#[test]
fn a_blocks_snapshot_of_another_sequence_or_network_is_refused() {
    let fixture = Fixture::published();
    let magic = Seed::of(&fixture).magic;

    let refused = |what: &str, named: &str, seed: &dyn Fn(&Loopback, &Path)| {
        let registry = tempfile::tempdir().unwrap();
        let loopback = Loopback::serve(registry.path()).unwrap();
        seed(&loopback, registry.path());
        let repo = loopback.repository("cardano/test");
        for command in ["publish", "digest"] {
            let output = fixture.run(&[command, "--repo", &repo, "--insecure"]);
            let words = stderr_words(&output);
            assert_eq!(code(&output), 1, "{what}, {command}: {words}");
            assert!(words.contains(named), "{what}, {command}: {words}");
            assert!(
                words.contains("cardano/test/blocks"),
                "{what}, {command}: {words}"
            );
        }
        assert!(
            loopback.manifests("cardano/test/dolos").is_empty(),
            "{what}"
        );
    };

    refused(
        "another sequence",
        "the blocks snapshot of sequence 2 at epoch-1",
        &|loopback, registry| {
            // Sequence 2's snapshot, tagged as sequence 1's too.
            Seed::of(&fixture).at(2).seal_into(loopback, "cardano/test");
            let tags = registry.join("cardano/test/blocks/manifests/tags");
            std::fs::copy(tags.join("epoch-2"), tags.join("epoch-1")).unwrap();
        },
    );
    refused(
        "another network",
        &format!("network magic {}", magic + 1),
        &|loopback, _| {
            let mut seed = Seed::of(&fixture);
            seed.magic += 1;
            seed.seal_into(loopback, "cardano/test");
        },
    );
}

/// A blank blocks snapshot to seal, starting a lineage at `sequence`: by
/// default the fixture network's first.
struct Seed {
    magic: u64,
    sequence: u64,
    epoch_length: u64,
}

impl Seed {
    fn of(fixture: &Fixture) -> Self {
        let genesis = stelae_cardano::config::genesis(&fixture.node.config).unwrap();
        Self {
            magic: u64::from(genesis.network_magic()),
            sequence: 1,
            epoch_length: genesis.shelley.epoch_length.unwrap() as u64,
        }
    }

    fn at(self, sequence: u64) -> Self {
        Self { sequence, ..self }
    }

    /// Seal it under the network root `name`, and return its digest.
    fn seal_into(self, loopback: &Loopback, name: &str) -> stelae::Digest {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let scratch = tempfile::tempdir().unwrap();
        let blocks = open_repository(
            &loopback.repository(&format!("{name}/blocks")),
            scratch.path(),
        );
        seal_blank_blocks(
            &blocks,
            self.magic,
            self.sequence,
            (0, 0, self.epoch_length - 1),
        )
    }
}

/// A blank blocks snapshot at sequence 1 under the network root `name`.
fn seed_first_blocks(fixture: &Fixture, loopback: &Loopback, name: &str) -> stelae::Digest {
    Seed::of(fixture).seal_into(loopback, name)
}

/// A deadline under which the newest sequence due on preview is `sequence`,
/// for an hour or more after the call.
fn deadline_expecting(sequence: u64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let preview = stelae_cardano::freshness::Epochs::of_magic(2).unwrap();
    ((now - preview.start(sequence)) / 3600).to_string()
}

#[test]
fn freshness_exits_zero_at_the_expected_sequence_and_four_behind_it() {
    let fixture = Fixture::published();
    let repo = fixture.repo();

    let fresh = fixture.run(&[
        "freshness",
        "--repo",
        &repo,
        "--deadline-hours",
        &deadline_expecting(1),
    ]);
    assert_eq!(code(&fresh), 0, "{}", stderr_words(&fresh));
    let line = String::from_utf8(fresh.stdout).unwrap();
    assert!(
        line.starts_with("preview: latest 1, expected 1, epoch 1 started 2022-10-26T00:00:00Z"),
        "{line}"
    );

    let ahead = fixture.run(&[
        "freshness",
        "--repo",
        &repo,
        "--deadline-hours",
        &deadline_expecting(0),
    ]);
    assert_eq!(code(&ahead), 0, "{}", stderr_words(&ahead));
    let line = String::from_utf8(ahead.stdout).unwrap();
    assert!(line.starts_with("preview: latest 1, expected 0,"), "{line}");

    let stale = fixture.run(&[
        "freshness",
        "--repo",
        &repo,
        "--deadline-hours",
        &deadline_expecting(3),
    ]);
    assert_eq!(code(&stale), 4, "{}", stderr_words(&stale));
    assert!(String::from_utf8_lossy(&stale.stdout).starts_with("preview: latest 1, expected 3,"),);
    assert!(
        stderr_words(&stale).contains("is 2 sequences behind"),
        "{}",
        stderr_words(&stale)
    );
}

#[test]
fn freshness_exits_four_on_a_root_with_no_latest() {
    let fixture = Fixture::published();
    let empty = fixture.node.path().join("empty");
    stelae::dir::SnapshotDir::create(empty.join("dolos")).unwrap();

    let output = fixture.run(&[
        "freshness",
        "--repo",
        &format!("file://{}", empty.display()),
        "--deadline-hours",
        &deadline_expecting(1),
    ]);
    assert_eq!(code(&output), 4, "{}", stderr_words(&output));
    assert!(
        String::from_utf8_lossy(&output.stdout).starts_with("preview: latest none, expected 1,")
    );
    assert!(
        stderr_words(&output).contains("holds no latest snapshot"),
        "{}",
        stderr_words(&output)
    );
}

#[test]
fn freshness_that_cannot_read_the_root_exits_one_and_opens_no_store() {
    let fixture = Fixture::published();
    let dir = tempfile::tempdir().unwrap();
    let storage = dir.path().join("never");
    let config = freshness_config(dir.path(), "preview");
    let run = |repo: &str| freshness(&config, &["--repo", repo, "--deadline-hours", "30"]);

    let missing = format!("file://{}", dir.path().join("missing").display());
    assert_eq!(code(&run(&missing)), 1);
    assert_eq!(code(&run(&fixture.repo())), 4);
    assert!(!storage.exists(), "freshness created the storage path");

    let without = fixture.run(&["freshness", "--repo", &fixture.repo()]);
    assert_eq!(code(&without), 2);
}

/// A configuration for `network`, with a storage path that should never be
/// created, written under `dir`.
fn freshness_config(dir: &Path, network: &str) -> PathBuf {
    let config = dir.join(format!("{network}.toml"));
    std::fs::write(
        &config,
        format!(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"{network}\"\n[storage]\npath = {:?}\n",
            dir.join("never").display().to_string(),
        ),
    )
    .unwrap();
    config
}

fn freshness(config: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(config)
        .arg("freshness")
        .args(args)
        .env_remove("DOLOS_STELAE_USER")
        .env_remove("DOLOS_STELAE_PASSWORD")
        .env_remove("DOLOS_STELAE_TOKEN")
        .output()
        .unwrap()
}

/// A `latest` of another network is no evidence of this one's: refused as a
/// failure, not passed or reported stale.
#[test]
fn freshness_refuses_a_latest_of_another_network() {
    let fixture = Fixture::published();
    let dir = tempfile::tempdir().unwrap();
    let preprod = freshness_config(dir.path(), "preprod");

    let output = freshness(
        &preprod,
        &["--repo", &fixture.repo(), "--deadline-hours", "1"],
    );
    assert_eq!(code(&output), 1, "{}", stderr_words(&output));
    let words = stderr_words(&output);
    assert!(words.contains("network magic 2"), "{words}");
    assert!(words.contains("preprod has magic 1"), "{words}");
    assert!(output.stdout.is_empty());
}

/// A deadline reaching back before the first epoch can never fall due, so it
/// is refused rather than passing forever, even against an empty root.
#[test]
fn freshness_refuses_a_deadline_before_the_first_epoch() {
    let fixture = Fixture::published();
    let empty = fixture.node.path().join("empty");
    stelae::dir::SnapshotDir::create(empty.join("dolos")).unwrap();

    for hours in ["1000000", &u64::MAX.to_string()] {
        let output = fixture.run(&[
            "freshness",
            "--repo",
            &format!("file://{}", empty.display()),
            "--deadline-hours",
            hours,
        ]);
        assert_eq!(code(&output), 1, "{}", stderr_words(&output));
        let words = stderr_words(&output);
        assert!(
            words.contains(&format!("a deadline of {hours} hours reaches back")),
            "{words}"
        );
    }
}

/// Over a registry: an empty repository is stale, a published one fresh, and
/// one that cannot be reached a failure, not a missing `latest`.
#[test]
fn freshness_reads_a_registry() {
    let fixture = Fixture::published();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let repo = loopback.repository("cardano/test");
    seed_first_blocks(&fixture, &loopback, "cardano/test");
    let published = fixture.run(&["publish", "--repo", &repo, "--insecure"]);
    assert_eq!(code(&published), 0, "{}", stderr_words(&published));
    let deadline = deadline_expecting(1);

    let fresh = fixture.run(&[
        "freshness",
        "--repo",
        &repo,
        "--insecure",
        "--deadline-hours",
        &deadline,
    ]);
    assert_eq!(code(&fresh), 0, "{}", stderr_words(&fresh));
    assert!(String::from_utf8_lossy(&fresh.stdout).starts_with("preview: latest 1, expected 1,"));

    let empty = fixture.run(&[
        "freshness",
        "--repo",
        &loopback.repository("cardano/empty"),
        "--insecure",
        "--deadline-hours",
        &deadline,
    ]);
    assert_eq!(code(&empty), 4, "{}", stderr_words(&empty));
    assert!(
        stderr_words(&empty).contains("holds no latest snapshot"),
        "{}",
        stderr_words(&empty)
    );

    // TLS to a plain-HTTP registry: it cannot be read at all.
    let unreachable = fixture.run(&["freshness", "--repo", &repo, "--deadline-hours", &deadline]);
    assert_eq!(code(&unreachable), 1, "{}", stderr_words(&unreachable));
}

/// Refused before the genesis files, which this configuration names and does
/// not have, are read.
#[test]
fn freshness_refuses_a_network_without_well_known_values() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("dolos.toml");
    std::fs::write(
        &config,
        "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"custom\"\n[chain.cardano]\nmagic = 42\nis_testnet = true\n[chain.cardano.genesis]\nbyron_path = \"byron.json\"\nshelley_path = \"shelley.json\"\nalonzo_path = \"alonzo.json\"\nconway_path = \"conway.json\"\n[upstream]\npeer_address = \"relay.invalid:3001\"\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args([
            "freshness",
            "--repo",
            &format!("file://{}", dir.path().display()),
            "--deadline-hours",
            "30",
        ])
        .output()
        .unwrap();
    assert_eq!(code(&output), 1);
    assert!(
        stderr_words(&output).contains("network `custom` has no well-known genesis values"),
        "{}",
        stderr_words(&output)
    );
}

#[test]
fn freshness_help_names_its_deadline_and_exit_codes() {
    let output = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .args(["freshness", "--help"])
        .output()
        .unwrap();
    assert_eq!(code(&output), 0);
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--deadline-hours"), "{help}");
    for status in ["0  latest", "1  the check", "4  latest"] {
        assert!(help.contains(status), "{status}: {help}");
    }
}

#[test]
fn publish_to_directory_writes_validating_anchors_when_enabled() {
    use stelae::{dir::SnapshotDir, SnapshotReader as _};
    use stelae_anchors::{validate, AnchorsProfile, Expected};

    let mut node = Node::new();
    let (genesis, first) = node.replay_to_the_first_boundary();
    let root = node.path().join("root");

    // Disabled by default: `publish --output-dir` creates no `anchors` layout.
    let disabled_root = node.path().join("disabled");
    let out = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(node.write_config())
        .args(["publish", "--output-dir"])
        .arg(&disabled_root)
        .output()
        .unwrap();
    assert_eq!(code(&out), 0, "{}", stderr_words(&out));
    assert!(!disabled_root.join("anchors").exists());
    assert!(!String::from_utf8_lossy(&out.stdout).contains("anchors:"));

    // Enabled in config: two consecutive preview boundaries produce validating
    // epoch-1 and epoch-2 snapshots in `<root>/anchors`.
    node.anchors.enabled = true;
    node.anchors.backfill_required = false;
    let config = node.write_config();

    let out_1 = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args(["publish", "--output-dir"])
        .arg(&root)
        .output()
        .unwrap();
    assert_eq!(code(&out_1), 0, "{}", stderr_words(&out_1));
    let stdout_1 = String::from_utf8_lossy(&out_1.stdout);
    assert!(
        stdout_1.contains("anchors: 1 sequence published (epoch-1:")
            && stdout_1.contains("0 failures"),
        "{stdout_1}"
    );

    node.replay_to_the_second_boundary(&genesis, &first);
    let out_2 = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args(["publish", "--output-dir"])
        .arg(&root)
        .output()
        .unwrap();
    assert_eq!(code(&out_2), 0, "{}", stderr_words(&out_2));
    let stdout_2 = String::from_utf8_lossy(&out_2.stdout);
    assert!(
        stdout_2.contains("anchors: 1 sequence published (epoch-2:")
            && stdout_2.contains("0 failures"),
        "{stdout_2}"
    );

    let dir = SnapshotDir::open(root.join("anchors")).unwrap();
    let snap_1 = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    assert!(validate(&snap_1, &Expected::default()).unwrap().is_valid());
    assert!(validate(&snap_2, &Expected::default()).unwrap().is_valid());
    let ins_1 = snap_1.read_inscription().unwrap();
    let ins_2 = snap_2.read_inscription().unwrap();
    assert_eq!(
        ins_2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: ins_1.digest().unwrap(),
        })
    );
    assert_eq!(
        dir.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        2
    );
}

#[test]
fn publish_backfill_and_run_print_anchors_failure_summary_and_exit_zero() {
    use stelae_cardano::testing::loopback::Verdict;

    let mut fixture = Fixture::published();
    fixture.node.anchors.enabled = true;
    fixture.node.anchors.backfill_required = false;
    let config = fixture.node.write_config();

    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let repo = loopback.repository("cardano/test");
    seed_first_blocks(&fixture, &loopback, "cardano/test");
    loopback.rule(|seen| {
        if seen.path.contains("/anchors/") {
            Verdict::Refuse(403)
        } else {
            Verdict::Proceed
        }
    });

    // `publish --repo` exits 0 and prints the anchors failure summary on stdout.
    let published = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args(["publish", "--repo", &repo, "--insecure"])
        .env_remove("DOLOS_STELAE_USER")
        .env_remove("DOLOS_STELAE_PASSWORD")
        .env_remove("DOLOS_STELAE_TOKEN")
        .output()
        .unwrap();
    assert_eq!(code(&published), 0, "{}", stderr_words(&published));
    let pub_stdout = String::from_utf8_lossy(&published.stdout);
    assert!(pub_stdout.contains("wrote sequence 1:"), "{pub_stdout}");
    assert!(
        pub_stdout.contains("anchors: 0 sequences published, 1 failure (last:"),
        "{pub_stdout}"
    );

    // `backfill` on the same cut (Dolos already held, anchors still failing)
    // exits 0 and prints the anchors failure summary on stdout.
    let backfilled = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args([
            "backfill",
            "--repo",
            &repo,
            "--insecure",
            "--until-epoch",
            "1",
            "--skip-validation",
        ])
        .env_remove("DOLOS_STELAE_USER")
        .env_remove("DOLOS_STELAE_PASSWORD")
        .env_remove("DOLOS_STELAE_TOKEN")
        .output()
        .unwrap();
    assert_eq!(code(&backfilled), 0, "{}", stderr_words(&backfilled));
    let bf_stdout = String::from_utf8_lossy(&backfilled.stdout);
    assert!(bf_stdout.contains("sequence 1 published"), "{bf_stdout}");
    assert!(
        bf_stdout.contains("anchors: 0 sequences published, 1 failure (last:"),
        "{bf_stdout}"
    );

    // `run` prints the same anchors failure summary on stdout and exits 0.
    let ran = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&config)
        .args([
            "run",
            "--repo",
            &repo,
            "--insecure",
            "--until-epoch",
            "1",
            "--skip-validation",
        ])
        .env_remove("DOLOS_STELAE_USER")
        .env_remove("DOLOS_STELAE_PASSWORD")
        .env_remove("DOLOS_STELAE_TOKEN")
        .output()
        .unwrap();
    assert_eq!(code(&ran), 0, "{}", stderr_words(&ran));
    let run_stdout = String::from_utf8_lossy(&ran.stdout);
    assert!(run_stdout.contains("sequence 1 published"), "{run_stdout}");
    assert!(
        run_stdout.contains("anchors: 0 sequences published, 1 failure (last:"),
        "{run_stdout}"
    );
}

#[test]
fn anchors_backfill_cli_opens_no_dolos_store_and_live_publish_follows_it() {
    use std::collections::{BTreeMap, BTreeSet};

    use stelae::{dir::SnapshotDir, SnapshotReader as _};
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Expected, Kind};
    use stelae_cardano::anchors::{
        captured_path, directory_work_dir, read_captured_set, write_captured_set, CapturedSet,
    };

    // Advance a preview node to boundary 2; enable anchors with default
    // `backfill_required = true` and publish to a directory root so it captures
    // epoch-2 without publishing anchors yet.
    let mut node = Node::new();
    let (genesis, first) = node.replay_to_the_first_boundary();
    let root = node.path().join("root");
    publish_into(&node, &genesis, &root);
    node.replay_to_the_second_boundary(&genesis, &first);

    node.anchors.enabled = true;
    assert!(node.anchors.backfill_required);
    let live_config = node.write_config();

    let guarded = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&live_config)
        .args(["publish", "--output-dir"])
        .arg(&root)
        .output()
        .unwrap();
    assert_eq!(code(&guarded), 0, "{}", stderr_words(&guarded));
    let guarded_stdout = String::from_utf8_lossy(&guarded.stdout);
    assert!(
        guarded_stdout.contains("anchors: 0 sequences published, 0 failures"),
        "{guarded_stdout}"
    );
    assert!(SnapshotDir::open(root.join("anchors"))
        .unwrap()
        .pull_latest(&AnchorsProfile)
        .is_err());

    // Copy ONLY the captured set into a separate storage path with NO Dolos store,
    // proving `stelae-publisher anchors backfill` opens no Dolos store.
    let live_work = directory_work_dir(&node.config.storage.path, &root);
    let captured_2 = read_captured_set(&captured_path(&live_work, 2)).unwrap();

    let storeless_dir = tempfile::tempdir().unwrap();
    let storeless_storage = storeless_dir.path().join("no-dolos-store");
    let storeless_config = storeless_dir.path().join("dolos.toml");
    std::fs::write(
        &storeless_config,
        format!(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n\
             [storage]\npath = {:?}\n",
            storeless_storage.display().to_string(),
        ),
    )
    .unwrap();
    let storeless_work = directory_work_dir(&storeless_storage, &root);
    write_captured_set(&captured_path(&storeless_work, 2), &captured_2).unwrap();

    let sets_dir = storeless_dir.path().join("sets");
    let rec_dir = storeless_dir.path().join("recovered");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&rec_dir).unwrap();

    let hex32 = |bytes: [u8; 32]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let rec_body = br#"{"name":"cli-recovered-pool"}"#.to_vec();
    let rec_hash = body_hash(&rec_body);
    let extra_hash = body_hash(b"cli-unexpected");
    let mismatch_hash = body_hash(b"cli-mismatch");
    std::fs::write(rec_dir.join(hex32(rec_hash)), &rec_body).unwrap();
    std::fs::write(rec_dir.join(hex32(extra_hash)), b"cli-unexpected").unwrap();
    std::fs::write(rec_dir.join(hex32(mismatch_hash)), b"wrong-bytes").unwrap();

    let set_1 = CapturedSet {
        network_magic: captured_2.network_magic,
        sequence: 1,
        pools: BTreeMap::from([(rec_hash, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&sets_dir.join("1.json"), &set_1).unwrap();
    write_captured_set(&sets_dir.join("2.json"), &captured_2).unwrap();

    let bf = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&storeless_config)
        .args(["anchors", "backfill", "--sets"])
        .arg(&sets_dir)
        .arg("--recovered")
        .arg(&rec_dir)
        .arg("--output-dir")
        .arg(&root)
        .output()
        .unwrap();
    assert_eq!(code(&bf), 0, "{}", stderr_words(&bf));
    let bf_stdout = String::from_utf8_lossy(&bf.stdout);
    assert!(
        bf_stdout.contains("anchors backfill: epoch-1 to epoch-1, 1 sequence written, 0 resumed"),
        "{bf_stdout}"
    );
    assert!(
        bf_stdout.contains("last sequence (epoch-1): pools 1/1, dreps 0/0, proposals 0/0"),
        "{bf_stdout}"
    );
    assert!(
        bf_stdout.contains("bodies: 1 from recovered, 0 from fetching"),
        "{bf_stdout}"
    );
    assert!(
        bf_stdout.contains("recovered files: 1 used, 1 hash mismatch, 1 unexpected"),
        "{bf_stdout}"
    );

    // Directory layout seeded with epoch-1 by `anchors backfill`; verify snapshot
    // 1.
    let dir = SnapshotDir::open(root.join("anchors")).unwrap();
    let snap_1 = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    assert!(validate(&snap_1, &set_1.expected()).unwrap().is_valid());
    assert_eq!(
        bodies_of(&snap_1).unwrap().get(Kind::Pool, &rec_hash),
        Some(rec_body.as_slice())
    );
    assert_eq!(snap_1.read_inscription().unwrap().previous, None);
    assert_eq!(
        dir.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        1
    );

    // Now exercise `run` -> `anchors backfill` -> `run` over a loopback registry:
    // 1. `run` with anchors disabled publishes Dolos 1.
    // 2. `run` with default `backfill_required = true` publishes Dolos 2, captures
    //    anchors 1.json and 2.json, and publishes 0 anchors.
    // 3. `anchors backfill --repo` (with NO Dolos store) seeds epoch-1.
    // 4. `run` drains captured 2.json onto epoch-1.
    let chain = stelae_cardano::testing::chain::Chain::delegating(4, &[]);
    let mut reg_node = chain.node();
    let download = chain.write_immutable(&reg_node);
    let registry_dir = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry_dir.path()).unwrap();
    let repo_url = loopback.repository("cardano/cli-bf");
    let blocks_scratch = tempfile::tempdir().unwrap();
    chain.seal_blocks(
        &open_repository(
            &loopback.repository("cardano/cli-bf/blocks"),
            blocks_scratch.path(),
        ),
        3,
    );
    let known = stelae_cardano::config::mithril_source(&Node::new().config, None, None).unwrap();

    let run_cli = |cfg: &Path, until: &str| {
        Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
            .arg("--config")
            .arg(cfg)
            .args([
                "run",
                "--repo",
                &repo_url,
                "--insecure",
                "--allow-genesis",
                "--mithril-aggregator",
                &loopback.aggregator(),
                "--mithril-genesis-vkey",
                &known.genesis_vkey,
                "--download-dir",
            ])
            .arg(&download)
            .args(["--until-epoch", until, "--window", "1", "--skip-validation"])
            .env_remove("DOLOS_STELAE_USER")
            .env_remove("DOLOS_STELAE_PASSWORD")
            .env_remove("DOLOS_STELAE_TOKEN")
            .output()
            .unwrap()
    };

    // Advance Dolos to epoch 2 with anchors off, then enable anchors (default
    // `backfill_required = true`) and advance to epoch 3 (capturing E = 2 and 3).
    let off_cfg = reg_node.write_config();
    let step1 = run_cli(&off_cfg, "2");
    assert_eq!(code(&step1), 0, "{}", stderr_words(&step1));

    reg_node.anchors.enabled = true;
    let on_cfg = reg_node.write_config();
    let step2 = run_cli(&on_cfg, "3");
    assert_eq!(code(&step2), 0, "{}", stderr_words(&step2));
    let step2_out = String::from_utf8_lossy(&step2.stdout);
    assert!(
        step2_out.contains("anchors: 0 sequences published, 0 failures"),
        "{step2_out}"
    );

    // Seed epoch-1 into the registry with `anchors backfill --repo` from a
    // storage directory that holds no Dolos store (only the captured set for E=2).
    let reg_cap_2 = read_captured_set(&captured_path(&reg_node.config.storage.path, 2)).unwrap();
    let reg_storeless_dir = tempfile::tempdir().unwrap();
    let reg_storeless_storage = reg_storeless_dir.path().join("no-dolos-store");
    let mut reg_storeless_node = chain.node();
    reg_storeless_node.config.storage.path = reg_storeless_storage.clone();
    let reg_storeless_cfg = reg_storeless_node.write_config();
    write_captured_set(&captured_path(&reg_storeless_storage, 2), &reg_cap_2).unwrap();

    let reg_sets = reg_storeless_dir.path().join("sets");
    std::fs::create_dir_all(&reg_sets).unwrap();
    let reg_set_1 = CapturedSet {
        network_magic: reg_cap_2.network_magic,
        sequence: 1,
        pools: BTreeMap::from([(rec_hash, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&reg_sets.join("1.json"), &reg_set_1).unwrap();
    write_captured_set(&reg_sets.join("2.json"), &reg_cap_2).unwrap();

    let reg_bf = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&reg_storeless_cfg)
        .args(["anchors", "backfill", "--sets"])
        .arg(&reg_sets)
        .arg("--recovered")
        .arg(&rec_dir)
        .args(["--repo", &repo_url, "--insecure"])
        .env_remove("DOLOS_STELAE_USER")
        .env_remove("DOLOS_STELAE_PASSWORD")
        .env_remove("DOLOS_STELAE_TOKEN")
        .output()
        .unwrap();
    assert_eq!(code(&reg_bf), 0, "{}", stderr_words(&reg_bf));

    // Rerunning `run` with default `backfill_required = true` now drains captured
    // epoch-2 and epoch-3 onto backfilled epoch-1.
    let step4 = run_cli(&on_cfg, "3");
    assert_eq!(code(&step4), 0, "{}", stderr_words(&step4));
    let step4_out = String::from_utf8_lossy(&step4.stdout);
    assert!(
        step4_out.contains("anchors: 2 sequences published (epoch-3:"),
        "{step4_out}"
    );

    let verify_scratch = tempfile::tempdir().unwrap();
    let anchors_reg = open_repository(
        &loopback.repository("cardano/cli-bf/anchors"),
        verify_scratch.path(),
    );
    let r1 = anchors_reg.pull_sequence(&AnchorsProfile, 1).unwrap();
    let r2 = anchors_reg.pull_sequence(&AnchorsProfile, 2).unwrap();
    let r3 = anchors_reg.pull_sequence(&AnchorsProfile, 3).unwrap();
    assert!(validate(&r1, &reg_set_1.expected()).unwrap().is_valid());
    assert!(validate(&r2, &Expected::default()).unwrap().is_valid());
    assert!(validate(&r3, &Expected::default()).unwrap().is_valid());
    let ri1 = r1.read_inscription().unwrap();
    let ri2 = r2.read_inscription().unwrap();
    let ri3 = r3.read_inscription().unwrap();
    assert_eq!(ri1.previous, None);
    assert_eq!(
        ri2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: ri1.digest().unwrap(),
        })
    );
    assert_eq!(
        ri3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: ri2.digest().unwrap(),
        })
    );
}

#[test]
fn anchors_backfill_cli_through_publishes_inclusive_range_without_captured_sets() {
    use std::collections::{BTreeMap, BTreeSet};

    use stelae::{dir::SnapshotDir, SnapshotReader as _};
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::anchors::{write_captured_set, CapturedSet};

    let dir = tempfile::tempdir().unwrap();
    let storage = dir.path().join("no-dolos-store");
    let root = dir.path().join("root");
    let sets_dir = dir.path().join("sets");
    let rec_dir = dir.path().join("recovered");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&rec_dir).unwrap();

    let cfg = dir.path().join("dolos.toml");
    std::fs::write(
        &cfg,
        format!(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n\
             [storage]\npath = {:?}\n",
            storage.display().to_string(),
        ),
    )
    .unwrap();

    let hex32 = |bytes: [u8; 32]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let body_1 = br#"{"name":"through-cli-pool-1"}"#.to_vec();
    let body_2 = br#"{"name":"through-cli-pool-2"}"#.to_vec();
    let h1 = body_hash(&body_1);
    let h2 = body_hash(&body_2);
    std::fs::write(rec_dir.join(hex32(h1)), &body_1).unwrap();
    std::fs::write(rec_dir.join(hex32(h2)), &body_2).unwrap();

    let set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([(h1, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([(h1, BTreeSet::new()), (h2, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h2, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&sets_dir.join("1.json"), &set_1).unwrap();
    write_captured_set(&sets_dir.join("2.json"), &set_2).unwrap();
    write_captured_set(&sets_dir.join("3.json"), &set_3).unwrap();

    let bf = Command::new(env!("CARGO_BIN_EXE_stelae-publisher"))
        .arg("--config")
        .arg(&cfg)
        .args(["anchors", "backfill", "--sets"])
        .arg(&sets_dir)
        .arg("--recovered")
        .arg(&rec_dir)
        .arg("--output-dir")
        .arg(&root)
        .args(["--through", "2"])
        .output()
        .unwrap();
    assert_eq!(code(&bf), 0, "{}", stderr_words(&bf));

    let bf_stdout = String::from_utf8_lossy(&bf.stdout);
    assert!(
        bf_stdout.contains("anchors backfill: epoch-1 to epoch-2, 2 sequences written, 0 resumed"),
        "{bf_stdout}"
    );
    assert!(
        bf_stdout.contains("last sequence (epoch-2): pools 2/2, dreps 0/0, proposals 0/0"),
        "{bf_stdout}"
    );

    let anchors = SnapshotDir::open(root.join("anchors")).unwrap();
    assert!(anchors.pull_sequence(&AnchorsProfile, 3).is_err());

    let snap_1 = anchors.pull_sequence(&AnchorsProfile, 1).unwrap();
    let snap_2 = anchors.pull_sequence(&AnchorsProfile, 2).unwrap();
    assert!(validate(&snap_1, &set_1.expected()).unwrap().is_valid());
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());

    let bodies_2 = bodies_of(&snap_2).unwrap();
    assert_eq!(bodies_2.get(Kind::Pool, &h1), Some(body_1.as_slice()));
    assert_eq!(bodies_2.get(Kind::Pool, &h2), Some(body_2.as_slice()));

    let ins_1 = snap_1.read_inscription().unwrap();
    let ins_2 = snap_2.read_inscription().unwrap();
    assert_eq!(ins_1.previous, None);
    assert_eq!(
        ins_2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: ins_1.digest().unwrap(),
        })
    );
    assert_eq!(
        anchors
            .pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        2
    );
}
