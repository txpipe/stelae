use std::{cell::Cell, io, path::PathBuf};

use dolos::engine::ReplayWorkspace;
use dolos_core::ChainPoint;
use dolos_snapshot::{export::Plan, source::SnapshotSource, DolosProfile};
use stelae::{dir::SnapshotDir, progress::Observer, Digest, SnapshotReader as _};
use stelae_blocks::BlocksProfile;
use stelae_cardano::{
    backfill::{self, Batching, Driver},
    batch, blocks, initialize,
    publisher::{publish_once, BackfillPublisher, Destination, PublishOutcome, RepositoryPublish},
    snapshot::BlocksRefusal,
    testing::{
        chain::Chain,
        loopback::{Loopback, Verdict},
        open_repository, seal_blank_blocks, Node,
    },
    Auth, MithrilSource, Point, Repository, RestoreSource, Selection,
};

#[test]
fn a_bounded_fixture_publishes_to_a_directory_through_the_new_host() {
    let node = Node::new();
    let (genesis, _) = node.replay_to_the_first_boundary();

    let destination = node.path().join("root");
    let (_, outcome) = publish_once(
        &node.config,
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: destination.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();

    let PublishOutcome::Directory { layers, .. } = outcome else {
        panic!("fixture was not published to the directory");
    };
    assert!(layers > 0);
    for layout in ["dolos", "blocks"] {
        assert!(
            destination.join(layout).join("oci-layout").is_file(),
            "{layout}"
        );
    }
    assert!(
        node.config.storage.path.join("scratch").is_dir(),
        "the index runs spool under the storage path, not the system's"
    );

    let restored = Node::new();
    let outcome = initialize::run(
        &restored.config,
        &genesis,
        &initialize::Options {
            source: RestoreSource::Dir(destination),
            point: Point::Latest,
            auth: Auth::Anonymous,
            insecure: false,
            scratch_dir: None,
            skip_space_check: false,
            resume: false,
            allow_genesis: false,
        },
        &Observer::silent(),
    )
    .unwrap();
    assert_eq!(outcome, initialize::Outcome::Restored { sequence: 1 });
    assert!(dolos::storage::has_existing_data(&restored.config).unwrap());
}

/// A fresh lineage's first snapshot reproduces itself: the stores it restores
/// publish the same inscription again.
#[test]
fn a_restored_snapshot_publishes_the_same_inscription() {
    fn publish(node: &Node, genesis: &dolos_core::Genesis, destination: PathBuf) -> String {
        let (_, outcome) = publish_once(
            &node.config,
            genesis,
            Selection::default(),
            Destination::Directory {
                path: destination,
                scratch_dir: None,
            },
            false,
            &Observer::silent(),
        )
        .unwrap();
        let PublishOutcome::Directory { identity, .. } = outcome else {
            panic!("fixture was not published to the directory");
        };
        identity
    }

    let node = Node::new();
    let (genesis, _) = node.replay_to_the_first_boundary();
    let first = node.path().join("first");
    let published = publish(&node, &genesis, first.clone());

    let restored = Node::new();
    let outcome = initialize::run(
        &restored.config,
        &genesis,
        &initialize::Options {
            source: RestoreSource::Dir(first),
            point: Point::Latest,
            auth: Auth::Anonymous,
            insecure: false,
            scratch_dir: None,
            skip_space_check: false,
            resume: false,
            allow_genesis: false,
        },
        &Observer::silent(),
    )
    .unwrap();
    assert_eq!(outcome, initialize::Outcome::Restored { sequence: 1 });

    let republished = publish(&restored, &genesis, restored.path().join("second"));
    assert_eq!(republished, published);
}

/// A directory Dolos snapshot lists its own layers and names the blocks
/// snapshot Dolos wrote beside it, and its parameters carry no retained epochs.
#[test]
fn a_directory_dolos_snapshot_names_the_blocks_snapshot_beside_it() {
    let node = Node::new();
    let (genesis, _) = node.replay_to_the_first_boundary();

    let root = node.path().join("root");
    publish_once(
        &node.config,
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: root.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();

    let read = |layout: &str, profile: &dyn stelae::Profile| {
        SnapshotDir::open(root.join(layout))
            .unwrap()
            .pull_sequence(profile, 1)
            .unwrap()
            .read_inscription()
            .unwrap()
    };
    let snapshot = read("dolos", &DolosProfile);
    let blocks = read("blocks", &BlocksProfile);
    let position = dolos_snapshot::read_position(&snapshot.position).unwrap();
    assert_eq!(position.blocks, Some(blocks.digest().unwrap()));
    assert_eq!(snapshot.previous, None);
    assert!(!snapshot.diff.is_empty() && !snapshot.tip.is_empty());
    assert!(
        snapshot.parameters.get("stateEpochs").is_none(),
        "{}",
        snapshot.parameters
    );
}

#[test]
fn relocated_backfill_publishes_a_pending_boundary_before_any_advance() {
    struct Publisher {
        expected: ChainPoint,
        scratch: PathBuf,
        blocks: Option<Digest>,
        fail: bool,
        called: Cell<bool>,
        cancel: tokio_util::sync::CancellationToken,
    }

    impl backfill::Publish for Publisher {
        fn publish(&self, plan: &Plan, source: &dyn SnapshotSource) -> Result<(), backfill::Error> {
            assert_eq!(plan.sequence, 1);
            assert_eq!(plan.blocks, self.blocks);
            assert_eq!(plan.scratch.as_ref(), Some(&self.scratch));
            assert_eq!(
                source.committed_position().unwrap(),
                Some(self.expected.clone())
            );
            self.called.set(true);
            if self.fail {
                self.cancel.cancel();
                Err(backfill::Error::caller(io::Error::other(
                    "publication failed",
                )))
            } else {
                Ok(())
            }
        }

        /// An empty repository, which the boundary starts.
        fn latest(&self, _: &Plan) -> Result<Option<batch::Committed>, backfill::Error> {
            Ok(None)
        }

        fn snapshot(&self, _: u64) -> Result<Option<batch::Held>, backfill::Error> {
            unreachable!("a batch of one never asks")
        }

        fn blocks(
            &self,
            plan: &Plan,
            _: &dyn Fn() -> Result<blocks::EpochFiles, backfill::Error>,
        ) -> Result<Digest, backfill::Error> {
            assert_eq!(plan.sequence, 1);
            assert!(!self.called.get(), "named before the publish");
            self.blocks.ok_or_else(|| {
                blocks::Error::Differs {
                    repository: "oci://registry.invalid/cardano/preview/blocks".to_owned(),
                    sequence: 1,
                    epoch: 0,
                    held: Digest::compute(b"held"),
                    reproduced: Digest::compute(b"reproduced"),
                }
                .into()
            })
        }

        fn finalize(
            &self,
            _: &dolos_snapshot::prepare::Finalizing<'_>,
            _: Option<&batch::Committed>,
            _: &dyn SnapshotSource,
        ) -> Result<batch::Committed, backfill::Error> {
            unreachable!("a batch of one prepares nothing")
        }
    }

    let node = Node::new();
    let (genesis, boundary) = node.replay_to_the_first_boundary();

    let observer = Observer::silent();
    let named = Some(Digest::compute(b"the blocks snapshot at 1"));

    // A boundary whose blocks snapshot is refused is refused before the publish.
    for (fail, blocks) in [(true, named), (false, named), (false, None)] {
        let cancel = tokio_util::sync::CancellationToken::new();
        let publish = Publisher {
            expected: boundary.clone(),
            scratch: node.path().join("spool"),
            blocks,
            fail,
            called: Cell::new(false),
            cancel: cancel.clone(),
        };
        let open_workspace = || {
            ReplayWorkspace::open(&node.config, genesis.clone()).map_err(backfill::Error::caller)
        };
        let driver = Driver {
            genesis: &genesis,
            download_dir: node.path().join("unused"),
            scratch: node.path().join("spool"),
            window: 1,
            until_epoch: Some(1),
            cancel,
            beacon: &|| unreachable!("the publish decides this run"),
            fetch: &|_, _, _| unreachable!("the publish decides this run"),
            replay: &(),
            open_workspace: &open_workspace,
            check_stores: &|| backfill::refuse_archive_behind(&node.config, genesis.clone()),
            publish: &publish,
            batching: Batching {
                limits: batch::Limits::ONE,
                storage_path: node.config.storage.path.clone(),
                repository: "oci://registry.invalid/cardano/preview".to_owned(),
                room: &|_, _| true,
                observer: &observer,
            },
            anchors: Default::default(),
        };
        match driver.run() {
            Err(backfill::Error::Blocks(blocks::Error::Differs { sequence: 1, .. }))
                if blocks.is_none() =>
            {
                assert!(!publish.called.get())
            }
            outcome => {
                assert_eq!(outcome.is_err(), fail, "{outcome:?}");
                assert!(publish.called.get());
            }
        }

        let workspace = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        assert_eq!(
            workspace.snapshot().committed_position().unwrap(),
            Some(boundary.clone())
        );
        workspace.finish().unwrap();
    }
}

#[test]
fn cold_start_fails_closed_and_genesis_requires_explicit_opt_in() {
    let node = Node::new();
    let genesis = dolos_cardano::include::preview::load();
    let mut options = initialize::Options {
        source: RestoreSource::Dir(node.path().join("missing-snapshot")),
        point: Point::Latest,
        auth: Auth::Anonymous,
        insecure: false,
        scratch_dir: None,
        skip_space_check: false,
        resume: false,
        allow_genesis: false,
    };

    let error = initialize::run(&node.config, &genesis, &options, &Observer::silent())
        .unwrap_err()
        .to_string();
    assert!(error.contains("refusing genesis fallback"), "{error}");

    options.allow_genesis = true;
    assert_eq!(
        initialize::run(&node.config, &genesis, &options, &Observer::silent()).unwrap(),
        initialize::Outcome::Genesis
    );
    // A restart before the first committed block preserves the explicit
    // genesis decision only while the invocation opts in again.
    assert_eq!(
        initialize::run(&node.config, &genesis, &options, &Observer::silent()).unwrap(),
        initialize::Outcome::Genesis
    );
}

#[test]
fn a_rolling_history_is_refused_before_any_store_opens() {
    let node = Node::new();
    let genesis = dolos_cardano::include::preview::load();
    let mut config = node.config.clone();
    config.storage.path = node.path().join("rolling");
    config.history = dolos_core::config::HistoryConfig::rolling(
        dolos_core::config::HistoryWindow::slots(432_000),
    );
    let options = initialize::Options {
        source: RestoreSource::Dir(node.path().join("missing-snapshot")),
        point: Point::Latest,
        auth: Auth::Anonymous,
        insecure: false,
        scratch_dir: None,
        skip_space_check: false,
        resume: false,
        allow_genesis: true,
    };

    let error = initialize::run(&config, &genesis, &options, &Observer::silent())
        .unwrap_err()
        .to_string();
    assert!(error.contains("history.mode = \"full\""), "{error}");
    assert!(!config.storage.path.exists());
}

#[test]
fn a_rolling_history_is_refused_before_backfill_creates_anything() {
    let node = Node::new();
    let genesis = dolos_cardano::include::preview::load();
    let mut config = node.config.clone();
    config.storage.path = node.path().join("rolling");
    config.history = dolos_core::config::HistoryConfig::rolling(
        dolos_core::config::HistoryWindow::slots(432_000),
    );
    let options = backfill::Options {
        direct_s3: None,
        repository: "oci://registry.invalid/cardano/preview".parse().unwrap(),
        auth: Auth::Anonymous,
        insecure: false,
        scratch_dir: None,
        concurrency: None,
        monolithic_max: None,
        download_dir: None,
        window: 1,
        until_epoch: None,
        skip_validation: false,
        mithril: MithrilSource {
            aggregator: "http://unused.invalid".to_owned(),
            genesis_vkey: String::new(),
        },
        limits: batch::Limits::ONE,
        anchors: Default::default(),
    };

    let error = backfill::run(
        &config,
        &genesis,
        &options,
        tokio_util::sync::CancellationToken::new(),
        &Observer::silent(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("history.mode = \"full\""), "{error}");
    assert!(!config.storage.path.exists());
}

/// The check asks what opening a workspace would refuse before it opens a store
/// itself, which would create it.
#[test]
fn a_configuration_the_engine_refuses_creates_no_store_in_the_check() {
    let node = Node::new();
    let mut config = node.config.clone();
    config.storage.path = node.path().join("refused");
    config.chain.network = "custom".to_owned();

    let error =
        backfill::refuse_archive_behind(&config, dolos_cardano::include::preview::load().into())
            .unwrap_err();
    assert!(matches!(error, backfill::Error::Caller(_)), "{error}");
    assert!(!config.storage.path.exists());
}

/// The host's own run looks at the stores before it replays or publishes.
#[test]
fn a_backfill_refuses_stores_whose_state_passed_the_archive() {
    use dolos_core::{StateStore as _, StateWriter as _};

    let node = Node::new();
    let (genesis, boundary) = node.replay_to_the_first_boundary();

    let state = dolos::storage::open_state_store(&node.config).unwrap();
    let writer = state.start_writer().unwrap();
    let past = ChainPoint::Specific(boundary.slot() + 1, boundary.hash().unwrap());
    writer.set_cursor(past).unwrap();
    writer.commit().unwrap();
    state.shutdown().unwrap();
    drop(state);

    let options = backfill::Options {
        direct_s3: None,
        repository: "oci://registry.invalid/cardano/preview".parse().unwrap(),
        auth: Auth::Anonymous,
        insecure: false,
        scratch_dir: None,
        concurrency: None,
        monolithic_max: None,
        download_dir: Some(node.path().join("unused")),
        window: 1,
        until_epoch: Some(1),
        skip_validation: true,
        mithril: MithrilSource {
            aggregator: "http://unused.invalid".to_owned(),
            genesis_vkey: String::new(),
        },
        limits: batch::Limits::ONE,
        anchors: Default::default(),
    };
    let error = backfill::run(
        &node.config,
        &genesis,
        &options,
        tokio_util::sync::CancellationToken::new(),
        &Observer::silent(),
    )
    .unwrap_err();
    assert!(
        matches!(error, backfill::Error::ArchiveBehind { .. }),
        "{error}"
    );
}

/// The option reaches a backfill's spool and the staging of both its
/// snapshots: nothing lands on the store volume. The source is the immutable
/// files on disk, so the run replays to its first boundary and asks nothing
/// more.
#[test]
fn a_backfill_spools_under_the_scratch_directory_it_is_given() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let chain = Chain::shelley(Chain::blocks_per_epoch() + 1, |_| {});
    let node = chain.node();
    let download = chain.write_immutable(&node);
    let default = node.config.storage.path.join("scratch");
    let spool = node.path().join("named-spool");

    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();

    let options = backfill::Options {
        direct_s3: None,
        repository: loopback.repository("cardano/test").parse().unwrap(),
        auth: Auth::Anonymous,
        insecure: true,
        scratch_dir: Some(spool.clone()),
        concurrency: None,
        monolithic_max: None,
        download_dir: Some(download),
        window: 1,
        until_epoch: Some(1),
        skip_validation: true,
        mithril: MithrilSource {
            aggregator: "http://unused.invalid".to_owned(),
            genesis_vkey: String::new(),
        },
        limits: batch::Limits::ONE,
        anchors: Default::default(),
    };
    let outcome = backfill::run(
        &node.config,
        &chain.genesis,
        &options,
        tokio_util::sync::CancellationToken::new(),
        &Observer::silent(),
    );

    assert_eq!(
        outcome.as_ref().ok(),
        Some(&backfill::Outcome::UntilEpoch { sequence: 1 }),
        "{outcome:?}"
    );
    assert!(spool.is_dir());
    assert!(!default.exists());
    assert!(loopback
        .manifest("cardano/test/blocks", "epoch-1")
        .is_some());
    assert!(loopback.manifest("cardano/test/dolos", "epoch-1").is_some());
}

/// A larger batch through the host entry point, with a source nothing answers
/// at.
fn batched_options() -> backfill::Options {
    backfill::Options {
        direct_s3: None,
        repository: "oci://registry.invalid/cardano/preview".parse().unwrap(),
        auth: Auth::Anonymous,
        insecure: false,
        scratch_dir: None,
        concurrency: None,
        monolithic_max: None,
        download_dir: None,
        window: 1,
        until_epoch: None,
        skip_validation: false,
        mithril: MithrilSource {
            aggregator: "http://unused.invalid".to_owned(),
            genesis_vkey: String::new(),
        },
        limits: batch::Limits {
            max_epochs: std::num::NonZeroU64::new(2).unwrap(),
            scratch: u64::MAX,
            reserve_per_epoch: 0,
        },
        anchors: Default::default(),
    }
}

/// The host entry point starts a larger batch: this one stops only at the
/// cancellation it was handed, past where its stores opened.
#[test]
fn a_batch_above_one_runs_through_the_host() {
    let node = Node::new();
    let genesis = dolos_cardano::include::preview::load();
    let mut config = node.config.clone();
    config.storage.path = node.path().join("batched");
    let options = batched_options();

    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let error =
        backfill::run(&config, &genesis, &options, cancel, &Observer::silent()).unwrap_err();
    assert!(matches!(error, backfill::Error::Interrupted), "{error}");
    assert!(config.storage.path.exists());
    // A batch opens before the first check of the cancellation, and a batch of
    // one never opens.
    assert!(batch::dir_in(&config.storage.path).exists());
}

/// A real listing that fails stays the source failure a larger batch closes on,
/// so an outage can't hold back what it prepared. Takes the retries' whole
/// backoff.
#[test]
fn an_aggregator_that_doesnt_answer_fails_a_batched_run_as_the_source() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let node = Node::new();
    let genesis = dolos_cardano::include::preview::load();
    let mut config = node.config.clone();
    config.storage.path = node.path().join("batched");

    let error = backfill::run(
        &config,
        &genesis,
        &batched_options(),
        tokio_util::sync::CancellationToken::new(),
        &Observer::silent(),
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            backfill::Error::Mithril {
                what: "listing mithril snapshots",
                ..
            }
        ),
        "{error}"
    );
}

/// A back-fill names the blocks snapshot at a boundary through the refusals a
/// publish makes: one of another sequence, above or below, or of another
/// network is refused, whatever tag the root holds it under, and a read the
/// registry refuses fails rather than reading as absent. Each is decided
/// before the epoch's files are asked for, which a snapshot of its own
/// sequence and network, or none, goes on to. Called on the publisher itself,
/// short of the driver's retries.
#[test]
fn a_backfill_names_no_blocks_snapshot_of_another_sequence_or_network() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let node = Node::new();
    let (genesis, _) = node.replay_to_the_first_boundary();
    let magic = u64::from(genesis.network_magic());
    let epoch = genesis.shelley.epoch_length.unwrap() as u64;
    let plan = {
        let workspace = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        let plan = workspace.snapshot().plan(magic).unwrap();
        workspace.finish().unwrap();
        plan
    };
    assert_eq!(plan.sequence, 1);

    let named = |plan: &Plan, seed: &dyn Fn(&Loopback, &std::path::Path) -> Option<Digest>| {
        let registry = tempfile::tempdir().unwrap();
        let loopback = Loopback::serve(registry.path()).unwrap();
        let sealed = seed(&loopback, registry.path());
        let repo: Repository = loopback.repository("cardano/test").parse().unwrap();
        let observer = Observer::silent();
        let publisher = BackfillPublisher {
            config: &node.config,
            settings: RepositoryPublish {
                repo: &repo,
                auth: Auth::Anonymous,
                insecure: true,
                scratch_dir: None,
                tuning: Default::default(),
            },
            observer: &observer,
        };
        let asked = Cell::new(false);
        let files = || {
            asked.set(true);
            Err(backfill::Error::Interrupted)
        };
        let found = backfill::Publish::blocks(&publisher, plan, &files);
        assert_eq!(
            asked.get(),
            matches!(found, Err(backfill::Error::Interrupted)),
            "{found:?}"
        );
        (sealed, found)
    };
    let seal = |loopback: &Loopback, magic: u64, sequence: u64| {
        let scratch = tempfile::tempdir().unwrap();
        let first = (sequence - 1) * epoch;
        seal_blank_blocks(
            &open_repository(&loopback.repository("cardano/test/blocks"), scratch.path()),
            magic,
            sequence,
            (sequence - 1, first, first + epoch - 1),
        )
    };

    let (sealed, found) = named(&plan, &|loopback, _| Some(seal(loopback, magic, 1)));
    assert!(sealed.is_some());
    assert!(
        matches!(found, Err(backfill::Error::Interrupted)),
        "{found:?}"
    );

    let (_, found) = named(&plan, &|_, _| None);
    assert!(
        matches!(found, Err(backfill::Error::Interrupted)),
        "{found:?}"
    );

    let (_, found) = named(&plan, &|loopback, registry| {
        // Sequence 2's snapshot, tagged as sequence 1's too.
        seal(loopback, magic, 2);
        let tags = registry.join("cardano/test/blocks/manifests/tags");
        std::fs::copy(tags.join("epoch-2"), tags.join("epoch-1")).unwrap();
        None
    });
    let refused = refusal(found);
    assert!(
        matches!(
            refused,
            BlocksRefusal::OtherSequence {
                sequence: 1,
                found: 2,
                ..
            }
        ),
        "{refused:?}"
    );

    let second = Plan {
        sequence: 2,
        ..plan.clone()
    };
    let (_, found) = named(&second, &|loopback, registry| {
        // Sequence 1's snapshot, tagged as sequence 2's too.
        seal(loopback, magic, 1);
        let tags = registry.join("cardano/test/blocks/manifests/tags");
        std::fs::copy(tags.join("epoch-1"), tags.join("epoch-2")).unwrap();
        None
    });
    let refused = refusal(found);
    assert!(
        matches!(
            refused,
            BlocksRefusal::OtherSequence {
                sequence: 2,
                found: 1,
                ..
            }
        ),
        "{refused:?}"
    );

    let (_, found) = named(&plan, &|loopback, _| {
        seal(loopback, magic + 1, 1);
        None
    });
    let refused = refusal(found);
    assert!(
        matches!(refused, BlocksRefusal::OtherNetwork { found, .. } if found == magic + 1),
        "{refused:?}"
    );

    // A 403 ends the read on its first attempt, and is no absence.
    let (_, found) = named(&plan, &|loopback, _| {
        seal(loopback, magic, 1);
        loopback.rule(|seen| {
            match seen.method == "GET" && seen.path.ends_with("/blocks/manifests/epoch-1") {
                true => Verdict::Refuse(403),
                false => Verdict::Proceed,
            }
        });
        None
    });
    match found {
        Err(backfill::Error::Blocks(error @ blocks::Error::Repository { .. })) => {
            assert!(!error.is_refusal(), "{error}")
        }
        other => panic!("not a failed read: {other:?}"),
    }
}

/// The blocks refusal a back-fill's publisher gave.
fn refusal(found: Result<Digest, backfill::Error>) -> BlocksRefusal {
    match found {
        Err(backfill::Error::Blocks(blocks::Error::Refused(refusal))) => refusal,
        other => panic!("not refused: {other:?}"),
    }
}

#[test]
fn anchors_publishes_two_consecutive_boundaries_on_directory() {
    let node = Node::new();
    let (genesis, first) = node.replay_to_the_first_boundary();
    let root = node.path().join("root");
    let enabled = stelae_cardano::config::AnchorsConfig { enabled: true };

    // Default config leaves anchors off.
    let disabled_root = node.path().join("disabled-root");
    publish_once(
        &node.config,
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: disabled_root.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(!disabled_root.join("anchors").exists());

    // Boundary 1 with anchors enabled.
    let expected_1 = {
        let ws = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        let active = ws.snapshot().active_anchors(1).unwrap();
        ws.finish().unwrap();
        stelae_cardano::anchors::CapturedSet::from_active(genesis.network_magic(), 1, active)
            .expected()
    };
    stelae_cardano::publisher::publish_once_with(
        &node.config,
        &enabled,
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: root.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();

    // Replay to boundary 2 and publish again.
    node.replay_to_the_second_boundary(&genesis, &first);
    let expected_2 = {
        let ws = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        let active = ws.snapshot().active_anchors(2).unwrap();
        ws.finish().unwrap();
        stelae_cardano::anchors::CapturedSet::from_active(genesis.network_magic(), 2, active)
            .expected()
    };
    stelae_cardano::publisher::publish_once_with(
        &node.config,
        &enabled,
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: root.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();

    let dir = SnapshotDir::open(root.join("anchors")).unwrap();
    let snap_1 = dir
        .pull_sequence(&stelae_anchors::AnchorsProfile, 1)
        .unwrap();
    let snap_2 = dir
        .pull_sequence(&stelae_anchors::AnchorsProfile, 2)
        .unwrap();
    let latest = dir.pull_latest(&stelae_anchors::AnchorsProfile).unwrap();

    let report_1 = stelae_anchors::validate(&snap_1, &expected_1).unwrap();
    assert!(report_1.is_valid(), "{report_1:?}");
    let report_2 = stelae_anchors::validate(&snap_2, &expected_2).unwrap();
    assert!(report_2.is_valid(), "{report_2:?}");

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
    assert_eq!(latest.read_inscription().unwrap().sequence, 2);
    assert!(
        stelae_cardano::anchors::list_captured_sets(&stelae_cardano::anchors::captured_dir(
            &node.config.storage.path
        ))
        .unwrap()
        .is_empty()
    );
}

#[test]
fn anchors_carries_bodies_forward_and_drops_departed_entities() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, no_extra_bodies, publish_pending, write_captured_set, Action, AnchorsRepo,
        CapturedSet,
    };

    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let repo_dir = tmp.path().join("anchors");
    let repo = AnchorsRepo::open_directory(&repo_dir).unwrap();

    let body_a = br#"{"name":"pool-a"}"#.to_vec();
    let hash_a = body_hash(&body_a);
    let body_b = br#"{"name":"pool-b"}"#.to_vec();
    let hash_b = body_hash(&body_b);
    let body_drep = br#"{"name":"drep-1"}"#.to_vec();
    let hash_drep = body_hash(&body_drep);
    let hash_c = body_hash(b"missing-pool-c");

    let set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([
            (hash_a, BTreeSet::from(["https://a.invalid".to_owned()])),
            (hash_b, BTreeSet::from(["https://b.invalid".to_owned()])),
        ]),
        dreps: BTreeMap::from([(hash_drep, BTreeSet::from(["https://d.invalid".to_owned()]))]),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();

    let report_1 = publish_pending(&repo, &work, &mut |_, _| {
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash_a, body_a.clone());
        bodies.insert(Kind::Pool, hash_b, body_b.clone());
        bodies.insert(Kind::Drep, hash_drep, body_drep.clone());
        Ok(bodies)
    })
    .unwrap();
    assert_eq!(report_1.sequences.len(), 1);
    assert_eq!(report_1.sequences[0].action, Action::Published);
    assert_eq!(report_1.sequences[0].pools.expected, 2);
    assert_eq!(report_1.sequences[0].pools.present, 2);
    assert_eq!(report_1.sequences[0].pools.carried_over, 0);
    assert_eq!(report_1.sequences[0].dreps.present, 1);

    // Sequence 2: pool B leaves the set, pool C joins (no body), drep stays.
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([
            (hash_a, BTreeSet::from(["https://a.invalid".to_owned()])),
            (hash_c, BTreeSet::from(["https://c.invalid".to_owned()])),
        ]),
        dreps: BTreeMap::from([(hash_drep, BTreeSet::from(["https://d.invalid".to_owned()]))]),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 2), &set_2).unwrap();

    let report_2 = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap();
    assert_eq!(report_2.sequences.len(), 1);
    let seq_2 = report_2.sequences[0];
    assert_eq!(seq_2.pools.expected, 2);
    assert_eq!(seq_2.pools.present, 1);
    assert_eq!(seq_2.pools.carried_over, 1);
    assert_eq!(seq_2.dreps.expected, 1);
    assert_eq!(seq_2.dreps.present, 1);
    assert_eq!(seq_2.dreps.carried_over, 1);

    let dir = SnapshotDir::open(&repo_dir).unwrap();
    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    let validation = validate(&snap_2, &set_2.expected()).unwrap();
    assert!(validation.is_valid(), "{validation:?}");

    let held = bodies_of(&snap_2).unwrap();
    assert_eq!(held.get(Kind::Pool, &hash_a), Some(body_a.as_slice()));
    assert_eq!(held.get(Kind::Pool, &hash_b), None);
    assert_eq!(held.get(Kind::Pool, &hash_c), None);
    assert_eq!(held.get(Kind::Drep, &hash_drep), Some(body_drep.as_slice()));
}

#[test]
fn anchors_accepts_held_valid_tag_and_refuses_invalid_or_gapped_sets() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{body_hash, seal, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, no_extra_bodies, publish_pending, write_captured_set, Action, AnchorsRepo,
        CapturedSet, Error as AnchorsError,
    };

    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let repo_dir = tmp.path().join("anchors");
    let dir = SnapshotDir::create(&repo_dir).unwrap();

    let body_a = b"pool-a-body".to_vec();
    let hash_a = body_hash(&body_a);
    let hash_b = body_hash(b"pool-b-body");
    let set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([(hash_a, BTreeSet::new()), (hash_b, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    // Seed a valid epoch-1 carrying body_a (different digest than an empty-body
    // seal).
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, hash_a, body_a);
    seal(&dir, 2, 1, None, &set_1.expected(), &bodies).unwrap();

    // Accepting a held valid tag succeeds even though sealing now would carry no
    // bodies.
    let repo = AnchorsRepo::open_directory(&repo_dir).unwrap();
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();
    let report = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap();
    assert_eq!(
        report.sequences[0].action,
        Action::AcceptedHeld {
            latest_moved: false
        }
    );
    assert!(!captured_path(&work, 1).exists());

    // A held tag that does not validate against the captured set is refused, naming
    // it.
    let wrong_set = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([(hash_b, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 1), &wrong_set).unwrap();
    let err = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap_err();
    assert!(
        matches!(err, AnchorsError::InvalidHeld { sequence: 1, .. }),
        "{err}"
    );
    assert!(captured_path(&work, 1).exists());
    std::fs::remove_file(captured_path(&work, 1)).unwrap();

    // A captured set that does not follow repository latest (latest is 1, captured
    // is 3) refuses by name and publishes nothing.
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 3), &set_3).unwrap();
    let gap = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap_err();
    let msg = gap.to_string();
    assert!(
        matches!(
            gap,
            AnchorsError::Gap {
                latest: 1,
                sequence: 3,
                distance: 1,
                ..
            }
        ),
        "{msg}"
    );
    assert!(msg.contains("1") && msg.contains("3"), "{msg}");
    assert!(captured_path(&work, 3).exists());
    assert!(dir
        .pull_sequence(&stelae_anchors::AnchorsProfile, 3)
        .is_err());
}

#[test]
fn anchors_interrupted_between_tip_and_sequence_finishes_first_inscription() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, publish_pending, write_captured_set, Action, AnchorsRepo, CapturedSet,
        Error as AnchorsError,
    };

    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let scratch = tmp.path().join("scratch");
    let registry_dir = tmp.path().join("registry");
    let loopback = Loopback::serve(&registry_dir).unwrap();
    let root: Repository = loopback.repository("cardano/test").parse().unwrap();

    let body_a = b"pool-a-v1".to_vec();
    let hash_a = body_hash(&body_a);
    let body_b = b"pool-b-v1".to_vec();
    let hash_b = body_hash(&body_b);

    let set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([
            (hash_a, BTreeSet::from(["https://a.invalid".to_owned()])),
            (hash_b, BTreeSet::from(["https://b.invalid".to_owned()])),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();

    // Stop after `epoch-1.tip` is written, before `epoch-1` lands.
    loopback.rule(|seen| {
        if seen.method == "PUT" && seen.path.ends_with("/anchors/manifests/epoch-1") {
            Verdict::Refuse(400)
        } else {
            Verdict::Proceed
        }
    });

    let repo = AnchorsRepo::open_registry(
        &root,
        true,
        Auth::Anonymous,
        scratch.clone(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    let interrupted = publish_pending(&repo, &work, &mut |_, _| {
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash_a, body_a.clone());
        Ok(bodies)
    });
    assert!(interrupted.is_err());
    let tip_bytes = loopback
        .manifest("cardano/test/anchors", "epoch-1.tip")
        .expect("epoch-1.tip was written");
    assert!(loopback
        .manifest("cardano/test/anchors", "epoch-1")
        .is_none());
    assert!(loopback
        .manifest("cardano/test/anchors", "latest")
        .is_none());
    let tip_manifest: stelae::manifest::Manifest = serde_json::from_slice(&tip_bytes).unwrap();
    let first_identity: Digest = tip_manifest.config.digest.parse().unwrap();

    // Resume with one more body (body_b) and a second captured boundary.
    loopback.release();
    let set_2 = CapturedSet {
        sequence: 2,
        ..set_1.clone()
    };
    write_captured_set(&captured_path(&work, 2), &set_2).unwrap();

    let repo = AnchorsRepo::open_registry(
        &root,
        true,
        Auth::Anonymous,
        scratch.clone(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    let resumed = publish_pending(&repo, &work, &mut |_, _| {
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash_a, body_a.clone());
        bodies.insert(Kind::Pool, hash_b, body_b.clone());
        Ok(bodies)
    })
    .unwrap();
    assert_eq!(resumed.sequences.len(), 2);
    assert_eq!(resumed.sequences[0].sequence, 1);
    assert_eq!(resumed.sequences[0].action, Action::FinishedTip);
    assert_eq!(resumed.sequences[0].pools.present, 1);
    assert_eq!(resumed.sequences[1].sequence, 2);
    assert_eq!(resumed.sequences[1].action, Action::Published);
    assert_eq!(resumed.sequences[1].pools.carried_over, 1);
    assert_eq!(resumed.sequences[1].pools.present, 2);

    let read = open_repository(&loopback.repository("cardano/test/anchors"), &scratch);
    let snap_1 = read.pull_sequence(&AnchorsProfile, 1).unwrap();
    let ins_1 = snap_1.read_inscription().unwrap();
    assert_eq!(ins_1.digest().unwrap(), first_identity);
    assert!(validate(&snap_1, &set_1.expected()).unwrap().is_valid());
    let bodies_1 = bodies_of(&snap_1).unwrap();
    assert_eq!(bodies_1.get(Kind::Pool, &hash_a), Some(body_a.as_slice()));
    assert_eq!(bodies_1.get(Kind::Pool, &hash_b), None);

    let snap_2 = read.pull_sequence(&AnchorsProfile, 2).unwrap();
    let ins_2 = snap_2.read_inscription().unwrap();
    assert_eq!(
        ins_2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: first_identity,
        })
    );
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());
    let bodies_2 = bodies_of(&snap_2).unwrap();
    assert_eq!(bodies_2.get(Kind::Pool, &hash_a), Some(body_a.as_slice()));
    assert_eq!(bodies_2.get(Kind::Pool, &hash_b), Some(body_b.as_slice()));

    // An invalid `.tip` manifest is refused, naming it, without writing epoch-3.
    let bad_set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 3), &bad_set_3).unwrap();
    read.put_manifest("epoch-3.tip", b"{not json".to_vec())
        .unwrap();
    let bad =
        publish_pending(&repo, &work, &mut stelae_cardano::anchors::no_extra_bodies).unwrap_err();
    assert!(
        matches!(bad, AnchorsError::InvalidTip { sequence: 3, .. }),
        "{bad}"
    );
    assert!(loopback
        .manifest("cardano/test/anchors", "epoch-3")
        .is_none());
}

#[test]
fn anchors_interrupted_between_sequence_and_latest_only_moves_latest() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{body_hash, validate, AnchorsProfile, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, no_extra_bodies, publish_pending, write_captured_set, Action, AnchorsRepo,
        CapturedSet,
    };

    let _ = rustls::crypto::ring::default_provider().install_default();
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let scratch = tmp.path().join("scratch");
    let registry_dir = tmp.path().join("registry");
    let loopback = Loopback::serve(&registry_dir).unwrap();
    let root: Repository = loopback.repository("cardano/test").parse().unwrap();

    let body_a = b"pool-a-body".to_vec();
    let hash_a = body_hash(&body_a);
    let set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([(hash_a, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();
    let repo = AnchorsRepo::open_registry(
        &root,
        true,
        Auth::Anonymous,
        scratch.clone(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    publish_pending(&repo, &work, &mut |_, _| {
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash_a, body_a.clone());
        Ok(bodies)
    })
    .unwrap();

    // Stop between `epoch-2` and `latest`.
    let set_2 = CapturedSet {
        sequence: 2,
        ..set_1.clone()
    };
    write_captured_set(&captured_path(&work, 2), &set_2).unwrap();
    loopback.rule(|seen| {
        if seen.method == "PUT" && seen.path.ends_with("/anchors/manifests/latest") {
            Verdict::Refuse(400)
        } else {
            Verdict::Proceed
        }
    });
    assert!(publish_pending(&repo, &work, &mut no_extra_bodies).is_err());
    let held_2 = loopback
        .manifest("cardano/test/anchors", "epoch-2")
        .expect("epoch-2 was written");
    assert_eq!(
        loopback.manifest("cardano/test/anchors", "latest"),
        loopback.manifest("cardano/test/anchors", "epoch-1")
    );
    let uploads_before = loopback.accounting("cardano/test/anchors").uploads;

    // Resume: validates held epoch-2 and only moves latest, uploading nothing new.
    loopback.release();
    let repo = AnchorsRepo::open_registry(
        &root,
        true,
        Auth::Anonymous,
        scratch.clone(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    let report = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap();
    assert_eq!(
        report.sequences[0].action,
        Action::AcceptedHeld { latest_moved: true }
    );
    assert_eq!(
        loopback
            .manifest("cardano/test/anchors", "latest")
            .as_deref(),
        Some(held_2.as_slice())
    );
    assert_eq!(
        loopback.accounting("cardano/test/anchors").uploads,
        uploads_before
    );
    assert!(!captured_path(&work, 2).exists());

    let read = open_repository(&loopback.repository("cardano/test/anchors"), &scratch);
    let latest = read.pull_latest(&AnchorsProfile).unwrap();
    assert!(validate(&latest, &set_2.expected()).unwrap().is_valid());
}

#[test]
fn backfill_with_anchors_enabled_publishes_to_registry_over_two_boundaries() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let chain = Chain::shelley(2 * Chain::blocks_per_epoch() + 1, |_| {});
    let node = chain.node();
    let download = chain.write_immutable(&node);
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();

    let options = backfill::Options {
        direct_s3: None,
        repository: loopback.repository("cardano/test").parse().unwrap(),
        auth: Auth::Anonymous,
        insecure: true,
        scratch_dir: None,
        concurrency: None,
        monolithic_max: None,
        download_dir: Some(download),
        window: 1,
        until_epoch: Some(2),
        skip_validation: true,
        mithril: MithrilSource {
            aggregator: "http://unused.invalid".to_owned(),
            genesis_vkey: String::new(),
        },
        limits: batch::Limits::ONE,
        anchors: stelae_cardano::config::AnchorsConfig { enabled: true },
    };
    let outcome = backfill::run(
        &node.config,
        &chain.genesis,
        &options,
        tokio_util::sync::CancellationToken::new(),
        &Observer::silent(),
    )
    .unwrap();
    assert_eq!(outcome, backfill::Outcome::UntilEpoch { sequence: 2 });

    let scratch = tempfile::tempdir().unwrap();
    let read = open_repository(&loopback.repository("cardano/test/anchors"), scratch.path());
    let snap_1 = read
        .pull_sequence(&stelae_anchors::AnchorsProfile, 1)
        .unwrap();
    let snap_2 = read
        .pull_sequence(&stelae_anchors::AnchorsProfile, 2)
        .unwrap();
    assert!(
        stelae_anchors::validate(&snap_1, &stelae_anchors::Expected::default())
            .unwrap()
            .is_valid()
    );
    assert!(
        stelae_anchors::validate(&snap_2, &stelae_anchors::Expected::default())
            .unwrap()
            .is_valid()
    );
}

#[test]
fn anchors_captures_onchain_pool_anchor_from_dolos_state() {
    use pallas::{
        crypto::hash::{Hash, Hasher},
        ledger::{
            addresses::Address,
            primitives::{conway::Certificate, PoolMetadata, RationalNumber, Set, StakeCredential},
        },
    };
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::{anchors, config::AnchorsConfig, publisher::publish_once_with};

    let anchor_hash = [0x42u8; 32];
    let anchor_url = "https://pool.example/meta.json".to_owned();
    let per_epoch = Chain::blocks_per_epoch();
    let chain = Chain::shelley(per_epoch + 1, |config| {
        let operator: Hash<28> = Hasher::<224>::hash(&[0x10u8, 0x11]);
        let address = Address::from_bech32(&config.address).unwrap();
        let (credential, _) =
            dolos_cardano::pallas_extras::address_as_stake_cred(&address).unwrap();
        let StakeCredential::AddrKeyhash(owner) = credential else {
            panic!("synthetic address uses a key credential");
        };
        let mut reward_account = vec![0xe0];
        reward_account.extend_from_slice(owner.as_ref());
        let mut certs = vec![Vec::new(); per_epoch + 1];
        certs[0] = vec![vec![
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(owner)),
            Certificate::PoolRegistration {
                operator,
                vrf_keyhash: Hash::new([8; 32]),
                pledge: 0,
                cost: 0,
                margin: RationalNumber {
                    numerator: 0,
                    denominator: 1,
                },
                reward_account: reward_account.into(),
                pool_owners: Set::from(vec![owner]),
                relays: Vec::new(),
                pool_metadata: Some(PoolMetadata {
                    url: anchor_url.clone(),
                    hash: anchor_hash.to_vec().into(),
                }),
            },
        ]];
        config.extra_certs_by_block = certs;
    });

    let node = chain.node();
    let mut session =
        dolos::engine::BulkReplaySession::open(&node.config, chain.genesis.clone(), None).unwrap();
    session.import_blocks(chain.blocks.clone()).unwrap();
    session.finish().unwrap();

    // Direct capture reads the on-chain pool anchor via
    // SnapshotSource::active_anchors.
    let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
    let captured = anchors::capture(
        &ws.snapshot(),
        &node.config.storage.path,
        chain.genesis.network_magic(),
        1,
    )
    .unwrap();
    ws.finish().unwrap();
    assert!(captured.pools.contains_key(&anchor_hash), "{captured:?}");
    assert!(captured.pools[&anchor_hash].contains(&anchor_url));

    // Publishing with anchors enabled produces an epoch-1 snapshot expecting that
    // pool anchor.
    let root = node.path().join("root");
    publish_once_with(
        &node.config,
        &AnchorsConfig { enabled: true },
        &chain.genesis,
        Selection::default(),
        Destination::Directory {
            path: root.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();

    let dir = SnapshotDir::open(root.join(anchors::ANCHORS_REPOSITORY)).unwrap();
    let snap = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    let mut expected = Expected::default();
    expected.pools.insert(anchor_hash);
    let report = validate(&snap, &expected).unwrap();
    assert!(report.is_valid(), "{report:?}");
    assert_eq!(report.coverage.pools.expected, 1);
    assert_eq!(report.coverage.pools.present, 0);
}
