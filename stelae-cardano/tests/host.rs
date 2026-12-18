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
        &(),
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
        &(),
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
        &(),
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
    let error = backfill::run(
        &config,
        &genesis,
        &options,
        cancel,
        &(),
        &Observer::silent(),
    )
    .unwrap_err();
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
        &(),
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
    let enabled = stelae_cardano::config::AnchorsConfig {
        enabled: true,
        backfill_required: false,
        ..Default::default()
    };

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
        anchors: stelae_cardano::config::AnchorsConfig {
            enabled: true,
            backfill_required: false,
            ..Default::default()
        },
    };
    #[derive(Default)]
    struct Seen {
        published: std::cell::RefCell<Vec<stelae_cardano::anchors::SequenceReport>>,
        failed: std::cell::RefCell<Vec<(u64, String)>>,
    }
    impl backfill::Replay for Seen {
        fn anchors_published(&self, report: &stelae_cardano::anchors::SequenceReport) {
            self.published.borrow_mut().push(*report);
        }
        fn anchors_failed(&self, failures: u64, error: &str) {
            self.failed.borrow_mut().push((failures, error.to_owned()));
        }
    }

    let seen = Seen::default();
    let outcome = backfill::run(
        &node.config,
        &chain.genesis,
        &options,
        tokio_util::sync::CancellationToken::new(),
        &seen,
        &Observer::silent(),
    )
    .unwrap();
    assert_eq!(outcome, backfill::Outcome::UntilEpoch { sequence: 2 });
    let published_seqs: Vec<u64> = seen.published.borrow().iter().map(|r| r.sequence).collect();
    assert_eq!(published_seqs, vec![1, 2]);
    assert!(seen.failed.borrow().is_empty());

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

    let _ = rustls::crypto::ring::default_provider().install_default();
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
        &AnchorsConfig {
            enabled: true,
            backfill_required: false,
            ..Default::default()
        },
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

#[test]
fn anchors_carries_bodies_forward_inside_one_drain() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, publish_pending, write_captured_set, Action, AnchorsRepo, CapturedSet,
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
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([
            (hash_a, BTreeSet::from(["https://a.invalid".to_owned()])),
            (hash_b, BTreeSet::from(["https://b.invalid".to_owned()])),
            (hash_c, BTreeSet::from(["https://c.invalid".to_owned()])),
        ]),
        dreps: BTreeMap::from([(hash_drep, BTreeSet::from(["https://d.invalid".to_owned()]))]),
        proposals: BTreeMap::new(),
    };
    // Pool B departs in epoch 3; pool A and drep remain.
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([
            (hash_a, BTreeSet::from(["https://a.invalid".to_owned()])),
            (hash_c, BTreeSet::from(["https://c.invalid".to_owned()])),
        ]),
        dreps: BTreeMap::from([(hash_drep, BTreeSet::from(["https://d.invalid".to_owned()]))]),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();
    write_captured_set(&captured_path(&work, 2), &set_2).unwrap();
    write_captured_set(&captured_path(&work, 3), &set_3).unwrap();

    // Drain all three captured sets in a single call, supplying bodies only for
    // sequence 1 so sequences 2 and 3 must carry them forward in memory.
    let report = publish_pending(&repo, &work, &mut |set, _| {
        let mut bodies = Bodies::default();
        if set.sequence == 1 {
            bodies.insert(Kind::Pool, hash_a, body_a.clone());
            bodies.insert(Kind::Pool, hash_b, body_b.clone());
            bodies.insert(Kind::Drep, hash_drep, body_drep.clone());
        }
        Ok(bodies)
    })
    .unwrap();

    assert_eq!(report.sequences.len(), 3);
    assert_eq!(report.sequences[0].action, Action::Published);
    assert_eq!(report.sequences[0].pools.carried_over, 0);
    assert_eq!(report.sequences[0].pools.present, 2);

    assert_eq!(report.sequences[1].sequence, 2);
    assert_eq!(report.sequences[1].pools.expected, 3);
    assert_eq!(report.sequences[1].pools.present, 2);
    assert_eq!(report.sequences[1].pools.carried_over, 2);
    assert_eq!(report.sequences[1].dreps.present, 1);
    assert_eq!(report.sequences[1].dreps.carried_over, 1);

    assert_eq!(report.sequences[2].sequence, 3);
    assert_eq!(report.sequences[2].pools.expected, 2);
    assert_eq!(report.sequences[2].pools.present, 1);
    assert_eq!(report.sequences[2].pools.carried_over, 1);
    assert_eq!(report.sequences[2].dreps.present, 1);
    assert_eq!(report.sequences[2].dreps.carried_over, 1);

    let dir = SnapshotDir::open(&repo_dir).unwrap();
    let snap_1 = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    let snap_3 = dir.pull_sequence(&AnchorsProfile, 3).unwrap();
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());
    assert!(validate(&snap_3, &set_3.expected()).unwrap().is_valid());

    let bodies_2 = bodies_of(&snap_2).unwrap();
    assert_eq!(bodies_2.get(Kind::Pool, &hash_a), Some(body_a.as_slice()));
    assert_eq!(bodies_2.get(Kind::Pool, &hash_b), Some(body_b.as_slice()));
    assert_eq!(bodies_2.get(Kind::Pool, &hash_c), None);
    assert_eq!(
        bodies_2.get(Kind::Drep, &hash_drep),
        Some(body_drep.as_slice())
    );

    let bodies_3 = bodies_of(&snap_3).unwrap();
    assert_eq!(bodies_3.get(Kind::Pool, &hash_a), Some(body_a.as_slice()));
    assert_eq!(bodies_3.get(Kind::Pool, &hash_b), None);
    assert_eq!(bodies_3.get(Kind::Pool, &hash_c), None);
    assert_eq!(
        bodies_3.get(Kind::Drep, &hash_drep),
        Some(body_drep.as_slice())
    );

    let ins_1 = snap_1.read_inscription().unwrap();
    let ins_2 = snap_2.read_inscription().unwrap();
    let ins_3 = snap_3.read_inscription().unwrap();
    assert_eq!(
        ins_2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: ins_1.digest().unwrap(),
        })
    );
    assert_eq!(
        ins_3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: ins_2.digest().unwrap(),
        })
    );
}

#[test]
fn anchors_interrupted_tip_refuses_unvalidated_set_and_wrong_predecessor() {
    use std::collections::{BTreeMap, BTreeSet};
    use stelae_anchors::{body_hash, seal, Bodies, Kind};
    use stelae_cardano::anchors::{
        captured_path, no_extra_bodies, publish_pending, write_captured_set, AnchorsRepo,
        CapturedSet, Error as AnchorsError,
    };

    let _ = rustls::crypto::ring::default_provider().install_default();
    let body_a = b"pool-a-tip-check".to_vec();
    let hash_a = body_hash(&body_a);
    let body_b = b"pool-b-tip-check".to_vec();
    let hash_b = body_hash(&body_b);
    let hash_c = body_hash(b"pool-c-tip-check");

    // (a) Real epoch-2.tip left behind, then the captured set changes so the
    // tip does not validate against the captured set.
    {
        let tmp = tempfile::tempdir().unwrap();
        let work = tmp.path().join("work");
        let scratch = tmp.path().join("scratch");
        let registry_dir = tmp.path().join("registry");
        let loopback = Loopback::serve(&registry_dir).unwrap();
        let root: Repository = loopback.repository("cardano/test").parse().unwrap();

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
        let latest_1 = loopback
            .manifest("cardano/test/anchors", "latest")
            .expect("latest at epoch-1");

        // Write a real epoch-2.tip with body_a and refuse PUT epoch-2.
        let set_2 = CapturedSet {
            network_magic: 2,
            sequence: 2,
            pools: BTreeMap::from([(hash_a, BTreeSet::new()), (hash_b, BTreeSet::new())]),
            dreps: BTreeMap::new(),
            proposals: BTreeMap::new(),
        };
        write_captured_set(&captured_path(&work, 2), &set_2).unwrap();
        loopback.rule(|seen| {
            if seen.method == "PUT" && seen.path.ends_with("/anchors/manifests/epoch-2") {
                Verdict::Refuse(400)
            } else {
                Verdict::Proceed
            }
        });
        assert!(publish_pending(&repo, &work, &mut no_extra_bodies).is_err());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2.tip")
            .is_some());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());

        // Change the captured set so the real tip no longer validates.
        loopback.release();
        let changed_set_2 = CapturedSet {
            network_magic: 2,
            sequence: 2,
            pools: BTreeMap::from([(hash_b, BTreeSet::new()), (hash_c, BTreeSet::new())]),
            dreps: BTreeMap::new(),
            proposals: BTreeMap::new(),
        };
        write_captured_set(&captured_path(&work, 2), &changed_set_2).unwrap();

        let repo = AnchorsRepo::open_registry(
            &root,
            true,
            Auth::Anonymous,
            scratch.clone(),
            Default::default(),
            &Observer::silent(),
        )
        .unwrap();
        let err = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap_err();
        assert!(
            matches!(err, AnchorsError::InvalidTip { sequence: 2, .. }),
            "{err}"
        );
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());
        assert_eq!(
            loopback.manifest("cardano/test/anchors", "latest"),
            Some(latest_1)
        );
        assert!(captured_path(&work, 2).exists());
    }

    // (b) Real epoch-2.tip sealed with another predecessor.
    {
        let tmp = tempfile::tempdir().unwrap();
        let work = tmp.path().join("work");
        let scratch = tmp.path().join("scratch");
        let registry_dir = tmp.path().join("registry");
        let loopback = Loopback::serve(&registry_dir).unwrap();
        let root: Repository = loopback.repository("cardano/test").parse().unwrap();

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
        let latest_1 = loopback
            .manifest("cardano/test/anchors", "latest")
            .expect("latest at epoch-1");

        // Seal a real epoch-2.tip linked to a different predecessor while
        // refusing PUT epoch-2 so only epoch-2.tip lands.
        let set_2 = CapturedSet {
            network_magic: 2,
            sequence: 2,
            pools: BTreeMap::from([(hash_a, BTreeSet::new()), (hash_b, BTreeSet::new())]),
            dreps: BTreeMap::new(),
            proposals: BTreeMap::new(),
        };
        let wrong_prev = stelae::inscription::Link {
            sequence: 1,
            inscription_digest: Digest::compute(b"another-predecessor-inscription"),
        };
        let mut bodies = Bodies::default();
        bodies.insert(Kind::Pool, hash_a, body_a.clone());
        bodies.insert(Kind::Pool, hash_b, body_b.clone());
        loopback.rule(|seen| {
            if seen.method == "PUT" && seen.path.ends_with("/anchors/manifests/epoch-2") {
                Verdict::Refuse(400)
            } else {
                Verdict::Proceed
            }
        });
        let raw_reg = open_repository(&loopback.repository("cardano/test/anchors"), &scratch);
        assert!(seal(&raw_reg, 2, 2, Some(wrong_prev), &set_2.expected(), &bodies).is_err());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2.tip")
            .is_some());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());

        loopback.release();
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
        let err = publish_pending(&repo, &work, &mut no_extra_bodies).unwrap_err();
        assert!(
            matches!(err, AnchorsError::InvalidTip { sequence: 2, .. }),
            "{err}"
        );
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());
        assert_eq!(
            loopback.manifest("cardano/test/anchors", "latest"),
            Some(latest_1)
        );
        assert!(captured_path(&work, 2).exists());
    }
}

#[test]
fn anchors_publish_recovers_missing_cut_on_rerun_and_continues_lineage() {
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::{config::AnchorsConfig, publisher::publish_once_with};

    let _ = rustls::crypto::ring::default_provider().install_default();
    let per_epoch = Chain::blocks_per_epoch();
    let chain = Chain::shelley(3 * per_epoch + 1, |_| {});
    let node = chain.node();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let root: Repository = loopback.repository("cardano/test").parse().unwrap();
    let magic = u64::from(chain.genesis.network_magic());
    let epoch_len = chain.genesis.shelley.epoch_length.unwrap() as u64;

    // Seed blocks snapshots for epochs 1, 2 and 3.
    let scratch = tempfile::tempdir().unwrap();
    let blocks_reg = open_repository(&loopback.repository("cardano/test/blocks"), scratch.path());
    for seq in 1..=3u64 {
        let first = (seq - 1) * epoch_len;
        seal_blank_blocks(
            &blocks_reg,
            magic,
            seq,
            (seq - 1, first, first + epoch_len - 1),
        );
    }

    let dest = || Destination::Repository {
        direct_s3: None,
        repository: root.clone(),
        auth: Auth::Anonymous,
        insecure: true,
        scratch_dir: None,
        concurrency: None,
        require_new: false,
    };
    let on = AnchorsConfig {
        enabled: true,
        backfill_required: false,
        ..Default::default()
    };
    let off = AnchorsConfig {
        enabled: false,
        ..Default::default()
    };

    let advance_to = |target: u64| {
        let mut session = dolos::engine::BulkReplaySession::open(
            &node.config,
            chain.genesis.clone(),
            Some(target),
        )
        .unwrap();
        let cursor = session.committed_position().unwrap();
        let remaining: Vec<_> = match cursor {
            None => chain.blocks.clone(),
            Some(point) => chain
                .blocks
                .iter()
                .filter(|raw| {
                    pallas::ledger::traverse::MultiEraBlock::decode(raw)
                        .unwrap()
                        .slot()
                        > point.slot()
                })
                .cloned()
                .collect(),
        };
        assert!(session.import_blocks(remaining).unwrap().is_boundary());
        session.finish().unwrap();
    };

    // Cut 1 with anchors on.
    advance_to(1);
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(
        outcome,
        PublishOutcome::Repository { sequence: 1, .. }
    ));
    let summary = summary.unwrap();
    assert_eq!(summary.sequences.len(), 1);
    assert_eq!(summary.failures, 0);

    // Cut 2 with anchors off (standing for a kill before anchors capture).
    advance_to(2);
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &off,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(
        outcome,
        PublishOutcome::Repository { sequence: 2, .. }
    ));
    assert!(summary.is_none());
    assert!(loopback
        .manifest("cardano/test/anchors", "epoch-2")
        .is_none());

    // Rerun at cut 2 with anchors on: Next::Nothing captures cut 2 and drains.
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Nothing(_)));
    let summary = summary.unwrap();
    assert_eq!(summary.sequences.len(), 1);
    assert_eq!(summary.sequences[0].sequence, 2);
    assert_eq!(summary.failures, 0);

    // Second rerun at cut 2 is a no-op once anchors already holds epoch-2.
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Nothing(_)));
    let summary = summary.unwrap();
    assert!(summary.sequences.is_empty());
    assert_eq!(summary.failures, 0);

    // Cut 3 with anchors on.
    advance_to(3);
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(
        outcome,
        PublishOutcome::Repository { sequence: 3, .. }
    ));
    let summary = summary.unwrap();
    assert_eq!(summary.sequences.len(), 1);
    assert_eq!(summary.sequences[0].sequence, 3);
    assert_eq!(summary.failures, 0);

    let read = open_repository(&loopback.repository("cardano/test/anchors"), scratch.path());
    let mut prev = None;
    for seq in 1..=3u64 {
        let snap = read.pull_sequence(&AnchorsProfile, seq).unwrap();
        assert!(validate(&snap, &Expected::default()).unwrap().is_valid());
        let ins = snap.read_inscription().unwrap();
        assert_eq!(ins.sequence, seq);
        assert_eq!(ins.previous, prev);
        prev = Some(stelae::inscription::Link {
            sequence: seq,
            inscription_digest: ins.digest().unwrap(),
        });
    }
    assert_eq!(
        read.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        3
    );
}

#[test]
fn anchors_restored_node_captures_held_cut_and_backfills_linked_lineage() {
    use pallas::{
        crypto::hash::{Hash, Hasher},
        ledger::{
            addresses::Address,
            primitives::{conway::Certificate, PoolMetadata, RationalNumber, Set, StakeCredential},
        },
    };
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::config::AnchorsConfig;

    let _ = rustls::crypto::ring::default_provider().install_default();
    let anchor_hash = [0x77u8; 32];
    let anchor_url = "https://restored-pool.example/meta.json".to_owned();
    let per_epoch = Chain::blocks_per_epoch();
    let chain = Chain::shelley(3 * per_epoch + 1, |config| {
        let operator: Hash<28> = Hasher::<224>::hash(&[0x20u8, 0x21]);
        let address = Address::from_bech32(&config.address).unwrap();
        let (credential, _) =
            dolos_cardano::pallas_extras::address_as_stake_cred(&address).unwrap();
        let StakeCredential::AddrKeyhash(owner) = credential else {
            panic!("synthetic address uses a key credential");
        };
        let mut reward_account = vec![0xe0];
        reward_account.extend_from_slice(owner.as_ref());
        let mut certs = vec![Vec::new(); 3 * per_epoch + 1];
        certs[0] = vec![vec![
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(owner)),
            Certificate::PoolRegistration {
                operator,
                vrf_keyhash: Hash::new([9; 32]),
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

    for limits in [
        batch::Limits::ONE,
        batch::Limits {
            max_epochs: std::num::NonZeroU64::new(2).unwrap(),
            scratch: u64::MAX,
            reserve_per_epoch: 0,
        },
    ] {
        let registry = tempfile::tempdir().unwrap();
        let loopback = Loopback::serve(registry.path()).unwrap();
        let repo_url: Repository = loopback.repository("cardano/test").parse().unwrap();

        let node_1 = chain.node();
        let download_1 = chain.write_immutable(&node_1);
        let opts = |download: PathBuf, until: u64, enabled: bool| backfill::Options {
            direct_s3: None,
            repository: repo_url.clone(),
            auth: Auth::Anonymous,
            insecure: true,
            scratch_dir: None,
            concurrency: None,
            monolithic_max: None,
            download_dir: Some(download),
            window: 1,
            until_epoch: Some(until),
            skip_validation: true,
            mithril: MithrilSource {
                aggregator: "http://unused.invalid".to_owned(),
                genesis_vkey: String::new(),
            },
            limits,
            anchors: AnchorsConfig {
                enabled,
                backfill_required: false,
                ..Default::default()
            },
        };

        // Publish Dolos and anchors 1.
        assert_eq!(
            backfill::run(
                &node_1.config,
                &chain.genesis,
                &opts(download_1.clone(), 1, true),
                tokio_util::sync::CancellationToken::new(),
                &(),
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 1 }
        );
        // Publish Dolos 2 with anchors off.
        assert_eq!(
            backfill::run(
                &node_1.config,
                &chain.genesis,
                &opts(download_1, 2, false),
                tokio_util::sync::CancellationToken::new(),
                &(),
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 2 }
        );
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());

        let expected_active_2 = {
            let ws = ReplayWorkspace::open(&node_1.config, chain.genesis.clone()).unwrap();
            let active = ws.snapshot().active_anchors(2).unwrap();
            ws.finish().unwrap();
            active
        };
        assert!(expected_active_2.pools.contains_key(&anchor_hash));

        // Restore a fresh node from the registry root at cut 2.
        let node_2 = chain.node();
        let init_outcome = initialize::run(
            &node_2.config,
            &chain.genesis,
            &initialize::Options {
                source: RestoreSource::Repo(repo_url.clone()),
                point: Point::Latest,
                auth: Auth::Anonymous,
                insecure: true,
                scratch_dir: None,
                skip_space_check: false,
                resume: false,
                allow_genesis: false,
            },
            &Observer::silent(),
        )
        .unwrap();
        assert_eq!(init_outcome, initialize::Outcome::Restored { sequence: 2 });

        let restored_active_2 = {
            let ws = ReplayWorkspace::open(&node_2.config, chain.genesis.clone()).unwrap();
            let active = ws.snapshot().active_anchors(2).unwrap();
            ws.finish().unwrap();
            active
        };
        assert_eq!(restored_active_2, expected_active_2);

        // Backfill node 2 until epoch 3 with anchors enabled: cut 2 is captured
        // from the restored stores and anchors 1 to 3 are linked.
        let download_2 = chain.write_immutable(&node_2);
        assert_eq!(
            backfill::run(
                &node_2.config,
                &chain.genesis,
                &opts(download_2, 3, true),
                tokio_util::sync::CancellationToken::new(),
                &(),
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 3 }
        );

        let scratch = tempfile::tempdir().unwrap();
        let read = open_repository(&loopback.repository("cardano/test/anchors"), scratch.path());
        let mut expected = Expected::default();
        expected.pools.insert(anchor_hash);
        let mut prev = None;
        for seq in 1..=3u64 {
            let snap = read.pull_sequence(&AnchorsProfile, seq).unwrap();
            let report = validate(&snap, &expected).unwrap();
            assert!(report.is_valid(), "seq {seq}: {report:?}");
            let ins = snap.read_inscription().unwrap();
            assert_eq!(ins.sequence, seq);
            assert_eq!(ins.previous, prev);
            prev = Some(stelae::inscription::Link {
                sequence: seq,
                inscription_digest: ins.digest().unwrap(),
            });
        }
        assert_eq!(
            read.pull_latest(&AnchorsProfile)
                .unwrap()
                .read_inscription()
                .unwrap()
                .sequence,
            3
        );
    }
}

#[test]
fn anchors_directory_and_other_registry_do_not_consume_pending_sets() {
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::{
        anchors::{
            bind_repository, captured_dir, list_captured_sets, no_extra_bodies, publish_pending,
            repository_marker_path, AnchorsRepo, Error as AnchorsError,
        },
        config::AnchorsConfig,
        publisher::{anchors_repository, publish_once_with},
    };

    let _ = rustls::crypto::ring::default_provider().install_default();
    let node = Node::new();
    let (genesis, first) = node.replay_to_the_first_boundary();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let root_a: Repository = loopback.repository("cardano/repo-a").parse().unwrap();
    let root_b: Repository = loopback.repository("cardano/repo-b").parse().unwrap();
    let repo_a_name = anchors_repository(&root_a).unwrap().to_string();
    let repo_b_name = anchors_repository(&root_b).unwrap().to_string();

    // Capture sets 1 and 2 bound to repository A while the node reaches cut 2.
    {
        let ws = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        bind_repository(&node.config.storage.path, &repo_a_name).unwrap();
        stelae_cardano::anchors::capture(
            &ws.snapshot(),
            &node.config.storage.path,
            genesis.network_magic(),
            1,
        )
        .unwrap();
        ws.finish().unwrap();
    }
    node.replay_to_the_second_boundary(&genesis, &first);
    {
        let ws = ReplayWorkspace::open(&node.config, genesis.clone()).unwrap();
        bind_repository(&node.config.storage.path, &repo_a_name).unwrap();
        stelae_cardano::anchors::capture(
            &ws.snapshot(),
            &node.config.storage.path,
            genesis.network_magic(),
            2,
        )
        .unwrap();
        ws.finish().unwrap();
    }

    // Publish to a directory destination on the same storage at cut 2:
    // directory X uses its own isolated work directory, leaving A's pending
    // sets untouched.
    let dir_x = node.path().join("dir-x");
    publish_once_with(
        &node.config,
        &AnchorsConfig {
            enabled: true,
            backfill_required: false,
            ..Default::default()
        },
        &genesis,
        Selection::default(),
        Destination::Directory {
            path: dir_x.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(SnapshotDir::open(dir_x.join("anchors"))
        .unwrap()
        .pull_sequence(&AnchorsProfile, 2)
        .is_ok());

    let pending_seqs: Vec<u64> = list_captured_sets(&captured_dir(&node.config.storage.path))
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(pending_seqs, vec![1, 2]);
    assert!(repository_marker_path(&node.config.storage.path).exists());

    // Attempting to drain into another registry B is refused, naming both A
    // and B, and leaves A's pending sets intact.
    let scratch = tempfile::tempdir().unwrap();
    let repo_b = AnchorsRepo::open_registry(
        &root_b,
        true,
        Auth::Anonymous,
        scratch.path().to_path_buf(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    let err =
        publish_pending(&repo_b, &node.config.storage.path, &mut no_extra_bodies).unwrap_err();
    let msg = err.to_string();
    assert!(
        matches!(
            err,
            AnchorsError::RepositoryMismatch {
                ref recorded,
                ref target,
                ..
            } if recorded == &repo_a_name && target == &repo_b_name
        ),
        "{msg}"
    );
    assert!(
        msg.contains(&repo_a_name) && msg.contains(&repo_b_name),
        "{msg}"
    );
    assert!(loopback.manifests("cardano/repo-b/anchors").is_empty());
    assert_eq!(
        list_captured_sets(&captured_dir(&node.config.storage.path))
            .unwrap()
            .len(),
        2
    );

    // Draining into repository A publishes both 1 and 2 linked and clears the
    // pending files and marker.
    let repo_a = AnchorsRepo::open_registry(
        &root_a,
        true,
        Auth::Anonymous,
        scratch.path().to_path_buf(),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    let drained =
        publish_pending(&repo_a, &node.config.storage.path, &mut no_extra_bodies).unwrap();
    assert_eq!(drained.sequences.len(), 2);
    assert!(list_captured_sets(&captured_dir(&node.config.storage.path))
        .unwrap()
        .is_empty());
    assert!(!repository_marker_path(&node.config.storage.path).exists());

    let read = open_repository(
        &loopback.repository("cardano/repo-a/anchors"),
        scratch.path(),
    );
    let snap_1 = read.pull_sequence(&AnchorsProfile, 1).unwrap();
    let snap_2 = read.pull_sequence(&AnchorsProfile, 2).unwrap();
    assert!(validate(&snap_1, &Expected::default()).unwrap().is_valid());
    assert!(validate(&snap_2, &Expected::default()).unwrap().is_valid());
    assert_eq!(
        snap_2.read_inscription().unwrap().previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: snap_1.read_inscription().unwrap().digest().unwrap(),
        })
    );
}

fn chain_with_distinct_epoch_and_mid_epoch_anchors(
    hash_1: [u8; 32],
    hash_2: [u8; 32],
    hash_mid: [u8; 32],
) -> Chain {
    use pallas::{
        crypto::hash::{Hash, Hasher},
        ledger::{
            addresses::Address,
            primitives::{conway::Certificate, PoolMetadata, RationalNumber, Set, StakeCredential},
        },
    };

    let per_epoch = Chain::blocks_per_epoch();
    let total_blocks = 3 * per_epoch + 1;
    Chain::shelley(total_blocks, |config| {
        let address = Address::from_bech32(&config.address).unwrap();
        let (credential, _) =
            dolos_cardano::pallas_extras::address_as_stake_cred(&address).unwrap();
        let StakeCredential::AddrKeyhash(owner) = credential else {
            panic!("synthetic address uses a key credential");
        };
        let mut reward_account = vec![0xe0];
        reward_account.extend_from_slice(owner.as_ref());
        let pool_reg = |seed: [u8; 2], hash: [u8; 32], url: &str| {
            let operator: Hash<28> = Hasher::<224>::hash(&seed);
            Certificate::PoolRegistration {
                operator,
                vrf_keyhash: Hash::new([seed[0]; 32]),
                pledge: 0,
                cost: 0,
                margin: RationalNumber {
                    numerator: 0,
                    denominator: 1,
                },
                reward_account: reward_account.clone().into(),
                pool_owners: Set::from(vec![owner]),
                relays: Vec::new(),
                pool_metadata: Some(PoolMetadata {
                    url: url.to_owned(),
                    hash: hash.to_vec().into(),
                }),
            }
        };

        let mut certs = vec![Vec::new(); total_blocks];
        certs[0] = vec![vec![
            Certificate::StakeRegistration(StakeCredential::AddrKeyhash(owner)),
            pool_reg([0x31, 0x01], hash_1, "https://pool-1.example/meta.json"),
        ]];
        // Re-register the same operator (zero deposit) so epoch 2 rolls to
        // hash_2 at cut 2 while keeping pots balanced across the boundary.
        certs[per_epoch + 1] = vec![vec![pool_reg(
            [0x31, 0x01],
            hash_2,
            "https://pool-2.example/meta.json",
        )]];
        // Register a new pool past cut 2 so live pool state changes immediately
        // mid-epoch 2.
        certs[2 * per_epoch + 1] = vec![vec![pool_reg(
            [0x33, 0x03],
            hash_mid,
            "https://pool-mid.example/meta.json",
        )]];
        config.extra_certs_by_block = certs;
    })
}

fn import_blocks_into_mid_epoch(node: &Node, chain: &Chain, count: usize) {
    let mut session =
        dolos::engine::BulkReplaySession::open(&node.config, chain.genesis.clone(), None).unwrap();
    let cursor = session.committed_position().unwrap();
    let next_blocks: Vec<_> = match cursor {
        None => chain.blocks.iter().take(count).cloned().collect(),
        Some(point) => chain
            .blocks
            .iter()
            .filter(|raw| {
                pallas::ledger::traverse::MultiEraBlock::decode(raw)
                    .unwrap()
                    .slot()
                    > point.slot()
            })
            .take(count)
            .cloned()
            .collect(),
    };
    assert_eq!(next_blocks.len(), count);
    assert!(!session.import_blocks(next_blocks).unwrap().is_boundary());
    session.finish().unwrap();
}

#[test]
fn anchors_publish_refuses_held_capture_when_stores_are_past_the_cut() {
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::{
        anchors::{captured_path, repository_marker_path},
        config::AnchorsConfig,
        publisher::publish_once_with,
    };

    let _ = rustls::crypto::ring::default_provider().install_default();
    let hash_1 = [0x41u8; 32];
    let hash_2 = [0x42u8; 32];
    let hash_mid = [0x43u8; 32];
    let chain = chain_with_distinct_epoch_and_mid_epoch_anchors(hash_1, hash_2, hash_mid);
    let node = chain.node();
    let registry = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry.path()).unwrap();
    let root: Repository = loopback.repository("cardano/test").parse().unwrap();
    let magic = u64::from(chain.genesis.network_magic());
    let epoch_len = chain.genesis.shelley.epoch_length.unwrap() as u64;

    let scratch = tempfile::tempdir().unwrap();
    let blocks_reg = open_repository(&loopback.repository("cardano/test/blocks"), scratch.path());
    for seq in 1..=2u64 {
        let first = (seq - 1) * epoch_len;
        seal_blank_blocks(
            &blocks_reg,
            magic,
            seq,
            (seq - 1, first, first + epoch_len - 1),
        );
    }

    let dest = || Destination::Repository {
        direct_s3: None,
        repository: root.clone(),
        auth: Auth::Anonymous,
        insecure: true,
        scratch_dir: None,
        concurrency: None,
        require_new: false,
    };
    let on = AnchorsConfig {
        enabled: true,
        backfill_required: false,
        ..Default::default()
    };
    let off = AnchorsConfig {
        enabled: false,
        ..Default::default()
    };

    let advance_to = |target: u64| {
        let mut session = dolos::engine::BulkReplaySession::open(
            &node.config,
            chain.genesis.clone(),
            Some(target),
        )
        .unwrap();
        let cursor = session.committed_position().unwrap();
        let remaining: Vec<_> = match cursor {
            None => chain.blocks.clone(),
            Some(point) => chain
                .blocks
                .iter()
                .filter(|raw| {
                    pallas::ledger::traverse::MultiEraBlock::decode(raw)
                        .unwrap()
                        .slot()
                        > point.slot()
                })
                .cloned()
                .collect(),
        };
        assert!(session.import_blocks(remaining).unwrap().is_boundary());
        session.finish().unwrap();
    };

    // Cut 1 with anchors on.
    advance_to(1);
    let active_1 = {
        let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
        let active = ws.snapshot().active_anchors(1).unwrap();
        ws.finish().unwrap();
        active
    };
    assert!(active_1.pools.contains_key(&hash_1));
    assert!(!active_1.pools.contains_key(&hash_2));

    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(
        outcome,
        PublishOutcome::Repository { sequence: 1, .. }
    ));
    let summary = summary.unwrap();
    assert_eq!(summary.sequences.len(), 1);
    assert_eq!(summary.failures, 0);

    // Cut 2 with anchors off: Dolos holds 2, anchors latest stays at 1, and
    // captured/2.json is absent.
    advance_to(2);
    let active_2 = {
        let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
        let active = ws.snapshot().active_anchors(2).unwrap();
        ws.finish().unwrap();
        active
    };
    assert!(!active_2.pools.contains_key(&hash_1));
    assert!(active_2.pools.contains_key(&hash_2));
    assert!(!active_2.pools.contains_key(&hash_mid));
    assert_ne!(active_1, active_2);

    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &off,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(
        outcome,
        PublishOutcome::Repository { sequence: 2, .. }
    ));
    assert!(summary.is_none());
    assert!(!captured_path(&node.config.storage.path, 2).exists());
    assert!(loopback
        .manifest("cardano/test/anchors", "epoch-2")
        .is_none());

    // Advance stores one block past cut 2 into mid-epoch 2 with a distinct
    // active anchor set.
    import_blocks_into_mid_epoch(&node, &chain, 1);
    {
        let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
        {
            let snap = ws.snapshot();
            let plan = snap.plan(magic).unwrap();
            assert_eq!(plan.sequence, 2);
            assert!(matches!(
                snap.boundary(&plan),
                Err(dolos_snapshot::Error::NotABoundary { .. })
            ));
            let active_mid = snap.active_anchors(2).unwrap();
            assert!(active_mid.pools.contains_key(&hash_mid));
            assert_ne!(active_mid, active_2);
        }
        ws.finish().unwrap();
    }

    // Held-sequence recovery on Next::Nothing must not capture or publish
    // epoch-2 from mid-epoch stores.
    let (_, outcome, summary) = publish_once_with(
        &node.config,
        &on,
        &chain.genesis,
        Selection::default(),
        dest(),
        false,
        &Observer::silent(),
    )
    .unwrap();
    assert!(matches!(outcome, PublishOutcome::Nothing(_)));
    let summary = summary.unwrap();
    assert!(summary.sequences.is_empty());
    assert_eq!(summary.failures, 0);
    assert!(!captured_path(&node.config.storage.path, 2).exists());
    assert!(!repository_marker_path(&node.config.storage.path).exists());
    assert!(loopback
        .manifest("cardano/test/anchors", "epoch-2")
        .is_none());

    let read = open_repository(&loopback.repository("cardano/test/anchors"), scratch.path());
    let latest = read.pull_latest(&AnchorsProfile).unwrap();
    assert_eq!(latest.read_inscription().unwrap().sequence, 1);
    let mut expected_1 = Expected::default();
    expected_1.pools.insert(hash_1);
    assert!(validate(&latest, &expected_1).unwrap().is_valid());
}

#[test]
fn anchors_backfill_refuses_held_capture_when_stores_are_past_the_cut() {
    use std::cell::RefCell;
    use stelae_anchors::{validate, AnchorsProfile, Expected};
    use stelae_cardano::{anchors::captured_path, config::AnchorsConfig};

    #[derive(Default)]
    struct Tracker {
        published: RefCell<Vec<u64>>,
        failed: RefCell<Vec<(u64, String)>>,
    }

    impl backfill::Replay for Tracker {
        fn anchors_published(&self, report: &stelae_cardano::anchors::SequenceReport) {
            self.published.borrow_mut().push(report.sequence);
        }

        fn anchors_failed(&self, failures: u64, error: &str) {
            self.failed.borrow_mut().push((failures, error.to_owned()));
        }
    }

    let _ = rustls::crypto::ring::default_provider().install_default();
    let hash_1 = [0x51u8; 32];
    let hash_2 = [0x52u8; 32];
    let hash_mid = [0x53u8; 32];
    let chain = chain_with_distinct_epoch_and_mid_epoch_anchors(hash_1, hash_2, hash_mid);
    let magic = u64::from(chain.genesis.network_magic());

    for limits in [
        batch::Limits::ONE,
        batch::Limits {
            max_epochs: std::num::NonZeroU64::new(2).unwrap(),
            scratch: u64::MAX,
            reserve_per_epoch: 0,
        },
    ] {
        let registry = tempfile::tempdir().unwrap();
        let loopback = Loopback::serve(registry.path()).unwrap();
        let repo_url: Repository = loopback.repository("cardano/test").parse().unwrap();

        let node = chain.node();
        let download = chain.write_immutable(&node);
        let opts = |until: u64, enabled: bool| backfill::Options {
            direct_s3: None,
            repository: repo_url.clone(),
            auth: Auth::Anonymous,
            insecure: true,
            scratch_dir: None,
            concurrency: None,
            monolithic_max: None,
            download_dir: Some(download.clone()),
            window: 1,
            until_epoch: Some(until),
            skip_validation: true,
            mithril: MithrilSource {
                aggregator: "http://unused.invalid".to_owned(),
                genesis_vkey: String::new(),
            },
            limits,
            anchors: AnchorsConfig {
                enabled,
                backfill_required: false,
                ..Default::default()
            },
        };

        // Publish Dolos and anchors 1.
        assert_eq!(
            backfill::run(
                &node.config,
                &chain.genesis,
                &opts(1, true),
                tokio_util::sync::CancellationToken::new(),
                &(),
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 1 }
        );
        // Publish Dolos 2 with anchors off.
        assert_eq!(
            backfill::run(
                &node.config,
                &chain.genesis,
                &opts(2, false),
                tokio_util::sync::CancellationToken::new(),
                &(),
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 2 }
        );
        assert!(!captured_path(&node.config.storage.path, 2).exists());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());

        let active_2 = {
            let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
            let active = ws.snapshot().active_anchors(2).unwrap();
            ws.finish().unwrap();
            active
        };
        assert!(active_2.pools.contains_key(&hash_2));
        assert!(!active_2.pools.contains_key(&hash_mid));

        // Advance stores one block past cut 2 so they sit mid-epoch 2 with a
        // distinct active anchor set.
        import_blocks_into_mid_epoch(&node, &chain, 1);
        {
            let ws = ReplayWorkspace::open(&node.config, chain.genesis.clone()).unwrap();
            {
                let snap = ws.snapshot();
                let plan = snap.plan(magic).unwrap();
                assert_eq!(plan.sequence, 2);
                assert!(matches!(
                    snap.boundary(&plan),
                    Err(dolos_snapshot::Error::NotABoundary { .. })
                ));
                let active_mid = snap.active_anchors(2).unwrap();
                assert!(active_mid.pools.contains_key(&hash_mid));
                assert_ne!(active_mid, active_2);
            }
            ws.finish().unwrap();
        }

        // Held-sequence backfill recovery with anchors enabled must refuse to
        // capture or publish epoch-2 from mid-epoch stores.
        let tracker = Tracker::default();
        assert_eq!(
            backfill::run(
                &node.config,
                &chain.genesis,
                &opts(2, true),
                tokio_util::sync::CancellationToken::new(),
                &tracker,
                &Observer::silent(),
            )
            .unwrap(),
            backfill::Outcome::UntilEpoch { sequence: 2 }
        );
        assert!(tracker.published.borrow().is_empty());
        assert!(tracker.failed.borrow().is_empty());
        assert!(!captured_path(&node.config.storage.path, 2).exists());
        assert!(loopback
            .manifest("cardano/test/anchors", "epoch-2")
            .is_none());

        let scratch = tempfile::tempdir().unwrap();
        let read = open_repository(&loopback.repository("cardano/test/anchors"), scratch.path());
        let latest = read.pull_latest(&AnchorsProfile).unwrap();
        assert_eq!(latest.read_inscription().unwrap().sequence, 1);
        let mut expected_1 = Expected::default();
        expected_1.pools.insert(hash_1);
        assert!(validate(&latest, &expected_1).unwrap().is_valid());
    }
}

struct LocalAnchorFixture {
    addr: std::net::SocketAddr,
    hits: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    shutdown: tokio_util::sync::CancellationToken,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl LocalAnchorFixture {
    fn start<F, Fut>(handler: F) -> Self
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Vec<u8>> + Send + 'static,
    {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let _ = rustls::crypto::ring::default_provider().install_default();
        let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = std_listener.local_addr().unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let hits: Arc<Mutex<std::collections::HashMap<String, usize>>> =
            Arc::new(Mutex::new(std::collections::HashMap::new()));
        let hits_bg = hits.clone();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let stop = shutdown.clone();
        let handler = Arc::new(handler);

        let handle = std::thread::spawn(move || {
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
                                let req = String::from_utf8_lossy(&buf[..n]);
                                let path = req
                                    .lines()
                                    .next()
                                    .and_then(|l| l.split_whitespace().nth(1))
                                    .unwrap_or("/")
                                    .to_owned();
                                *hits.lock().unwrap().entry(path.clone()).or_insert(0) += 1;
                                let resp = handler(path).await;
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

impl Drop for LocalAnchorFixture {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn fixture_http(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

#[test]
fn anchors_publish_fetches_from_fixture_reports_causes_and_carries_forward() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        time::Duration,
    };
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::{
        anchors::{
            captured_path,
            fetch::{Fetcher, MAX_POOL_BODY_BYTES},
            publish_pending_fetching, write_captured_set, AnchorsRepo, CapturedSet, RunSummary,
        },
        config::AnchorsFetchConfig,
    };

    let good_pool = br#"{"name":"good-pool"}"#.to_vec();
    let good_pool_hash = body_hash(&good_pool);
    let second_pool = br#"{"name":"second-pool"}"#.to_vec();
    let second_pool_hash = body_hash(&second_pool);
    let wrong_pool_hash = body_hash(b"expected-different");
    let over_pool = vec![b'x'; MAX_POOL_BODY_BYTES + 1];
    let over_pool_hash = body_hash(&over_pool);
    let loop_pool_hash = body_hash(b"redirect-loop");
    let slow_pool_hash = body_hash(b"slow-host");
    let refused_pool_hash = body_hash(b"refused-scheme");
    let good_drep = br#"{"name":"good-drep"}"#.to_vec();
    let good_drep_hash = body_hash(&good_drep);

    let gp = good_pool.clone();
    let sp = second_pool.clone();
    let op = over_pool.clone();
    let gd = good_drep.clone();

    let fixture = LocalAnchorFixture::start(move |path| {
        let gp = gp.clone();
        let sp = sp.clone();
        let op = op.clone();
        let gd = gd.clone();
        async move {
            match path.as_str() {
                "/good-pool" => fixture_http("200 OK", "", &gp),
                "/wrong-pool" => fixture_http("200 OK", "", b"wrong-bytes"),
                "/a-fail-first" => fixture_http("500 Internal Server Error", "", b"boom"),
                "/b-second-ok" => fixture_http("200 OK", "", &sp),
                "/oversize" => fixture_http("200 OK", "", &op),
                "/loop-a" => fixture_http("302 Found", "Location: /loop-b\r\n", b""),
                "/loop-b" => fixture_http("302 Found", "Location: /loop-a\r\n", b""),
                "/slow" => {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    fixture_http("200 OK", "", b"slow-host")
                }
                "/ipfs/QmFixtureDrep" => fixture_http("200 OK", "", &gd),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let repo_dir = tmp.path().join("anchors");
    let repo = AnchorsRepo::open_directory(&repo_dir).unwrap();

    let make_set = |sequence: u64| CapturedSet {
        network_magic: 2,
        sequence,
        pools: BTreeMap::from([
            (good_pool_hash, BTreeSet::from([fixture.url("/good-pool")])),
            (
                wrong_pool_hash,
                BTreeSet::from([fixture.url("/wrong-pool")]),
            ),
            (
                second_pool_hash,
                BTreeSet::from([fixture.url("/a-fail-first"), fixture.url("/b-second-ok")]),
            ),
            (over_pool_hash, BTreeSet::from([fixture.url("/oversize")])),
            (loop_pool_hash, BTreeSet::from([fixture.url("/loop-a")])),
            (slow_pool_hash, BTreeSet::from([fixture.url("/slow")])),
            (
                refused_pool_hash,
                BTreeSet::from(["file:///etc/passwd".to_owned()]),
            ),
        ]),
        dreps: BTreeMap::from([(
            good_drep_hash,
            BTreeSet::from(["ipfs://QmFixtureDrep".to_owned()]),
        )]),
        proposals: BTreeMap::new(),
    };

    let fetch_cfg = AnchorsFetchConfig {
        gateways: vec![fixture.url("")],
        ..Default::default()
    };

    // Publish epoch-1 against the fixture.
    let set_1 = make_set(1);
    write_captured_set(&captured_path(&work, 1), &set_1).unwrap();
    let fetcher_1 = Fetcher::new(fetch_cfg.clone())
        .allow_private_addresses()
        .with_request_timeout(Duration::from_millis(150));
    let report_1 = publish_pending_fetching(&repo, &work, &fetcher_1).unwrap();
    assert_eq!(report_1.sequences.len(), 1);
    let seq_1 = report_1.sequences[0];
    assert_eq!(seq_1.pools.expected, 7);
    assert_eq!(seq_1.pools.present, 2);
    assert_eq!(seq_1.pools.carried_over, 0);
    assert_eq!(seq_1.dreps.expected, 1);
    assert_eq!(seq_1.dreps.present, 1);
    assert_eq!(seq_1.fetch.fetched, 3);
    assert_eq!(seq_1.fetch.failures.hash_mismatch, 1);
    assert_eq!(seq_1.fetch.failures.http_status, 1);
    assert_eq!(seq_1.fetch.failures.size, 1);
    assert_eq!(seq_1.fetch.failures.connection, 2);
    assert_eq!(seq_1.fetch.failures.refused_address, 1);

    let mut summary = RunSummary::default();
    summary.record_published(seq_1);
    let line = summary.summary_line();
    assert!(line.contains("connection=2"), "{line}");
    assert!(line.contains("http_status=1"), "{line}");
    assert!(line.contains("hash_mismatch=1"), "{line}");
    assert!(line.contains("size=1"), "{line}");
    assert!(line.contains("refused_address=1"), "{line}");

    let dir = SnapshotDir::open(&repo_dir).unwrap();
    let snap_1 = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    let validated_1 = validate(&snap_1, &set_1.expected()).unwrap();
    assert!(validated_1.is_valid(), "{validated_1:?}");
    let held_1 = bodies_of(&snap_1).unwrap();
    assert_eq!(
        held_1.get(Kind::Pool, &good_pool_hash),
        Some(good_pool.as_slice())
    );
    assert_eq!(
        held_1.get(Kind::Pool, &second_pool_hash),
        Some(second_pool.as_slice())
    );
    assert_eq!(
        held_1.get(Kind::Drep, &good_drep_hash),
        Some(good_drep.as_slice())
    );
    assert_eq!(held_1.len(), 3);

    // Next publish (new Fetcher): good bodies are carried forward without
    // asking the fixture for their URLs again, while failed URLs are retried.
    let set_2 = make_set(2);
    write_captured_set(&captured_path(&work, 2), &set_2).unwrap();
    let fetcher_2 = Fetcher::new(fetch_cfg)
        .allow_private_addresses()
        .with_request_timeout(Duration::from_millis(150));
    let report_2 = publish_pending_fetching(&repo, &work, &fetcher_2).unwrap();
    assert_eq!(report_2.sequences.len(), 1);
    let seq_2 = report_2.sequences[0];
    assert_eq!(seq_2.pools.present, 2);
    assert_eq!(seq_2.pools.carried_over, 2);
    assert_eq!(seq_2.dreps.present, 1);
    assert_eq!(seq_2.dreps.carried_over, 1);
    assert_eq!(seq_2.fetch.fetched, 0);

    // Good URLs were NEVER asked a second time.
    assert_eq!(fixture.hit_count("/good-pool"), 1);
    assert_eq!(fixture.hit_count("/a-fail-first"), 1);
    assert_eq!(fixture.hit_count("/b-second-ok"), 1);
    assert_eq!(fixture.hit_count("/ipfs/QmFixtureDrep"), 1);
    // Previously failed URLs were retried in the new run.
    assert_eq!(fixture.hit_count("/wrong-pool"), 2);
    assert_eq!(fixture.hit_count("/oversize"), 2);
}

#[test]
fn anchors_publish_multi_sequence_run_asks_each_failing_url_once_and_honors_deadline() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };
    use stelae_anchors::{body_hash, validate, AnchorsProfile};
    use stelae_cardano::{
        anchors::{
            captured_path, fetch::Fetcher, publish_pending_fetching, write_captured_set,
            AnchorsRepo, CapturedSet,
        },
        config::AnchorsFetchConfig,
    };

    // Part 1: Multi-sequence drain in one run asks a failing URL only once.
    let fixture = LocalAnchorFixture::start(|path| async move {
        match path.as_str() {
            "/dead" => fixture_http("404 Not Found", "", b"gone"),
            _ => fixture_http("404 Not Found", "", b""),
        }
    });
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work-multi");
    let repo = AnchorsRepo::open_directory(tmp.path().join("anchors-multi")).unwrap();
    let dead_hash = [0xaa; 32];
    for seq in [1u64, 2] {
        write_captured_set(
            &captured_path(&work, seq),
            &CapturedSet {
                network_magic: 2,
                sequence: seq,
                pools: BTreeMap::from([(dead_hash, BTreeSet::from([fixture.url("/dead")]))]),
                dreps: BTreeMap::new(),
                proposals: BTreeMap::new(),
            },
        )
        .unwrap();
    }
    let fetcher = Fetcher::new(AnchorsFetchConfig::default()).allow_private_addresses();
    let report = publish_pending_fetching(&repo, &work, &fetcher).unwrap();
    assert_eq!(report.sequences.len(), 2);
    assert_eq!(fixture.hit_count("/dead"), 1);

    // Part 2: Deadline passing still publishes the sequence with the files
    // held, and the next run fetches what remained.
    let fast_body = b"fast-body".to_vec();
    let fast_hash = body_hash(&fast_body);
    let slow_body = b"slow-body".to_vec();
    let slow_hash = body_hash(&slow_body);
    let slow_mode = Arc::new(AtomicBool::new(true));
    let slow_mode_bg = slow_mode.clone();
    let fb = fast_body.clone();
    let sb = slow_body.clone();

    let deadline_fixture = LocalAnchorFixture::start(move |path| {
        let slow_mode = slow_mode_bg.clone();
        let fb = fb.clone();
        let sb = sb.clone();
        async move {
            match path.as_str() {
                "/fast" => fixture_http("200 OK", "", &fb),
                "/slow" => {
                    if slow_mode.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                    fixture_http("200 OK", "", &sb)
                }
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let work_dl = tmp.path().join("work-dl");
    let repo_dl_dir = tmp.path().join("anchors-dl");
    let repo_dl = AnchorsRepo::open_directory(&repo_dl_dir).unwrap();
    let set = |sequence: u64| CapturedSet {
        network_magic: 2,
        sequence,
        pools: BTreeMap::from([
            (fast_hash, BTreeSet::from([deadline_fixture.url("/fast")])),
            (slow_hash, BTreeSet::from([deadline_fixture.url("/slow")])),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };

    let set_1 = set(1);
    write_captured_set(&captured_path(&work_dl, 1), &set_1).unwrap();
    let short_fetcher = Fetcher::new(AnchorsFetchConfig::default())
        .allow_private_addresses()
        .with_deadline(Duration::from_millis(200));
    let r1 = publish_pending_fetching(&repo_dl, &work_dl, &short_fetcher).unwrap();
    assert_eq!(r1.sequences.len(), 1);
    assert!(r1.sequences[0].fetch.deadline_reached);
    assert_eq!(r1.sequences[0].pools.expected, 2);
    assert_eq!(r1.sequences[0].pools.present, 1);

    let dir = SnapshotDir::open(&repo_dl_dir).unwrap();
    assert!(validate(
        &dir.pull_sequence(&AnchorsProfile, 1).unwrap(),
        &set_1.expected()
    )
    .unwrap()
    .is_valid());

    // Next epoch's run fetches the remaining file while carrying over `/fast`.
    slow_mode.store(false, Ordering::SeqCst);
    let set_2 = set(2);
    write_captured_set(&captured_path(&work_dl, 2), &set_2).unwrap();
    let next_fetcher = Fetcher::new(AnchorsFetchConfig::default()).allow_private_addresses();
    let r2 = publish_pending_fetching(&repo_dl, &work_dl, &next_fetcher).unwrap();
    assert_eq!(r2.sequences.len(), 1);
    assert!(!r2.sequences[0].fetch.deadline_reached);
    assert_eq!(r2.sequences[0].pools.expected, 2);
    assert_eq!(r2.sequences[0].pools.present, 2);
    assert_eq!(r2.sequences[0].pools.carried_over, 1);
    assert_eq!(r2.sequences[0].fetch.fetched, 1);
    assert_eq!(deadline_fixture.hit_count("/fast"), 1);
}

#[test]
fn anchors_publish_once_with_enforces_public_addresses_and_fetches_on_chain_url() {
    use pallas::{
        crypto::hash::{Hash, Hasher},
        ledger::{
            addresses::Address,
            primitives::{conway::Certificate, PoolMetadata, RationalNumber, Set, StakeCredential},
        },
    };
    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Expected, Kind};
    use stelae_cardano::{
        anchors::{self, fetch::Fetcher},
        config::AnchorsConfig,
        publisher::{publish_once_with, publish_once_with_fetcher},
    };

    let _ = rustls::crypto::ring::default_provider().install_default();

    let build_shelley_pool = |hash: [u8; 32], url: String| {
        let per_epoch = Chain::blocks_per_epoch();
        Chain::shelley(per_epoch + 1, move |config| {
            let operator: Hash<28> = Hasher::<224>::hash(&[0x21u8, 0x22]);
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
                    vrf_keyhash: Hash::new([9; 32]),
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
                        url: url.clone(),
                        hash: hash.to_vec().into(),
                    }),
                },
            ]];
            config.extra_certs_by_block = certs;
        })
    };

    let body = br#"{"name":"on-chain-pool"}"#.to_vec();
    let hash = body_hash(&body);

    // Part A: Production publish_once_with keeps the public-address check in
    // place, refusing a loopback on-chain URL without connecting.
    let forbidden = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    forbidden.set_nonblocking(true).unwrap();
    let private_url = format!("http://{}/meta.json", forbidden.local_addr().unwrap());
    let chain_private = build_shelley_pool(hash, private_url);
    let node_private = chain_private.node();
    let mut session = dolos::engine::BulkReplaySession::open(
        &node_private.config,
        chain_private.genesis.clone(),
        None,
    )
    .unwrap();
    session.import_blocks(chain_private.blocks.clone()).unwrap();
    session.finish().unwrap();

    let root_private = node_private.path().join("root-private");
    let (_, _, summary_private) = publish_once_with(
        &node_private.config,
        &AnchorsConfig {
            enabled: true,
            backfill_required: false,
            ..Default::default()
        },
        &chain_private.genesis,
        Selection::default(),
        Destination::Directory {
            path: root_private.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();
    let summary_private = summary_private.unwrap();
    assert_eq!(summary_private.sequences.len(), 1);
    assert_eq!(summary_private.sequences[0].pools.expected, 1);
    assert_eq!(summary_private.sequences[0].pools.present, 0);
    assert_eq!(
        summary_private.sequences[0].fetch.failures.refused_address,
        1
    );
    assert_eq!(
        forbidden.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );

    // Part B: With the test-only address hook opened for the local fixture,
    // publishing fetches the on-chain URL and raises `present` to 1.
    let body_bg = body.clone();
    let fixture = LocalAnchorFixture::start(move |path| {
        let body = body_bg.clone();
        async move {
            match path.as_str() {
                "/meta.json" => fixture_http("200 OK", "", &body),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });
    let chain_live = build_shelley_pool(hash, fixture.url("/meta.json"));
    let node_live = chain_live.node();
    let mut session =
        dolos::engine::BulkReplaySession::open(&node_live.config, chain_live.genesis.clone(), None)
            .unwrap();
    session.import_blocks(chain_live.blocks.clone()).unwrap();
    session.finish().unwrap();

    let root_live = node_live.path().join("root-live");
    let fetcher = Fetcher::new(Default::default()).allow_private_addresses();
    let (_, _, summary_live) = publish_once_with_fetcher(
        &node_live.config,
        true,
        &fetcher,
        &chain_live.genesis,
        Selection::default(),
        Destination::Directory {
            path: root_live.clone(),
            scratch_dir: None,
        },
        false,
        &Observer::silent(),
    )
    .unwrap();
    let summary_live = summary_live.unwrap();
    assert_eq!(summary_live.sequences.len(), 1);
    assert_eq!(summary_live.sequences[0].pools.expected, 1);
    assert_eq!(summary_live.sequences[0].pools.present, 1);
    assert_eq!(summary_live.sequences[0].fetch.fetched, 1);
    assert!(summary_live.sequences[0].fetch.failures.is_empty());

    let dir = SnapshotDir::open(root_live.join(anchors::ANCHORS_REPOSITORY)).unwrap();
    let snap = dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    let mut expected = Expected::default();
    expected.pools.insert(hash);
    assert!(validate(&snap, &expected).unwrap().is_valid());
    let held = bodies_of(&snap).unwrap();
    assert_eq!(held.get(Kind::Pool, &hash), Some(body.as_slice()));
}

#[test]
fn anchors_backfill_seeds_from_first_non_empty_with_recovered_reappearing_and_missing() {
    use std::collections::{BTreeMap, BTreeSet};

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::anchors::{
        self,
        backfill::{self as anchors_backfill, Options as BackfillOptions, RecoveredReport},
        captured_path,
        fetch::Fetcher,
        write_captured_set, AnchorsRepo, CapturedSet, KindReport,
    };
    use tokio_util::sync::CancellationToken;

    let body_reappear = br#"{"name":"reappearing-pool"}"#.to_vec();
    let h_reappear = body_hash(&body_reappear);
    let body_recovered = br#"{"name":"recovered-pool"}"#.to_vec();
    let h_recovered = body_hash(&body_recovered);
    let body_prop = br#"{"title":"proposal-1"}"#.to_vec();
    let h_prop = body_hash(&body_prop);
    let h_missing = body_hash(b"never-served");
    let body_unexpected = br#"{"name":"not-expected-anywhere"}"#.to_vec();
    let h_unexpected = body_hash(&body_unexpected);

    let r_body = body_reappear.clone();
    let p_body = body_prop.clone();
    let fixture = LocalAnchorFixture::start(move |path| {
        let r_body = r_body.clone();
        let p_body = p_body.clone();
        async move {
            match path.as_str() {
                "/reappear" => fixture_http("200 OK", "", &r_body),
                "/prop" => fixture_http("200 OK", "", &p_body),
                "/recovered-url" => fixture_http("200 OK", "", b"should-never-be-called"),
                "/missing" => fixture_http("404 Not Found", "", b""),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets_dir = root.path().join("sets");
    let recovered_dir = root.path().join("recovered");
    let anchors_dir = root.path().join("anchors");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&recovered_dir).unwrap();

    // Recovered files: one valid expected, one hash mismatch, one unexpected.
    std::fs::write(
        recovered_dir.join(hex::encode(h_recovered)),
        &body_recovered,
    )
    .unwrap();
    std::fs::write(
        recovered_dir.join(hex::encode(h_missing)),
        b"wrong-content-for-hash",
    )
    .unwrap();
    std::fs::write(
        recovered_dir.join(hex::encode(h_unexpected)),
        &body_unexpected,
    )
    .unwrap();

    let empty_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([
            (h_reappear, BTreeSet::from([fixture.url("/reappear")])),
            (h_recovered, BTreeSet::from([fixture.url("/recovered-url")])),
        ]),
        dreps: BTreeMap::from([(h_missing, BTreeSet::from([fixture.url("/missing")]))]),
        proposals: BTreeMap::new(),
    };
    // Sequence 3 drops h_reappear; h_recovered stays, h_prop enters.
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h_recovered, BTreeSet::from([fixture.url("/recovered-url")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::from([(h_prop, BTreeSet::from([fixture.url("/prop")]))]),
    };
    // Sequence 4 brings h_reappear back alongside h_recovered, h_prop and
    // h_missing.
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([
            (h_reappear, BTreeSet::from([fixture.url("/reappear")])),
            (h_recovered, BTreeSet::from([fixture.url("/recovered-url")])),
        ]),
        dreps: BTreeMap::from([(h_missing, BTreeSet::from([fixture.url("/missing")]))]),
        proposals: BTreeMap::from([(h_prop, BTreeSet::from([fixture.url("/prop")]))]),
    };
    // Sequence 5 is the live publisher's oldest captured set E (must not be
    // published).
    let set_5 = CapturedSet {
        network_magic: 2,
        sequence: 5,
        pools: BTreeMap::from([(h_reappear, BTreeSet::from([fixture.url("/reappear")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::from([(h_prop, BTreeSet::from([fixture.url("/prop")]))]),
    };
    let set_6 = CapturedSet {
        network_magic: 2,
        sequence: 6,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };

    for set in [&empty_1, &set_2, &set_3, &set_4, &set_5, &set_6] {
        write_captured_set(&sets_dir.join(format!("{}.json", set.sequence)), set).unwrap();
    }
    write_captured_set(&captured_path(&work, 5), &set_5).unwrap();

    let repo = AnchorsRepo::open_directory(&anchors_dir).unwrap();
    let report = anchors_backfill::run(
        &repo,
        BackfillOptions {
            sets_dir,
            recovered_dir: Some(recovered_dir),
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();

    assert_eq!(report.first_sequence, 2);
    assert_eq!(report.last_sequence, 4);
    assert_eq!(report.sequences_written, 3);
    assert_eq!(report.sequences_resumed, 0);
    assert_eq!(
        report.recovered,
        RecoveredReport {
            used: 1,
            hash_mismatch: 1,
            unexpected: 1,
        }
    );
    assert_eq!(report.bodies_from_recovered, 1);
    assert_eq!(report.bodies_from_fetching, 2);
    assert_eq!(
        report.pools,
        KindReport {
            expected: 2,
            present: 2,
            carried_over: 1,
        }
    );
    assert_eq!(
        report.dreps,
        KindReport {
            expected: 1,
            present: 0,
            carried_over: 0,
        }
    );
    assert_eq!(
        report.proposals,
        KindReport {
            expected: 1,
            present: 1,
            carried_over: 1,
        }
    );

    // Each URL asked at most once; recovered hash's URL never asked.
    assert_eq!(fixture.hit_count("/reappear"), 1);
    assert_eq!(fixture.hit_count("/prop"), 1);
    assert_eq!(fixture.hit_count("/missing"), 1);
    assert_eq!(fixture.hit_count("/recovered-url"), 0);

    // Lineage starts at 2 (first non-empty), stops at 4 (before E=5), no gaps.
    let dir = SnapshotDir::open(&anchors_dir).unwrap();
    assert!(dir.pull_sequence(&AnchorsProfile, 1).is_err());
    assert!(dir.pull_sequence(&AnchorsProfile, 5).is_err());
    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    let snap_3 = dir.pull_sequence(&AnchorsProfile, 3).unwrap();
    let snap_4 = dir.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());
    assert!(validate(&snap_3, &set_3.expected()).unwrap().is_valid());
    assert!(validate(&snap_4, &set_4.expected()).unwrap().is_valid());

    let ins_2 = snap_2.read_inscription().unwrap();
    let ins_3 = snap_3.read_inscription().unwrap();
    let ins_4 = snap_4.read_inscription().unwrap();
    assert_eq!(ins_2.previous, None);
    assert_eq!(
        ins_3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: ins_2.digest().unwrap(),
        })
    );
    assert_eq!(
        ins_4.previous,
        Some(stelae::inscription::Link {
            sequence: 3,
            inscription_digest: ins_3.digest().unwrap(),
        })
    );
    assert_eq!(
        dir.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        4
    );

    let b2 = bodies_of(&snap_2).unwrap();
    assert_eq!(
        b2.get(Kind::Pool, &h_reappear),
        Some(body_reappear.as_slice())
    );
    assert_eq!(
        b2.get(Kind::Pool, &h_recovered),
        Some(body_recovered.as_slice())
    );
    assert_eq!(b2.get(Kind::Drep, &h_missing), None);

    let b3 = bodies_of(&snap_3).unwrap();
    assert_eq!(b3.get(Kind::Pool, &h_reappear), None);
    assert_eq!(
        b3.get(Kind::Pool, &h_recovered),
        Some(body_recovered.as_slice())
    );
    assert_eq!(b3.get(Kind::Proposal, &h_prop), Some(body_prop.as_slice()));

    let b4 = bodies_of(&snap_4).unwrap();
    assert_eq!(
        b4.get(Kind::Pool, &h_reappear),
        Some(body_reappear.as_slice())
    );
    assert_eq!(
        b4.get(Kind::Pool, &h_recovered),
        Some(body_recovered.as_slice())
    );
    assert_eq!(b4.get(Kind::Proposal, &h_prop), Some(body_prop.as_slice()));
    assert_eq!(b4.get(Kind::Drep, &h_missing), None);
    assert_eq!(b4.get(Kind::Pool, &h_unexpected), None);

    // Captured set E stays in work_dir for the live publisher.
    assert!(anchors::captured_path(&work, 5).exists());
}

#[test]
fn anchors_backfill_refuses_bad_guards_gaps_bad_recovered_and_wrong_lineage_start() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::Path,
    };

    use stelae_anchors::{body_hash, seal, Bodies};
    use stelae_cardano::anchors::{
        backfill::{self as anchors_backfill, Options as BackfillOptions},
        captured_path,
        fetch::Fetcher,
        write_captured_set, AnchorsRepo, CapturedSet, Error as AnchorsError,
    };
    use tokio_util::sync::CancellationToken;

    let body = br#"{"name":"pool"}"#.to_vec();
    let h1 = body_hash(&body);
    let h2 = body_hash(b"other");

    let fixture = LocalAnchorFixture::start(|_| async { fixture_http("200 OK", "", b"unused") });

    let run_with = |work: &Path, sets: &Path, recovered: Option<&Path>, anchors_dir: &Path| {
        let repo = AnchorsRepo::open_directory(anchors_dir).unwrap();
        anchors_backfill::run(
            &repo,
            BackfillOptions {
                sets_dir: sets.to_path_buf(),
                recovered_dir: recovered.map(Path::to_path_buf),
                work_dir: work.to_path_buf(),
                network_magic: 2,
                through: None,
                fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
                cancel: CancellationToken::new(),
            },
        )
    };

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets = root.path().join("sets");
    let out = root.path().join("anchors");
    std::fs::create_dir_all(&sets).unwrap();

    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };

    // 1. Missing captured set in work_dir.
    write_captured_set(&sets.join("2.json"), &set_2).unwrap();
    write_captured_set(&sets.join("3.json"), &set_3).unwrap();
    write_captured_set(&sets.join("4.json"), &set_4).unwrap();
    let err = run_with(&work, &sets, None, &out).unwrap_err();
    assert!(matches!(err, AnchorsError::NoCapturedSet { .. }), "{err}");
    assert_eq!(
        AnchorsRepo::open_directory(&out)
            .unwrap()
            .latest_sequence()
            .unwrap(),
        None
    );

    // 2. Captured set E differs from given set E in hash.
    let mut cap_diff_hash = set_4.clone();
    cap_diff_hash
        .pools
        .insert(h2, BTreeSet::from([fixture.url("/p2")]));
    write_captured_set(&captured_path(&work, 4), &cap_diff_hash).unwrap();
    let err = run_with(&work, &sets, None, &out).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::GuardSetMismatch { sequence: 4, difference } if difference.contains(&hex::encode(h2))),
        "{err}"
    );

    // 3. Captured set E differs from given set E in URL.
    let mut cap_diff_url = set_4.clone();
    cap_diff_url
        .pools
        .insert(h1, BTreeSet::from([fixture.url("/other-url")]));
    write_captured_set(&captured_path(&work, 4), &cap_diff_url).unwrap();
    let err = run_with(&work, &sets, None, &out).unwrap_err();
    assert!(
        matches!(&err, AnchorsError::GuardSetMismatch { sequence: 4, difference } if difference.contains("/other-url")),
        "{err}"
    );

    // Restore matching captured set E=4.
    write_captured_set(&captured_path(&work, 4), &set_4).unwrap();

    // 4. Gap in sets (remove 3.json between 2 and 4).
    std::fs::remove_file(sets.join("3.json")).unwrap();
    let err = run_with(&work, &sets, None, &out).unwrap_err();
    assert!(
        matches!(
            err,
            AnchorsError::SetGap {
                missing: 3,
                first: 2,
                end: 4,
                ..
            }
        ),
        "{err}"
    );
    write_captured_set(&sets.join("3.json"), &set_3).unwrap();

    // 5. Badly named recovered files are refused before any publish or fetch.
    for bad_name in [
        format!("{}.json", hex::encode(h1)),
        hex::encode(h1).to_ascii_uppercase(),
        "not-a-hash".to_owned(),
        ".hidden".to_owned(),
    ] {
        let rec = tempfile::tempdir().unwrap();
        std::fs::write(rec.path().join(&bad_name), &body).unwrap();
        let err = run_with(&work, &sets, Some(rec.path()), &out).unwrap_err();
        assert!(
            matches!(err, AnchorsError::InvalidRecoveredFile { .. }),
            "{bad_name}: {err}"
        );
    }
    let rec_dir_entry = tempfile::tempdir().unwrap();
    std::fs::create_dir(rec_dir_entry.path().join(hex::encode(h1))).unwrap();
    let err = run_with(&work, &sets, Some(rec_dir_entry.path()), &out).unwrap_err();
    assert!(
        matches!(err, AnchorsError::InvalidRecoveredFile { .. }),
        "{err}"
    );

    // 6. Existing lineage starting at sequence 3 != backfill's first (2) is
    //    refused.
    let seeded_dir = root.path().join("seeded");
    let dir_writer = SnapshotDir::create(&seeded_dir).unwrap();
    seal(
        &dir_writer,
        2,
        3,
        None,
        &set_3.expected(),
        &Bodies::default(),
    )
    .unwrap();
    let err = run_with(&work, &sets, None, &seeded_dir).unwrap_err();
    assert!(
        matches!(
            err,
            AnchorsError::LineageStartMismatch {
                found: 3,
                expected: 2,
                ..
            }
        ),
        "{err}"
    );

    // None of the refused runs issued a single HTTP request or published anything
    // to `out`.
    assert_eq!(fixture.hit_count("/p1"), 0);
    assert_eq!(
        AnchorsRepo::open_directory(&out)
            .unwrap()
            .latest_sequence()
            .unwrap(),
        None
    );
}

#[test]
fn anchors_backfill_resumes_after_publish_and_gather_interruptions_without_reasking_urls() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::{
        anchors::{
            backfill::{self as anchors_backfill, Options as BackfillOptions},
            captured_path,
            fetch::Fetcher,
            write_captured_set, AnchorsRepo, CapturedSet,
        },
        testing::loopback::{Loopback, Verdict},
    };
    use tokio_util::sync::CancellationToken;

    let _ = rustls::crypto::ring::default_provider().install_default();

    let body_1 = br#"{"name":"pool-1"}"#.to_vec();
    let h1 = body_hash(&body_1);
    let body_2 = br#"{"name":"pool-2"}"#.to_vec();
    let h2 = body_hash(&body_2);
    let h_fail = body_hash(b"missing-on-origin");

    let b1 = body_1.clone();
    let b2 = body_2.clone();
    let fixture = LocalAnchorFixture::start(move |path| {
        let b1 = b1.clone();
        let b2 = b2.clone();
        async move {
            match path.as_str() {
                "/h1" => fixture_http("200 OK", "", &b1),
                "/h2" => fixture_http("200 OK", "", &b2),
                "/fail" => fixture_http("404 Not Found", "", b""),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    // Part A: Interrupted mid-publish between epoch-3 and latest (with h1 leaving
    // in 3 and returning in 4). Rerun accepts held epoch-3, finishes epoch-4
    // with h1 from cached bodies, and never asks any URL twice.
    let reg_dir = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(reg_dir.path()).unwrap();
    let root_repo: stelae_cardano::Repository =
        loopback.repository("cardano/test").parse().unwrap();

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets = root.path().join("sets");
    std::fs::create_dir_all(&sets).unwrap();

    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([
            (h1, BTreeSet::from([fixture.url("/h1")])),
            (h_fail, BTreeSet::from([fixture.url("/fail")])),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h2, BTreeSet::from([fixture.url("/h2")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([
            (h1, BTreeSet::from([fixture.url("/h1")])),
            (h2, BTreeSet::from([fixture.url("/h2")])),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_5 = CapturedSet {
        network_magic: 2,
        sequence: 5,
        pools: BTreeMap::from([(h2, BTreeSet::from([fixture.url("/h2")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    for s in [&set_2, &set_3, &set_4, &set_5] {
        write_captured_set(&sets.join(format!("{}.json", s.sequence)), s).unwrap();
    }
    write_captured_set(&captured_path(&work, 5), &set_5).unwrap();

    // Refuse the second `PUT /manifests/latest` (for sequence 3) with a
    // non-retryable 403, leaving epoch-3 held with latest still at 2.
    let latest_puts = Arc::new(AtomicUsize::new(0));
    let latest_puts_rule = latest_puts.clone();
    loopback.rule(move |seen| {
        if seen.method == "PUT" && seen.path.ends_with("/manifests/latest") {
            let n = latest_puts_rule.fetch_add(1, Ordering::SeqCst);
            if n >= 1 {
                return Verdict::Refuse(403);
            }
        }
        Verdict::Proceed
    });

    let open_reg = || {
        AnchorsRepo::open_registry(
            &root_repo,
            true,
            stelae_cardano::Auth::Anonymous,
            root.path().join("scratch"),
            Default::default(),
            &Observer::silent(),
        )
        .unwrap()
    };

    let run1 = anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets.clone(),
            recovered_dir: None,
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    );
    assert!(run1.is_err(), "expected interrupted publish on sequence 3");
    assert_eq!(open_reg().latest_sequence().unwrap(), Some(2));
    assert!(anchors_backfill::journal_path(&work).exists());
    assert!(anchors_backfill::bodies_dir(&work).exists());

    // Clear the fault and resume.
    loopback.rule(|_| Verdict::Proceed);
    let report = anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets.clone(),
            recovered_dir: None,
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(report.first_sequence, 2);
    assert_eq!(report.last_sequence, 4);
    assert_eq!(report.sequences_resumed, 1);
    assert_eq!(report.sequences_written, 2);
    assert_eq!(report.bodies_from_fetching, 2);
    assert_eq!(report.pools.expected, 2);
    assert_eq!(report.pools.present, 2);

    // Every URL was asked exactly once across both runs.
    assert_eq!(fixture.hit_count("/h1"), 1);
    assert_eq!(fixture.hit_count("/h2"), 1);
    assert_eq!(fixture.hit_count("/fail"), 1);

    // Validate all snapshots in the registry; h1 is back in epoch-4.
    let reg = stelae_cardano::testing::open_repository(
        &loopback.repository("cardano/test/anchors"),
        &root.path().join("verify-scratch"),
    );
    let s2 = reg.pull_sequence(&AnchorsProfile, 2).unwrap();
    let s3 = reg.pull_sequence(&AnchorsProfile, 3).unwrap();
    let s4 = reg.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&s2, &set_2.expected()).unwrap().is_valid());
    assert!(validate(&s3, &set_3.expected()).unwrap().is_valid());
    assert!(validate(&s4, &set_4.expected()).unwrap().is_valid());
    let b4 = bodies_of(&s4).unwrap();
    assert_eq!(b4.get(Kind::Pool, &h1), Some(body_1.as_slice()));
    assert_eq!(b4.get(Kind::Pool, &h2), Some(body_2.as_slice()));
    assert_eq!(
        reg.latest(&AnchorsProfile)
            .unwrap()
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        4
    );

    // Rerun after completion is a clean no-op with zero new requests.
    let rerun = anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets,
            recovered_dir: None,
            work_dir: work,
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(rerun.sequences_written, 0);
    assert_eq!(rerun.sequences_resumed, 3);
    assert_eq!(fixture.hit_count("/h1"), 1);
    assert_eq!(fixture.hit_count("/h2"), 1);
    assert_eq!(fixture.hit_count("/fail"), 1);

    // Part B: Interruption mid-gather. `/fast` finishes and persists before
    // cancellation; `/slow` (only URL for h2) and `/slow-a` (first URL for h3)
    // are interrupted in flight; `/z-fallback` (second URL for h3) has not
    // started yet. On resume, none of the started URLs is asked again, h2 stays
    // best-effort missing, and h3 is fetched via `/z-fallback`.
    let body_3 = br#"{"name":"pool-3"}"#.to_vec();
    let h3 = body_hash(&body_3);
    let g_root = tempfile::tempdir().unwrap();
    let g_work = g_root.path().join("work");
    let g_sets = g_root.path().join("sets");
    let g_out = g_root.path().join("anchors");
    std::fs::create_dir_all(&g_sets).unwrap();

    let cancel_g = CancellationToken::new();
    let cancel_trigger = cancel_g.clone();
    let slow_a_started = Arc::new(AtomicUsize::new(0));
    let slow_a_started_f2 = slow_a_started.clone();
    let b3_g = body_3.clone();
    let gather_fixture_2 = LocalAnchorFixture::start(move |path| {
        let b3 = b3_g.clone();
        let slow_a_started = slow_a_started_f2.clone();
        async move {
            match path.as_str() {
                "/slow-a" => {
                    slow_a_started.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    fixture_http("200 OK", "", &b3)
                }
                "/z-fallback" => fixture_http("200 OK", "", &b3),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let fast_body_path = anchors_backfill::bodies_dir(&g_work).join(hex::encode(h1));
    let b1_g = body_1.clone();
    let b2_g = body_2.clone();
    let gather_fixture = LocalAnchorFixture::start(move |path| {
        let b1 = b1_g.clone();
        let b2 = b2_g.clone();
        let cancel_trigger = cancel_trigger.clone();
        let fast_body_path = fast_body_path.clone();
        let slow_a_started = slow_a_started.clone();
        async move {
            match path.as_str() {
                "/fast" => fixture_http("200 OK", "", &b1),
                "/slow" => {
                    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
                    while (!fast_body_path.exists() || slow_a_started.load(Ordering::SeqCst) == 0)
                        && tokio::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    cancel_trigger.cancel();
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    fixture_http("200 OK", "", &b2)
                }
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let g_set_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::from([
            (h1, BTreeSet::from([gather_fixture.url("/fast")])),
            (h2, BTreeSet::from([gather_fixture.url("/slow")])),
            (
                h3,
                BTreeSet::from([
                    gather_fixture_2.url("/slow-a"),
                    gather_fixture_2.url("/z-fallback"),
                ]),
            ),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let g_set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&g_sets.join("1.json"), &g_set_1).unwrap();
    write_captured_set(&g_sets.join("2.json"), &g_set_2).unwrap();
    write_captured_set(&captured_path(&g_work, 2), &g_set_2).unwrap();

    let g_repo = AnchorsRepo::open_directory(&g_out).unwrap();
    let cancelled = anchors_backfill::run(
        &g_repo,
        BackfillOptions {
            sets_dir: g_sets.clone(),
            recovered_dir: None,
            work_dir: g_work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: cancel_g,
        },
    );
    assert!(
        matches!(
            cancelled,
            Err(stelae_cardano::anchors::Error::FetchCancelled)
        ),
        "{cancelled:?}"
    );
    assert_eq!(gather_fixture.hit_count("/fast"), 1);
    assert_eq!(gather_fixture.hit_count("/slow"), 1);
    assert_eq!(gather_fixture_2.hit_count("/slow-a"), 1);
    assert_eq!(gather_fixture_2.hit_count("/z-fallback"), 0);

    let resumed_g = anchors_backfill::run(
        &g_repo,
        BackfillOptions {
            sets_dir: g_sets,
            recovered_dir: None,
            work_dir: g_work,
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(resumed_g.sequences_written, 1);
    assert_eq!(resumed_g.pools.expected, 3);
    // h1 was persisted before cancellation and h3 succeeded via `/z-fallback`;
    // h2's only URL `/slow` was interrupted in flight and is not re-asked.
    assert_eq!(resumed_g.pools.present, 2);
    assert_eq!(gather_fixture.hit_count("/fast"), 1);
    assert_eq!(gather_fixture.hit_count("/slow"), 1);
    assert_eq!(gather_fixture_2.hit_count("/slow-a"), 1);
    assert_eq!(gather_fixture_2.hit_count("/z-fallback"), 1);

    let g_dir = SnapshotDir::open(&g_out).unwrap();
    let g_snap = g_dir.pull_sequence(&AnchorsProfile, 1).unwrap();
    assert!(validate(&g_snap, &g_set_1.expected()).unwrap().is_valid());
    let g_bodies = bodies_of(&g_snap).unwrap();
    assert_eq!(g_bodies.get(Kind::Pool, &h1), Some(body_1.as_slice()));
    assert_eq!(g_bodies.get(Kind::Pool, &h2), None);
    assert_eq!(g_bodies.get(Kind::Pool, &h3), Some(body_3.as_slice()));
}

#[test]
fn anchors_backfill_recovers_partial_journal_tail_and_refuses_malformed_interior() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        io::Write as _,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::{
        anchors::{
            backfill::{self as anchors_backfill, Options as BackfillOptions},
            captured_path,
            fetch::Fetcher,
            write_captured_set, AnchorsRepo, CapturedSet, Error as AnchorsError,
        },
        testing::loopback::{Loopback, Verdict},
    };
    use tokio_util::sync::CancellationToken;

    let _ = rustls::crypto::ring::default_provider().install_default();

    let body_1 = br#"{"name":"pool-tail-1"}"#.to_vec();
    let h1 = body_hash(&body_1);
    let body_2 = br#"{"name":"pool-tail-2"}"#.to_vec();
    let h2 = body_hash(&body_2);

    let b1 = body_1.clone();
    let b2 = body_2.clone();
    let fixture = LocalAnchorFixture::start(move |path| {
        let b1 = b1.clone();
        let b2 = b2.clone();
        async move {
            match path.as_str() {
                "/h1" => fixture_http("200 OK", "", &b1),
                "/h2" => fixture_http("200 OK", "", &b2),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let reg_dir = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(reg_dir.path()).unwrap();
    let root_repo: stelae_cardano::Repository =
        loopback.repository("cardano/tail").parse().unwrap();

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets = root.path().join("sets");
    std::fs::create_dir_all(&sets).unwrap();

    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/h1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h2, BTreeSet::from([fixture.url("/h2")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([
            (h1, BTreeSet::from([fixture.url("/h1")])),
            (h2, BTreeSet::from([fixture.url("/h2")])),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_5 = CapturedSet {
        network_magic: 2,
        sequence: 5,
        pools: BTreeMap::from([(h2, BTreeSet::from([fixture.url("/h2")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    for s in [&set_2, &set_3, &set_4, &set_5] {
        write_captured_set(&sets.join(format!("{}.json", s.sequence)), s).unwrap();
    }
    write_captured_set(&captured_path(&work, 5), &set_5).unwrap();

    // Run 1: publish epoch-2 cleanly, leave epoch-3 held with latest at 2.
    let latest_puts = Arc::new(AtomicUsize::new(0));
    let latest_puts_rule = latest_puts.clone();
    loopback.rule(move |seen| {
        if seen.method == "PUT" && seen.path.ends_with("/manifests/latest") {
            let n = latest_puts_rule.fetch_add(1, Ordering::SeqCst);
            if n >= 1 {
                return Verdict::Refuse(403);
            }
        }
        Verdict::Proceed
    });

    let open_reg = || {
        AnchorsRepo::open_registry(
            &root_repo,
            true,
            stelae_cardano::Auth::Anonymous,
            root.path().join("scratch"),
            Default::default(),
            &Observer::silent(),
        )
        .unwrap()
    };

    assert!(anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets.clone(),
            recovered_dir: None,
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .is_err());

    // Simulate a partial final append (no trailing newline) left by ENOSPC or
    // crash.
    let jpath = anchors_backfill::journal_path(&work);
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&jpath)
            .unwrap();
        f.write_all(br#"{"kind":"url","url":"http://partial-append"#)
            .unwrap();
    }

    // Run 2: recovers partial tail, accepts held epoch-3, appends sequence 3 to
    // the repaired journal, then faults on epoch-4 latest move so a second
    // restart must read the repaired + appended journal.
    let run2_latest_puts = Arc::new(AtomicUsize::new(0));
    let run2_rule = run2_latest_puts.clone();
    loopback.rule(move |seen| {
        if seen.method == "PUT" && seen.path.ends_with("/manifests/latest") {
            let n = run2_rule.fetch_add(1, Ordering::SeqCst);
            if n >= 1 {
                return Verdict::Refuse(403);
            }
        }
        Verdict::Proceed
    });
    assert!(anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets.clone(),
            recovered_dir: None,
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .is_err());
    assert_eq!(open_reg().latest_sequence().unwrap(), Some(3));

    // Run 3 (second restart): reads the repaired + appended journal cleanly,
    // accepts held epoch-4, finishes with every URL asked only once.
    loopback.rule(|_| Verdict::Proceed);
    let report = anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets.clone(),
            recovered_dir: None,
            work_dir: work.clone(),
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(report.sequences_resumed, 2);
    assert_eq!(report.sequences_written, 1);
    assert_eq!(fixture.hit_count("/h1"), 1);
    assert_eq!(fixture.hit_count("/h2"), 1);

    let reg = stelae_cardano::testing::open_repository(
        &loopback.repository("cardano/tail/anchors"),
        &root.path().join("verify-scratch"),
    );
    let s4 = reg.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&s4, &set_4.expected()).unwrap().is_valid());
    let b4 = bodies_of(&s4).unwrap();
    assert_eq!(b4.get(Kind::Pool, &h1), Some(body_1.as_slice()));
    assert_eq!(b4.get(Kind::Pool, &h2), Some(body_2.as_slice()));

    // A malformed interior record in the journal is still refused.
    let bad_work = root.path().join("bad-work");
    write_captured_set(&captured_path(&bad_work, 5), &set_5).unwrap();
    let bad_journal = anchors_backfill::journal_path(&bad_work);
    std::fs::create_dir_all(bad_journal.parent().unwrap()).unwrap();
    std::fs::write(
        &bad_journal,
        concat!(
            "{\"kind\":\"sequence\",\"sequence\":2}\n",
            "corrupt-interior-line\n",
            "{\"kind\":\"sequence\",\"sequence\":3}\n",
        ),
    )
    .unwrap();
    let err = anchors_backfill::run(
        &open_reg(),
        BackfillOptions {
            sets_dir: sets,
            recovered_dir: None,
            work_dir: bad_work,
            network_magic: 2,
            through: None,
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap_err();
    assert!(
        matches!(err, AnchorsError::BackfillJournal { .. }),
        "{err:?}"
    );
}

#[test]
fn anchors_backfill_required_holds_live_run_then_drains_captured_sets_after_backfill() {
    use std::{
        cell::RefCell,
        collections::{BTreeMap, BTreeSet},
    };

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::{
        anchors::{
            self,
            backfill::{self as anchors_backfill, Options as BackfillOptions},
            captured_path,
            fetch::Fetcher,
            read_captured_set, write_captured_set, AnchorsRepo, CapturedSet,
        },
        config::AnchorsConfig,
        testing::loopback::Loopback,
    };
    use tokio_util::sync::CancellationToken;

    #[derive(Default)]
    struct Tracker {
        published: RefCell<Vec<anchors::SequenceReport>>,
        failures: RefCell<Vec<String>>,
    }
    impl backfill::Replay for Tracker {
        fn anchors_published(&self, report: &anchors::SequenceReport) {
            self.published.borrow_mut().push(*report);
        }
        fn anchors_failed(&self, _failures: u64, error: &str) {
            self.failures.borrow_mut().push(error.to_owned());
        }
    }

    let _ = rustls::crypto::ring::default_provider().install_default();
    let chain = Chain::delegating(5, &[]);
    let node = chain.node();
    let download = chain.write_immutable(&node);
    let registry_dir = tempfile::tempdir().unwrap();
    let loopback = Loopback::serve(registry_dir.path()).unwrap();
    let root_url = loopback.repository("cardano/guarded");
    let root_repo: stelae_cardano::Repository = root_url.parse().unwrap();

    let blocks_scratch = tempfile::tempdir().unwrap();
    chain.seal_blocks(
        &stelae_cardano::testing::open_repository(
            &loopback.repository("cardano/guarded/blocks"),
            blocks_scratch.path(),
        ),
        4,
    );

    let run_live = |until_epoch: u64, anchors_cfg: AnchorsConfig| -> Tracker {
        let tracker = Tracker::default();
        let options = backfill::Options {
            direct_s3: None,
            repository: root_repo.clone(),
            auth: stelae_cardano::Auth::Anonymous,
            insecure: true,
            scratch_dir: None,
            concurrency: None,
            monolithic_max: None,
            download_dir: Some(download.clone()),
            window: 1,
            until_epoch: Some(until_epoch),
            skip_validation: true,
            mithril: stelae_cardano::MithrilSource {
                aggregator: loopback.aggregator(),
                genesis_vkey: String::new(),
            },
            limits: batch::Limits::ONE,
            anchors: anchors_cfg,
        };
        backfill::run(
            &node.config,
            &chain.genesis,
            &options,
            CancellationToken::new(),
            &tracker,
            &Observer::silent(),
        )
        .unwrap();
        tracker
    };

    // 1. Advance Dolos through epoch 2 with anchors disabled. When anchors is
    //    enabled on the next run, the publisher stands on boundary 2, so live
    //    capture begins at E = 2 and continues through 3 and 4.
    run_live(2, AnchorsConfig::default());

    // 2. Enable anchors with default `backfill_required = true` and advance through
    //    epochs 3 and 4. Live run captures 2.json, 3.json and 4.json, publishes
    //    nothing, and reports zero failures.
    let guarded = run_live(
        4,
        AnchorsConfig {
            enabled: true,
            ..Default::default()
        },
    );
    assert!(guarded.published.borrow().is_empty());
    assert!(guarded.failures.borrow().is_empty());
    assert!(captured_path(&node.config.storage.path, 2).exists());
    assert!(captured_path(&node.config.storage.path, 3).exists());
    assert!(captured_path(&node.config.storage.path, 4).exists());

    let anchors_repo = AnchorsRepo::open_registry(
        &root_repo,
        true,
        stelae_cardano::Auth::Anonymous,
        node.path().join("anchors-scratch"),
        Default::default(),
        &Observer::silent(),
    )
    .unwrap();
    assert_eq!(anchors_repo.latest_sequence().unwrap(), None);

    // 3. Seed sequence 1 (non-empty, with a recovered file) up to before E = 2,
    //    where set 2 matches the live publisher's oldest captured set.
    let sets_dir = node.path().join("backfill-sets");
    let rec_dir = node.path().join("backfill-recovered");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&rec_dir).unwrap();
    let rec_body = br#"{"name":"seeded-pool"}"#.to_vec();
    let rec_hash = body_hash(&rec_body);
    std::fs::write(rec_dir.join(hex::encode(rec_hash)), &rec_body).unwrap();

    let magic = chain.genesis.network_magic();
    let captured_2 = read_captured_set(&captured_path(&node.config.storage.path, 2)).unwrap();
    let set_1 = CapturedSet {
        network_magic: magic,
        sequence: 1,
        pools: BTreeMap::from([(rec_hash, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&sets_dir.join("1.json"), &set_1).unwrap();
    write_captured_set(&sets_dir.join("2.json"), &captured_2).unwrap();

    let bf_report = anchors_backfill::run(
        &anchors_repo,
        BackfillOptions {
            sets_dir,
            recovered_dir: Some(rec_dir),
            work_dir: node.config.storage.path.clone(),
            network_magic: magic,
            through: None,
            fetcher: Fetcher::new(Default::default()),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(bf_report.first_sequence, 1);
    assert_eq!(bf_report.last_sequence, 1);
    assert_eq!(bf_report.sequences_written, 1);
    assert_eq!(anchors_repo.latest_sequence().unwrap(), Some(1));

    // 4. Rerun live `run` with the same default `backfill_required = true`: it now
    //    drains captured sets 2, 3 and 4 directly onto the backfilled epoch-1.
    let drained = run_live(
        4,
        AnchorsConfig {
            enabled: true,
            ..Default::default()
        },
    );
    assert!(drained.failures.borrow().is_empty());
    let published: Vec<u64> = drained
        .published
        .borrow()
        .iter()
        .map(|r| r.sequence)
        .collect();
    assert_eq!(published, vec![2, 3, 4]);
    assert!(!captured_path(&node.config.storage.path, 2).exists());
    assert!(!captured_path(&node.config.storage.path, 3).exists());
    assert!(!captured_path(&node.config.storage.path, 4).exists());

    let reg = stelae_cardano::testing::open_repository(
        &loopback.repository("cardano/guarded/anchors"),
        &node.path().join("verify-scratch"),
    );
    let s1 = reg.pull_sequence(&AnchorsProfile, 1).unwrap();
    let s2 = reg.pull_sequence(&AnchorsProfile, 2).unwrap();
    let s3 = reg.pull_sequence(&AnchorsProfile, 3).unwrap();
    let s4 = reg.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&s1, &set_1.expected()).unwrap().is_valid());
    assert!(validate(&s2, &captured_2.expected()).unwrap().is_valid());
    assert_eq!(
        bodies_of(&s1).unwrap().get(Kind::Pool, &rec_hash),
        Some(rec_body.as_slice())
    );
    let i1 = s1.read_inscription().unwrap();
    let i2 = s2.read_inscription().unwrap();
    let i3 = s3.read_inscription().unwrap();
    let i4 = s4.read_inscription().unwrap();
    assert_eq!(i1.previous, None);
    assert_eq!(
        i2.previous,
        Some(stelae::inscription::Link {
            sequence: 1,
            inscription_digest: i1.digest().unwrap(),
        })
    );
    assert_eq!(
        i3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: i2.digest().unwrap(),
        })
    );
    assert_eq!(
        i4.previous,
        Some(stelae::inscription::Link {
            sequence: 3,
            inscription_digest: i3.digest().unwrap(),
        })
    );
    assert_eq!(
        reg.latest(&AnchorsProfile)
            .unwrap()
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        4
    );
}

#[test]
fn anchors_backfill_through_publishes_inclusive_range_when_captured_is_empty() {
    use std::collections::{BTreeMap, BTreeSet};

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::anchors::{
        backfill::{self as anchors_backfill, Options as BackfillOptions},
        fetch::Fetcher,
        write_captured_set, AnchorsRepo, CapturedSet,
    };
    use tokio_util::sync::CancellationToken;

    let body_pool = br#"{"name":"through-pool"}"#.to_vec();
    let h_pool = body_hash(&body_pool);
    let body_recovered = br#"{"name":"through-recovered"}"#.to_vec();
    let h_recovered = body_hash(&body_recovered);
    let body_ignored = br#"{"name":"after-through"}"#.to_vec();
    let h_ignored = body_hash(&body_ignored);

    let b_pool = body_pool.clone();
    let b_ignored = body_ignored.clone();
    let fixture = LocalAnchorFixture::start(move |path| {
        let b_pool = b_pool.clone();
        let b_ignored = b_ignored.clone();
        async move {
            match path.as_str() {
                "/pool" => fixture_http("200 OK", "", &b_pool),
                "/ignored" => fixture_http("200 OK", "", &b_ignored),
                _ => fixture_http("404 Not Found", "", b""),
            }
        }
    });

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets_dir = root.path().join("sets");
    let recovered_dir = root.path().join("recovered");
    let anchors_dir = root.path().join("anchors");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&recovered_dir).unwrap();
    std::fs::write(
        recovered_dir.join(hex::encode(h_recovered)),
        &body_recovered,
    )
    .unwrap();

    let empty_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([
            (h_pool, BTreeSet::from([fixture.url("/pool")])),
            (h_recovered, BTreeSet::new()),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h_recovered, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([
            (h_pool, BTreeSet::from([fixture.url("/pool")])),
            (h_recovered, BTreeSet::new()),
        ]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_5 = CapturedSet {
        network_magic: 2,
        sequence: 5,
        pools: BTreeMap::from([(h_ignored, BTreeSet::from([fixture.url("/ignored")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    for s in [&empty_1, &set_2, &set_3, &set_4, &set_5] {
        write_captured_set(&sets_dir.join(format!("{}.json", s.sequence)), s).unwrap();
    }

    let repo = AnchorsRepo::open_directory(&anchors_dir).unwrap();
    let report = anchors_backfill::run(
        &repo,
        BackfillOptions {
            sets_dir: sets_dir.clone(),
            recovered_dir: Some(recovered_dir.clone()),
            work_dir: work.clone(),
            network_magic: 2,
            through: Some(4),
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();

    assert_eq!(report.first_sequence, 2);
    assert_eq!(report.last_sequence, 4);
    assert_eq!(report.sequences_written, 3);
    assert_eq!(report.sequences_resumed, 0);
    assert_eq!(fixture.hit_count("/pool"), 1);
    assert_eq!(fixture.hit_count("/ignored"), 0);

    let dir = SnapshotDir::open(&anchors_dir).unwrap();
    assert!(dir.pull_sequence(&AnchorsProfile, 1).is_err());
    assert!(dir.pull_sequence(&AnchorsProfile, 5).is_err());
    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    let snap_3 = dir.pull_sequence(&AnchorsProfile, 3).unwrap();
    let snap_4 = dir.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());
    assert!(validate(&snap_3, &set_3.expected()).unwrap().is_valid());
    assert!(validate(&snap_4, &set_4.expected()).unwrap().is_valid());

    let ins_2 = snap_2.read_inscription().unwrap();
    let ins_3 = snap_3.read_inscription().unwrap();
    let ins_4 = snap_4.read_inscription().unwrap();
    assert_eq!(ins_2.previous, None);
    assert_eq!(
        ins_3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: ins_2.digest().unwrap(),
        })
    );
    assert_eq!(
        ins_4.previous,
        Some(stelae::inscription::Link {
            sequence: 3,
            inscription_digest: ins_3.digest().unwrap(),
        })
    );
    assert_eq!(
        dir.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        4
    );

    let b4 = bodies_of(&snap_4).unwrap();
    assert_eq!(b4.get(Kind::Pool, &h_pool), Some(body_pool.as_slice()));
    assert_eq!(
        b4.get(Kind::Pool, &h_recovered),
        Some(body_recovered.as_slice())
    );

    // Rerun with empty captured/ is a clean no-op with zero extra fetches.
    std::fs::create_dir_all(stelae_cardano::anchors::captured_dir(&work)).unwrap();
    let rerun = anchors_backfill::run(
        &repo,
        BackfillOptions {
            sets_dir,
            recovered_dir: Some(recovered_dir),
            work_dir: work,
            network_magic: 2,
            through: Some(4),
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(rerun.sequences_written, 0);
    assert_eq!(rerun.sequences_resumed, 3);
    assert_eq!(fixture.hit_count("/pool"), 1);

    // Sequence 0 inclusive range (`0..=0`).
    let zero_work = root.path().join("zero-work");
    let zero_sets = root.path().join("zero-sets");
    let zero_anchors = root.path().join("zero-anchors");
    std::fs::create_dir_all(&zero_sets).unwrap();
    let set_0 = CapturedSet {
        network_magic: 2,
        sequence: 0,
        pools: BTreeMap::from([(h_pool, BTreeSet::from([fixture.url("/pool")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    write_captured_set(&zero_sets.join("0.json"), &set_0).unwrap();

    let zero_repo = AnchorsRepo::open_directory(&zero_anchors).unwrap();
    let zero_report = anchors_backfill::run(
        &zero_repo,
        BackfillOptions {
            sets_dir: zero_sets,
            recovered_dir: None,
            work_dir: zero_work,
            network_magic: 2,
            through: Some(0),
            fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();
    assert_eq!(zero_report.first_sequence, 0);
    assert_eq!(zero_report.last_sequence, 0);
    assert_eq!(zero_report.sequences_written, 1);
    let zero_dir = SnapshotDir::open(&zero_anchors).unwrap();
    let snap_0 = zero_dir.pull_sequence(&AnchorsProfile, 0).unwrap();
    assert!(validate(&snap_0, &set_0.expected()).unwrap().is_valid());
}

#[test]
fn anchors_backfill_through_publishes_empty_terminal_set_inclusively() {
    use std::collections::{BTreeMap, BTreeSet};

    use stelae_anchors::{bodies_of, body_hash, validate, AnchorsProfile, Kind};
    use stelae_cardano::anchors::{
        backfill::{self as anchors_backfill, Options as BackfillOptions},
        fetch::Fetcher,
        write_captured_set, AnchorsRepo, CapturedSet,
    };
    use tokio_util::sync::CancellationToken;

    let body_recovered = br#"{"name":"through-empty-terminal-pool"}"#.to_vec();
    let h_recovered = body_hash(&body_recovered);

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets_dir = root.path().join("sets");
    let recovered_dir = root.path().join("recovered");
    let anchors_dir = root.path().join("anchors");
    std::fs::create_dir_all(&sets_dir).unwrap();
    std::fs::create_dir_all(&recovered_dir).unwrap();
    std::fs::write(
        recovered_dir.join(hex::encode(h_recovered)),
        &body_recovered,
    )
    .unwrap();

    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([(h_recovered, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let empty_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let empty_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_5 = CapturedSet {
        network_magic: 2,
        sequence: 5,
        pools: BTreeMap::from([(h_recovered, BTreeSet::new())]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    for s in [&set_2, &empty_3, &empty_4, &set_5] {
        write_captured_set(&sets_dir.join(format!("{}.json", s.sequence)), s).unwrap();
    }

    let repo = AnchorsRepo::open_directory(&anchors_dir).unwrap();
    let report = anchors_backfill::run(
        &repo,
        BackfillOptions {
            sets_dir,
            recovered_dir: Some(recovered_dir),
            work_dir: work,
            network_magic: 2,
            through: Some(4),
            fetcher: Fetcher::new(Default::default()),
            cancel: CancellationToken::new(),
        },
    )
    .unwrap();

    assert_eq!(report.first_sequence, 2);
    assert_eq!(report.last_sequence, 4);
    assert_eq!(report.sequences_written, 3);
    assert_eq!(report.sequences_resumed, 0);

    let dir = SnapshotDir::open(&anchors_dir).unwrap();
    assert!(dir.pull_sequence(&AnchorsProfile, 5).is_err());

    let snap_2 = dir.pull_sequence(&AnchorsProfile, 2).unwrap();
    let snap_3 = dir.pull_sequence(&AnchorsProfile, 3).unwrap();
    let snap_4 = dir.pull_sequence(&AnchorsProfile, 4).unwrap();
    assert!(validate(&snap_2, &set_2.expected()).unwrap().is_valid());
    assert!(validate(&snap_3, &empty_3.expected()).unwrap().is_valid());
    assert!(validate(&snap_4, &empty_4.expected()).unwrap().is_valid());

    assert_eq!(
        bodies_of(&snap_2).unwrap().get(Kind::Pool, &h_recovered),
        Some(body_recovered.as_slice())
    );
    assert_eq!(
        bodies_of(&snap_4).unwrap().get(Kind::Pool, &h_recovered),
        None
    );

    let ins_2 = snap_2.read_inscription().unwrap();
    let ins_3 = snap_3.read_inscription().unwrap();
    let ins_4 = snap_4.read_inscription().unwrap();
    assert_eq!(ins_2.previous, None);
    assert_eq!(
        ins_3.previous,
        Some(stelae::inscription::Link {
            sequence: 2,
            inscription_digest: ins_2.digest().unwrap(),
        })
    );
    assert_eq!(
        ins_4.previous,
        Some(stelae::inscription::Link {
            sequence: 3,
            inscription_digest: ins_3.digest().unwrap(),
        })
    );
    assert_eq!(
        dir.pull_latest(&AnchorsProfile)
            .unwrap()
            .read_inscription()
            .unwrap()
            .sequence,
        4
    );
}

#[test]
fn anchors_backfill_through_refuses_captured_sets_missing_seq_gaps_empty_sets_and_wrong_marker() {
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::Path,
    };

    use stelae_anchors::{body_hash, seal, Bodies};
    use stelae_cardano::anchors::{
        backfill::{self as anchors_backfill, Options as BackfillOptions},
        captured_path,
        fetch::Fetcher,
        repository_marker_path, write_captured_set, AnchorsRepo, CapturedSet,
        Error as AnchorsError,
    };
    use tokio_util::sync::CancellationToken;

    let body = br#"{"name":"pool"}"#.to_vec();
    let h1 = body_hash(&body);
    let fixture = LocalAnchorFixture::start(|_| async { fixture_http("200 OK", "", b"unused") });

    let run_through = |work: &Path, sets: &Path, anchors_dir: &Path, through: u64| {
        let repo = AnchorsRepo::open_directory(anchors_dir).unwrap();
        anchors_backfill::run(
            &repo,
            BackfillOptions {
                sets_dir: sets.to_path_buf(),
                recovered_dir: None,
                work_dir: work.to_path_buf(),
                network_magic: 2,
                through: Some(through),
                fetcher: Fetcher::new(Default::default()).allow_private_addresses(),
                cancel: CancellationToken::new(),
            },
        )
    };

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let sets = root.path().join("sets");
    let out = root.path().join("anchors");
    std::fs::create_dir_all(&sets).unwrap();

    let empty_1 = CapturedSet {
        network_magic: 2,
        sequence: 1,
        pools: BTreeMap::new(),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_2 = CapturedSet {
        network_magic: 2,
        sequence: 2,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_3 = CapturedSet {
        network_magic: 2,
        sequence: 3,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };
    let set_4 = CapturedSet {
        network_magic: 2,
        sequence: 4,
        pools: BTreeMap::from([(h1, BTreeSet::from([fixture.url("/p1")]))]),
        dreps: BTreeMap::new(),
        proposals: BTreeMap::new(),
    };

    // 1. Non-empty captured/ is refused before reading sets_dir.
    let work_cap = root.path().join("work-cap");
    write_captured_set(&captured_path(&work_cap, 5), &set_4).unwrap();
    let missing_sets_dir = root.path().join("does-not-exist");
    let err = run_through(&work_cap, &missing_sets_dir, &out, 4).unwrap_err();
    assert!(
        matches!(err, AnchorsError::CapturedSetPresent { sequence: 5, .. }),
        "{err}"
    );

    // 2. Repository marker mismatch is refused even when captured/ has no sets.
    let work_marker = root.path().join("work-marker");
    let marker = repository_marker_path(&work_marker);
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    std::fs::write(&marker, "oci://other.invalid/cardano/preview/anchors").unwrap();
    let err = run_through(&work_marker, &sets, &out, 4).unwrap_err();
    assert!(
        matches!(err, AnchorsError::RepositoryMismatch { .. }),
        "{err}"
    );

    // 3. Missing --through sequence in sets/.
    write_captured_set(&sets.join("2.json"), &set_2).unwrap();
    write_captured_set(&sets.join("3.json"), &set_3).unwrap();
    let err = run_through(&work, &sets, &out, 4).unwrap_err();
    assert!(
        matches!(err, AnchorsError::MissingThroughSet { sequence: 4, .. }),
        "{err}"
    );

    // 4. Gap in sets/ (missing 3.json between 2.json and 4.json).
    std::fs::remove_file(sets.join("3.json")).unwrap();
    write_captured_set(&sets.join("4.json"), &set_4).unwrap();
    let err = run_through(&work, &sets, &out, 4).unwrap_err();
    assert!(
        matches!(
            err,
            AnchorsError::SetGap {
                missing: 3,
                first: 2,
                end: 4,
                ..
            }
        ),
        "{err}"
    );
    write_captured_set(&sets.join("3.json"), &set_3).unwrap();

    // 5. All sets <= --through are empty (even when a later set is non-empty).
    let empty_sets = root.path().join("empty-sets");
    std::fs::create_dir_all(&empty_sets).unwrap();
    let empty_2 = CapturedSet {
        sequence: 2,
        ..empty_1.clone()
    };
    let empty_3 = CapturedSet {
        sequence: 3,
        ..empty_1.clone()
    };
    write_captured_set(&empty_sets.join("1.json"), &empty_1).unwrap();
    write_captured_set(&empty_sets.join("2.json"), &empty_2).unwrap();
    write_captured_set(&empty_sets.join("3.json"), &empty_3).unwrap();
    write_captured_set(&empty_sets.join("4.json"), &set_4).unwrap();
    let err = run_through(&work, &empty_sets, &out, 3).unwrap_err();
    assert!(
        matches!(err, AnchorsError::NoBackfillSets { sequence: 3 }),
        "{err}"
    );

    // 6. Existing lineage starting at 3 != first (2) is refused.
    let seeded_dir = root.path().join("seeded");
    let dir_writer = SnapshotDir::create(&seeded_dir).unwrap();
    seal(
        &dir_writer,
        2,
        3,
        None,
        &set_3.expected(),
        &Bodies::default(),
    )
    .unwrap();
    let err = run_through(&work, &sets, &seeded_dir, 4).unwrap_err();
    assert!(
        matches!(
            err,
            AnchorsError::LineageStartMismatch {
                found: 3,
                expected: 2,
                ..
            }
        ),
        "{err}"
    );

    // None of the refused runs issued any HTTP requests or published anything.
    assert_eq!(fixture.hit_count("/p1"), 0);
    assert_eq!(
        AnchorsRepo::open_directory(&out)
            .unwrap()
            .latest_sequence()
            .unwrap(),
        None
    );
}
