//! Sealing, validating and reading whole anchors snapshots end to end.

use std::{
    collections::BTreeMap,
    io::{self, Read},
};

use serde_json::json;
use stelae::{
    dir::SnapshotDir,
    frame::DEFAULT_MAX_RECORD,
    inscription::{link_for, Inscription, LayerDescriptor, Link},
    BlobIndex, Compression, Digest, Discarding, LayerReader, LayerSpec, Limits, Profile,
    RecordSink, SnapshotReader, SnapshotWriter,
};
use stelae_anchors::{
    bodies_of, body_hash, compression, expected_digest, parameters, position, read_parameters,
    record, seal, shard_of, validate, write_layer, AnchorRecord, AnchorsProfile, Bodies, Coverage,
    Error, Expected, Kind, Position, ShardScope, COMPRESSION_LEVEL, SCHEMA_REVISION,
};
use stelae_driver::place_layers;

const MAGIC: u64 = 2;
/// Framing overhead for a body >= 65,536 bytes: array(2) + hash head/bytes +
/// 5-byte body head.
const LARGE_FRAMING: usize = 1 + 2 + 32 + 5;

fn make_body(label: &str) -> ([u8; 32], Vec<u8>) {
    let body = format!(r#"{{"anchor":"{label}"}}"#).into_bytes();
    (body_hash(&body), body)
}

/// First `count` bodies of a numbered series landing in `shard`.
fn bodies_in_shard(prefix: &str, shard: u8, count: usize) -> Vec<([u8; 32], Vec<u8>)> {
    (0u32..)
        .map(|n| make_body(&format!("{prefix}-{n}")))
        .filter(|(hash, _)| shard_of(hash) == shard)
        .take(count)
        .collect()
}

/// Build an oversized body (> 16 MiB encoded) with a valid blake2b-256 hash.
fn oversized_body(seed: u8) -> ([u8; 32], Vec<u8>) {
    let mut body = vec![seed; DEFAULT_MAX_RECORD - LARGE_FRAMING + 1];
    body[0] = seed;
    (body_hash(&body), body)
}

#[test]
fn seal_then_validate_and_read_bodies_back() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let mut expected = Expected::default();
    let mut bodies = Bodies::default();

    // Multiple kinds and shards, plus one missing expected hash (valid: observed
    // data).
    for (kind, prefix, shard) in [
        (Kind::Proposal, "prop-hi", 0xfe),
        (Kind::Pool, "pool-hi", 0x80),
        (Kind::Pool, "pool-lo", 0x05),
        (Kind::Drep, "drep-mid", 0x40),
    ] {
        for (hash, body) in bodies_in_shard(prefix, shard, 2) {
            expected.of_mut(kind).insert(hash);
            bodies.insert(kind, hash, body);
        }
    }
    let (missing_hash, _) = make_body("pool-not-fetched");
    expected.pools.insert(missing_hash);

    // One hash shared across two kinds appears in both.
    let (shared_hash, shared_body) = make_body("shared-anchor");
    expected.pools.insert(shared_hash);
    expected.dreps.insert(shared_hash);
    bodies.insert(Kind::Pool, shared_hash, shared_body.clone());
    bodies.insert(Kind::Drep, shared_hash, shared_body);

    let sealed = seal(&repo, MAGIC, 10, None, &expected, &bodies).unwrap();

    assert_eq!(sealed.dropped_unexpected, 0);
    assert_eq!(sealed.dropped_oversized, 0);
    assert!(sealed.inscription.diff.is_empty());
    assert_eq!(sealed.inscription.sequence, 10);
    assert_eq!(
        sealed.inscription.position,
        json!({"networkMagic": MAGIC, "epoch": 10})
    );

    // Layer order: pool, drep, proposal; within each kind, shard ascending.
    let order: Vec<(Kind, u8)> = sealed
        .inscription
        .tip
        .iter()
        .map(|d| {
            let kind: Kind = d.kind.parse().unwrap();
            let shard = ShardScope::read_descriptor(MAGIC, &d.scope).unwrap().shard;
            (kind, shard)
        })
        .collect();
    let mut sorted = order.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(order, sorted);

    // Parameters match the profile schema.
    assert_eq!(
        sealed.inscription.parameters["schemas"],
        json!({
            "anchors-pool": SCHEMA_REVISION,
            "anchors-drep": SCHEMA_REVISION,
            "anchors-proposal": SCHEMA_REVISION,
        })
    );
    assert_eq!(
        read_parameters(&sealed.inscription.parameters).unwrap(),
        sealed.coverage
    );
    assert_eq!(sealed.coverage.pools.expected, 6);
    assert_eq!(sealed.coverage.pools.present, 5);
    assert_eq!(sealed.coverage.dreps.expected, 3);
    assert_eq!(sealed.coverage.dreps.present, 3);
    assert_eq!(sealed.coverage.proposals.expected, 2);
    assert_eq!(sealed.coverage.proposals.present, 2);

    // Validate and read bodies back from the directory transport.
    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let report = validate(&pulled, &expected).unwrap();
    assert!(report.is_valid(), "{:?}", report.first_offending);
    assert_eq!(
        report.position,
        Some(Position {
            network_magic: MAGIC,
            epoch: 10
        })
    );
    assert_eq!(report.coverage, sealed.coverage);
    assert_eq!(report.layers, sealed.inscription.tip.len() as u64);
    assert_eq!(report.records, 10);

    let read_back = bodies_of(&pulled).unwrap();
    assert_eq!(read_back, bodies);
}

#[test]
fn a_body_outside_the_expected_set_is_dropped_and_counted() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (exp_hash, exp_body) = make_body("expected-pool");
    let (extra_pool_h, extra_pool_b) = make_body("unexpected-pool");
    let (extra_drep_h, extra_drep_b) = make_body("unexpected-drep");

    let mut expected = Expected::default();
    expected.pools.insert(exp_hash);

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, exp_hash, exp_body.clone());
    bodies.insert(Kind::Pool, extra_pool_h, extra_pool_b);
    // Expected for pools, not for dreps -> dropped from dreps.
    bodies.insert(Kind::Drep, exp_hash, exp_body.clone());
    bodies.insert(Kind::Drep, extra_drep_h, extra_drep_b);

    let sealed = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();
    assert_eq!(sealed.dropped_unexpected, 3);
    assert_eq!(sealed.dropped_oversized, 0);
    assert_eq!(sealed.coverage.pools.present, 1);
    assert_eq!(sealed.coverage.dreps.present, 0);

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let report = validate(&pulled, &expected).unwrap();
    assert!(report.is_valid(), "{:?}", report.first_offending);

    let read_back = bodies_of(&pulled).unwrap();
    assert_eq!(read_back.len(), 1);
    assert_eq!(
        read_back.get(Kind::Pool, &exp_hash),
        Some(exp_body.as_slice())
    );
}

#[test]
fn unchanged_shards_keep_identical_diff_ids_when_one_body_changes() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let mut expected = Expected::default();
    let mut bodies = Bodies::default();
    for shard in [0x01u8, 0x02, 0x03] {
        for (hash, body) in bodies_in_shard(&format!("s{shard}"), shard, 2) {
            expected.pools.insert(hash);
            bodies.insert(Kind::Pool, hash, body);
        }
    }

    let first = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();

    // Add one new body in shard 0x02 only; shards 0x01 and 0x03 stay identical.
    let (added_hash, added_body) = bodies_in_shard("added", 0x02, 1).pop().unwrap();
    expected.pools.insert(added_hash);
    bodies.insert(Kind::Pool, added_hash, added_body);

    let prev = link_for(Some(&first.inscription), 2).unwrap();
    let second = seal(&repo, MAGIC, 2, prev, &expected, &bodies).unwrap();

    let by_shard = |inscription: &Inscription| -> BTreeMap<u8, stelae::Digest> {
        inscription
            .tip
            .iter()
            .map(|d| {
                let shard = ShardScope::read_descriptor(MAGIC, &d.scope).unwrap().shard;
                (shard, d.diff_id)
            })
            .collect()
    };
    let m1 = by_shard(&first.inscription);
    let m2 = by_shard(&second.inscription);

    assert_eq!(m1[&0x01], m2[&0x01]);
    assert_ne!(m1[&0x02], m2[&0x02]);
    assert_eq!(m1[&0x03], m2[&0x03]);
}

#[test]
fn a_tampered_coverage_fails_validation() {
    let (h1, b1) = make_body("pool-1");
    let (h2, _) = make_body("pool-2");

    let mut expected = Expected::default();
    expected.pools.insert(h1);
    expected.pools.insert(h2);

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h1, b1);

    let seal_with_params = |params: serde_json::Value| {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let (h, b) = (h1, bodies.get(Kind::Pool, &h1).unwrap().to_vec());
        let layer = write_layer(
            &repo,
            Kind::Pool,
            ShardScope::new(MAGIC, shard_of(&h)),
            COMPRESSION_LEVEL,
            [AnchorRecord::new(h, b)],
        )
        .unwrap()
        .descriptor;

        let mut inscription = Inscription::new(
            &AnchorsProfile,
            1,
            position(&Position {
                network_magic: MAGIC,
                epoch: 1,
            }),
            params,
            compression(),
        );
        place_layers(&AnchorsProfile, &mut inscription, [layer]).unwrap();
        repo.seal(&AnchorsProfile, &inscription).unwrap();
        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        validate(&pulled, &expected).unwrap()
    };

    let mut good_cov = Coverage::for_expected(&expected);
    good_cov.pools.present = 1;
    let good_params = parameters(&good_cov);

    // 1. Tampered `present` (claims 0 when layers hold 1).
    let mut bad_present = good_params.clone();
    bad_present["coverage"]["anchors-pool"]["present"] = json!(0);
    let report = seal_with_params(bad_present);
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert!(off.reason.contains("present"), "{off}");

    // 2. Over-reported `present` (claims 2 <= expected 2 when layers hold 1).
    let mut over_present = good_params.clone();
    over_present["coverage"]["anchors-pool"]["present"] = json!(2);
    let report = seal_with_params(over_present);
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert!(off.reason.contains("present"), "{off}");

    // 3. Tampered `expected` (claims 3 instead of 2).
    let mut bad_expected = good_params.clone();
    bad_expected["coverage"]["anchors-pool"]["expected"] = json!(3);
    let report = seal_with_params(bad_expected);
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert!(off.reason.contains("expected"), "{off}");

    // 4. Tampered `expectedDigest`.
    let mut bad_digest = good_params;
    bad_digest["coverage"]["anchors-pool"]["expectedDigest"] = json!("0".repeat(64));
    let report = seal_with_params(bad_digest);
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert!(off.reason.contains("expectedDigest"), "{off}");
}

#[test]
fn an_empty_kind_seals_with_zero_present_and_no_layer() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (pool_h, pool_b) = make_body("only-pool");
    let (drep_missing_h, _) = make_body("drep-missing");

    let mut expected = Expected::default();
    expected.pools.insert(pool_h);
    expected.dreps.insert(drep_missing_h);
    // proposals: completely empty (expected = 0, present = 0).

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, pool_h, pool_b);

    let sealed = seal(&repo, MAGIC, 5, None, &expected, &bodies).unwrap();
    assert_eq!(sealed.inscription.tip.len(), 1);
    assert_eq!(sealed.inscription.tip[0].kind, Kind::Pool.as_str());

    assert_eq!(sealed.coverage.dreps.expected, 1);
    assert_eq!(sealed.coverage.dreps.present, 0);
    assert_eq!(sealed.coverage.proposals.expected, 0);
    assert_eq!(sealed.coverage.proposals.present, 0);
    assert_eq!(
        hex::encode(sealed.coverage.proposals.expected_digest),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let report = validate(&pulled, &expected).unwrap();
    assert!(report.is_valid(), "{:?}", report.first_offending);
}

#[test]
fn an_oversized_body_is_left_out_counted_expected_and_leaves_no_layer_when_alone() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (big_h, big_b) = oversized_body(0x55);
    let big_shard = shard_of(&big_h);

    let mut expected = Expected::default();
    expected.pools.insert(big_h);

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, big_h, big_b.clone());

    // Alone in its shard: no layer at all, stays expected and not present.
    let sealed = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();
    assert_eq!(sealed.dropped_oversized, 1);
    assert_eq!(sealed.dropped_unexpected, 0);
    assert!(sealed.inscription.tip.is_empty());
    assert_eq!(sealed.coverage.pools.expected, 1);
    assert_eq!(sealed.coverage.pools.present, 0);
    assert_eq!(
        sealed.coverage.pools.expected_digest,
        expected_digest(&expected.pools)
    );

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    assert!(pulled.tip_manifest().is_none());
    let report = validate(&pulled, &expected).unwrap();
    assert!(report.is_valid(), "{:?}", report.first_offending);

    // Paired with a fitting body in the same shard: only the fitting body lands.
    let (fit_h, fit_b) = bodies_in_shard("fits-beside-big", big_shard, 1)
        .pop()
        .unwrap();
    expected.pools.insert(fit_h);
    bodies.insert(Kind::Pool, fit_h, fit_b.clone());

    let prev = link_for(Some(&sealed.inscription), 2).unwrap();
    let second = seal(&repo, MAGIC, 2, prev, &expected, &bodies).unwrap();
    assert_eq!(second.dropped_oversized, 1);
    assert_eq!(second.inscription.tip.len(), 1);
    assert_eq!(second.coverage.pools.expected, 2);
    assert_eq!(second.coverage.pools.present, 1);

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    assert!(validate(&pulled, &expected).unwrap().is_valid());
    let read_back = bodies_of(&pulled).unwrap();
    assert_eq!(read_back.len(), 1);
    assert_eq!(read_back.get(Kind::Pool, &fit_h), Some(fit_b.as_slice()));
}

#[test]
fn a_layer_whose_header_names_another_network_fails_validation() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (hash, body) = make_body("wrong-network");
    let mut expected = Expected::default();
    expected.pools.insert(hash);

    // Write the layer with network_magic = 999, but seal the inscription for MAGIC
    // = 2.
    let layer = write_layer(
        &repo,
        Kind::Pool,
        ShardScope::new(999, shard_of(&hash)),
        COMPRESSION_LEVEL,
        [AnchorRecord::new(hash, body)],
    )
    .unwrap()
    .descriptor;

    let mut cov = Coverage::for_expected(&expected);
    cov.pools.present = 1;
    let mut inscription = Inscription::new(
        &AnchorsProfile,
        1,
        position(&Position {
            network_magic: MAGIC,
            epoch: 1,
        }),
        parameters(&cov),
        compression(),
    );
    place_layers(&AnchorsProfile, &mut inscription, [layer]).unwrap();
    repo.seal(&AnchorsProfile, &inscription).unwrap();

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let report = validate(&pulled, &expected).unwrap();
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert_eq!(off.shard, Some(shard_of(&hash)));
    assert!(off.reason.contains("999"), "{off}");

    let err = bodies_of(&pulled).unwrap_err();
    assert!(
        matches!(
            err,
            Error::NetworkMismatch {
                kind: Kind::Pool,
                expected: MAGIC,
                found: 999,
                ..
            }
        ),
        "{err:?}"
    );
}

#[test]
fn a_snapshot_holding_no_body_seals_and_validates() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    // Case 1: empty expected set, empty bodies.
    let empty_expected = Expected::default();
    let empty_bodies = Bodies::default();
    let first = seal(&repo, MAGIC, 1, None, &empty_expected, &empty_bodies).unwrap();
    assert!(first.inscription.diff.is_empty());
    assert!(first.inscription.tip.is_empty());

    let pulled = repo.pull_sequence(&AnchorsProfile, 1).unwrap();
    assert!(pulled.tip_manifest().is_none());
    let report = validate(&pulled, &empty_expected).unwrap();
    assert!(report.is_valid(), "{:?}", report.first_offending);
    assert_eq!(report.layers, 0);
    assert_eq!(report.records, 0);
    assert!(bodies_of(&pulled).unwrap().is_empty());

    // Case 2: non-empty expected set, zero bodies held.
    let mut expected = Expected::default();
    expected.pools.insert(make_body("unfetched-1").0);
    expected.proposals.insert(make_body("unfetched-2").0);
    let prev = link_for(Some(&first.inscription), 2).unwrap();
    let second = seal(&repo, MAGIC, 2, prev, &expected, &empty_bodies).unwrap();
    assert!(second.inscription.diff.is_empty());
    assert!(second.inscription.tip.is_empty());
    assert_eq!(second.coverage.pools.expected, 1);
    assert_eq!(second.coverage.pools.present, 0);
    assert_eq!(second.coverage.proposals.expected, 1);
    assert_eq!(second.coverage.proposals.present, 0);

    let resolved = repo.resolve_latest(&AnchorsProfile).unwrap();
    assert!(resolved.tip_manifest().is_none());
    assert_eq!(resolved.chain().unwrap().inscriptions().len(), 2);
    assert!(resolved.chain().unwrap().layers().is_empty());
    assert!(validate(&resolved, &expected).unwrap().is_valid());
}

#[test]
fn an_unexpected_record_in_a_layer_fails_validation_naming_it() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (expected_h, expected_b) = make_body("expected");
    let (rogue_h, rogue_b) = make_body("rogue");

    let mut seal_expected = Expected::default();
    seal_expected.pools.insert(expected_h);
    seal_expected.pools.insert(rogue_h);

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, expected_h, expected_b);
    bodies.insert(Kind::Pool, rogue_h, rogue_b);

    // Seal with both expected, then tamper only the active set passed to validate
    // by sealing a snapshot whose coverage claims the smaller active set while
    // a layer still carries `rogue_h`.
    let mut smaller = Expected::default();
    smaller.pools.insert(expected_h);
    let (rogue_in_shard_h, rogue_in_shard_b) = bodies_in_shard("rogue", shard_of(&expected_h), 1)
        .pop()
        .unwrap();
    let mut recs = vec![
        AnchorRecord::new(expected_h, bodies.get(Kind::Pool, &expected_h).unwrap()),
        AnchorRecord::new(rogue_in_shard_h, rogue_in_shard_b),
    ];
    recs.sort_by_key(|r| r.hash);

    let layer = write_layer(
        &repo,
        Kind::Pool,
        ShardScope::new(MAGIC, shard_of(&expected_h)),
        COMPRESSION_LEVEL,
        recs,
    )
    .unwrap()
    .descriptor;

    let mut cov = Coverage::for_expected(&smaller);
    cov.pools.present = 1;
    let mut inscription = Inscription::new(
        &AnchorsProfile,
        1,
        position(&Position {
            network_magic: MAGIC,
            epoch: 1,
        }),
        parameters(&cov),
        compression(),
    );
    place_layers(&AnchorsProfile, &mut inscription, [layer]).unwrap();
    repo.seal(&AnchorsProfile, &inscription).unwrap();

    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let report = validate(&pulled, &smaller).unwrap();
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert_eq!(off.shard, Some(shard_of(&rogue_in_shard_h)));
    assert_eq!(off.hash, Some(rogue_in_shard_h));
    assert!(off.reason.contains("expected"), "{off}");
}

#[test]
fn seal_refuses_corrupt_body_before_writing_any_layer() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (good_h, good_b) = make_body("good");
    let (bad_h, _) = make_body("expected-but-corrupt");

    let mut expected = Expected::default();
    expected.pools.insert(good_h);
    expected.dreps.insert(bad_h);

    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, good_h, good_b.clone());
    bodies.insert(Kind::Drep, bad_h, b"wrong bytes".to_vec());

    let err = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap_err();
    assert!(matches!(err, Error::BodyMismatch { hash, .. } if hash == bad_h));

    // The writer has no orphan pending layers, so a clean seal succeeds right
    // after.
    bodies.dreps.remove(&bad_h);
    let sealed = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();
    assert_eq!(sealed.coverage.pools.present, 1);
    assert_eq!(sealed.coverage.dreps.present, 0);
}

/// Every anchors snapshot has an empty `diff`. Exercise sealing, pulling, and
/// resolving a multi-sequence lineage end to end on the directory transport,
/// including both tip-bearing sequences and an empty-tip sequence.
#[test]
fn empty_diff_lineage_passes_directory_manifest_and_resolve_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (p1_h, p1_b) = make_body("epoch-10-pool");
    let (d2_h, d2_b) = make_body("epoch-11-drep");

    let mut exp10 = Expected::default();
    exp10.pools.insert(p1_h);
    let mut b10 = Bodies::default();
    b10.insert(Kind::Pool, p1_h, p1_b);
    let s10 = seal(&repo, MAGIC, 10, None, &exp10, &b10).unwrap();

    let mut exp11 = Expected::default();
    exp11.dreps.insert(d2_h);
    let mut b11 = Bodies::default();
    b11.insert(Kind::Drep, d2_h, d2_b);
    let s11 = seal(
        &repo,
        MAGIC,
        11,
        link_for(Some(&s10.inscription), 11).unwrap(),
        &exp11,
        &b11,
    )
    .unwrap();

    let exp12 = Expected::default();
    let b12 = Bodies::default();
    let s12 = seal(
        &repo,
        MAGIC,
        12,
        link_for(Some(&s11.inscription), 12).unwrap(),
        &exp12,
        &b12,
    )
    .unwrap();

    // Sequence 11: empty diff, non-empty tip, resolves through sequence 10.
    let res11 = repo.resolve_sequence(&AnchorsProfile, 11).unwrap();
    assert!(res11.manifest().layers.is_empty());
    assert_eq!(res11.tip_manifest().unwrap().layers.len(), 1);
    let chain11 = res11.chain().unwrap();
    assert_eq!(
        chain11.inscriptions(),
        &[s10.inscription.clone(), s11.inscription.clone()]
    );
    assert_eq!(chain11.layers().len(), 1);
    assert!(validate(&res11, &exp11).unwrap().is_valid());
    assert_eq!(bodies_of(&res11).unwrap(), b11);

    // Sequence 12 (latest): empty diff and empty tip, resolves through 10 and 11.
    let res12 = repo.resolve_latest(&AnchorsProfile).unwrap();
    assert!(res12.manifest().layers.is_empty());
    assert!(res12.tip_manifest().is_none());
    let chain12 = res12.chain().unwrap();
    assert_eq!(
        chain12.inscriptions(),
        &[s10.inscription, s11.inscription, s12.inscription]
    );
    assert!(chain12.layers().is_empty());
    assert!(validate(&res12, &exp12).unwrap().is_valid());
    assert!(bodies_of(&res12).unwrap().is_empty());
}

/// Transport faults (`Io`, `LayerNotFound`) must return `Err` from `validate`,
/// never be reclassified as an invalid snapshot report.
#[test]
fn transport_errors_are_returned_not_classified_as_invalid_report() {
    struct FaultReader {
        inscription: Inscription,
        fault: fn(&LayerDescriptor) -> stelae::Error,
    }

    impl SnapshotReader for FaultReader {
        type Blob = io::Cursor<Vec<u8>>;

        fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
            Ok(self.inscription.clone())
        }

        fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
            Ok(BlobIndex::default())
        }

        fn compressed_size(
            &self,
            _index: &BlobIndex,
            _descriptor: &LayerDescriptor,
        ) -> Result<Option<u64>, stelae::Error> {
            Ok(None)
        }

        fn stream_layer(
            &self,
            _index: &BlobIndex,
            _profile: &dyn Profile,
            descriptor: &LayerDescriptor,
            _limits: Limits,
        ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
            Err((self.fault)(descriptor))
        }
    }

    let (h, b) = make_body("missing-blob");
    let mut expected = Expected::default();
    expected.pools.insert(h);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h, b);

    let sealed = seal(&Discarding, MAGIC, 1, None, &expected, &bodies).unwrap();

    // 1. `LayerNotFound` on `stream_layer`.
    let err = validate(
        &FaultReader {
            inscription: sealed.inscription.clone(),
            fault: |d| stelae::Error::LayerNotFound {
                kind: d.kind.clone(),
                diff_id: d.diff_id.to_string(),
            },
        },
        &expected,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::LayerNotFound { .. })),
        "{err:?}"
    );

    // 2. `stelae::Error::Io` on `stream_layer`.
    let err = validate(
        &FaultReader {
            inscription: sealed.inscription,
            fault: |_| stelae::Error::Io(io::Error::other("injected stream io")),
        },
        &expected,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::Io(_))),
        "{err:?}"
    );

    // 3. `stelae::Error::Io` mid-stream during record iteration.
    // An incompressible body ensures the compressed blob spans multiple reads
    // so `LayerReader::new` reads the header before the injected I/O error fires.
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let big_body: Vec<u8> = (0..512 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let big_hash = body_hash(&big_body);
    let mut big_expected = Expected::default();
    big_expected.pools.insert(big_hash);
    let mut big_bodies = Bodies::default();
    big_bodies.insert(Kind::Pool, big_hash, big_body);

    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
    let big_sealed = seal(&repo, MAGIC, 1, None, &big_expected, &big_bodies).unwrap();
    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let blob_digest = pulled
        .blob_index()
        .unwrap()
        .blob_for(&big_sealed.inscription.tip[0].diff_id)
        .unwrap();
    let compressed = std::fs::read(repo.blob_path(&blob_digest)).unwrap();
    assert!(compressed.len() > 256 * 1024);

    struct MidStreamIoBlob {
        bytes: Vec<u8>,
        pos: usize,
        fail_after: usize,
    }

    impl Read for MidStreamIoBlob {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.pos >= self.fail_after {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "mid-stream io"));
            }
            let remaining = (self.fail_after - self.pos).min(buf.len());
            buf[..remaining].copy_from_slice(&self.bytes[self.pos..self.pos + remaining]);
            self.pos += remaining;
            Ok(remaining)
        }
    }

    struct MidStreamIoReader {
        inscription: Inscription,
        compressed: Vec<u8>,
        fail_after: usize,
    }

    impl SnapshotReader for MidStreamIoReader {
        type Blob = MidStreamIoBlob;

        fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
            Ok(self.inscription.clone())
        }

        fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
            Ok(BlobIndex::default())
        }

        fn compressed_size(
            &self,
            _index: &BlobIndex,
            _descriptor: &LayerDescriptor,
        ) -> Result<Option<u64>, stelae::Error> {
            Ok(Some(self.compressed.len() as u64))
        }

        fn stream_layer(
            &self,
            _index: &BlobIndex,
            profile: &dyn Profile,
            descriptor: &LayerDescriptor,
            limits: Limits,
        ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
            let blob = MidStreamIoBlob {
                bytes: self.compressed.clone(),
                pos: 0,
                fail_after: self.fail_after,
            };
            LayerReader::new(blob, profile, descriptor, limits)
        }
    }

    let reader = MidStreamIoReader {
        inscription: big_sealed.inscription,
        compressed,
        fail_after: 64 * 1024,
    };
    // Confirm `LayerReader::new` succeeds so the I/O error fires during iteration.
    assert!(reader
        .stream_layer(
            &BlobIndex::default(),
            &AnchorsProfile,
            &reader.inscription.tip[0],
            stelae_anchors::layer::limits(),
        )
        .is_ok());
    let err = validate(&reader, &big_expected).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::Io(_))),
        "{err:?}"
    );
}

#[test]
fn validate_refuses_non_empty_diff_wrong_epoch_and_unsorted_tip() {
    let (h1, b1) = bodies_in_shard("ord-a", 0x01, 1).pop().unwrap();
    let (h2, b2) = bodies_in_shard("ord-b", 0x02, 1).pop().unwrap();

    let mut expected = Expected::default();
    expected.pools.insert(h1);
    expected.pools.insert(h2);

    let mut cov = Coverage::for_expected(&expected);
    cov.pools.present = 2;

    let build = |mut inscription: Inscription| {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let l1 = write_layer(
            &repo,
            Kind::Pool,
            ShardScope::new(MAGIC, 0x01),
            COMPRESSION_LEVEL,
            [AnchorRecord::new(h1, b1.clone())],
        )
        .unwrap()
        .descriptor;
        let l2 = write_layer(
            &repo,
            Kind::Pool,
            ShardScope::new(MAGIC, 0x02),
            COMPRESSION_LEVEL,
            [AnchorRecord::new(h2, b2.clone())],
        )
        .unwrap()
        .descriptor;
        if inscription.diff.is_empty() && inscription.tip.is_empty() {
            inscription.tip = vec![l2, l1];
        } else if !inscription.diff.is_empty() {
            inscription.diff = vec![l1];
            inscription.tip = vec![l2];
        } else {
            inscription.tip = vec![l1, l2];
        }
        repo.seal(&AnchorsProfile, &inscription).unwrap();
        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        validate(&pulled, &expected).unwrap()
    };

    // Out-of-order tip (shard 0x02 before shard 0x01).
    let unsorted = Inscription::new(
        &AnchorsProfile,
        1,
        position(&Position {
            network_magic: MAGIC,
            epoch: 1,
        }),
        parameters(&cov),
        compression(),
    );
    let report = build(unsorted);
    assert!(!report.is_valid());
    assert!(
        report.first_offending.unwrap().reason.contains("ordered"),
        "expected ordering refusal"
    );

    // Non-empty diff.
    let mut with_diff = Inscription::new(
        &AnchorsProfile,
        1,
        position(&Position {
            network_magic: MAGIC,
            epoch: 1,
        }),
        parameters(&cov),
        compression(),
    );
    with_diff.diff.push(LayerDescriptor {
        kind: Kind::Pool.to_string(),
        media_type: Kind::Pool.media_type(),
        diff_id: stelae::Digest::from_bytes([0; 32]),
        records: 2,
        uncompressed_size: 1,
        scope: json!({"shard": 1}),
    });
    let report = build(with_diff);
    assert!(!report.is_valid());
    assert!(
        report.first_offending.unwrap().reason.contains("diff"),
        "expected non-empty diff refusal"
    );

    // position.epoch != sequence.
    let mut wrong_epoch = Inscription::new(
        &AnchorsProfile,
        2,
        position(&Position {
            network_magic: MAGIC,
            epoch: 1,
        }),
        parameters(&cov),
        compression(),
    );
    wrong_epoch.tip.push(LayerDescriptor {
        kind: Kind::Pool.to_string(),
        media_type: Kind::Pool.media_type(),
        diff_id: stelae::Digest::from_bytes([0; 32]),
        records: 2,
        uncompressed_size: 1,
        scope: json!({"shard": 1}),
    });
    let report = build(wrong_epoch);
    assert!(!report.is_valid());
    assert!(
        report.first_offending.unwrap().reason.contains("epoch"),
        "expected epoch mismatch refusal"
    );

    // Compression helper matches profile constant.
    assert_eq!(
        compression(),
        Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        }
    );
}

#[test]
fn seal_refuses_non_contiguous_previous_link() {
    let expected = Expected::default();
    let bodies = Bodies::default();
    let dummy_digest = Digest::from_bytes([0x11; 32]);

    for (epoch, prev_seq) in [(3, 1), (1, u64::MAX), (2, 2), (2, 5)] {
        let prev = Some(Link {
            sequence: prev_seq,
            inscription_digest: dummy_digest,
        });
        let err = seal(&Discarding, MAGIC, epoch, prev, &expected, &bodies).unwrap_err();
        assert!(
            matches!(err, Error::Lineage { sequence, .. } if sequence == epoch),
            "epoch={epoch}, prev_seq={prev_seq}: {err:?}"
        );
    }
}

/// Layer-level payload defects (wrong-profile header, corrupt body, wrong
/// shard, out-of-order records, corrupt blob bytes) must surface from
/// `validate` as `Ok(Report)` with `first_offending` populated, never `Err`.
#[test]
fn validate_reports_layer_payload_defects_instead_of_returning_err() {
    struct OtherProfile;
    impl Profile for OtherProfile {
        fn name(&self) -> &str {
            "io.txpipe.cardano.blocks"
        }
        fn version(&self) -> u64 {
            1
        }
        fn kinds(&self) -> &[&str] {
            &["anchors-pool"]
        }
        fn layer_media_type(&self, kind: &str) -> Result<String, stelae::Error> {
            Ok(format!("application/vnd.cardano.stelae.{kind}.v1+zstd"))
        }
        fn tag_for_sequence(&self, sequence: u64) -> Result<String, stelae::Error> {
            Ok(format!("epoch-{sequence}"))
        }
    }

    let seal_raw = |repo: &SnapshotDir,
                    profile: &dyn Profile,
                    shard: u8,
                    records: &[stelae::CanonicalCbor],
                    expected: &Expected,
                    present: u64| {
        let scope = ShardScope::new(MAGIC, shard);
        let spec = LayerSpec::new(
            Kind::Pool.as_str(),
            scope.header().unwrap(),
            scope.descriptor(),
        );
        let mut sink = repo.layer_sink(profile, &spec, COMPRESSION_LEVEL).unwrap();
        for rec in records {
            sink.write_record(rec).unwrap();
        }
        let written = sink.finish().unwrap();

        let mut cov = Coverage::for_expected(expected);
        cov.pools.present = present;
        let mut inscription = Inscription::new(
            &AnchorsProfile,
            1,
            position(&Position {
                network_magic: MAGIC,
                epoch: 1,
            }),
            parameters(&cov),
            compression(),
        );
        place_layers(&AnchorsProfile, &mut inscription, [written.descriptor]).unwrap();
        repo.seal(&AnchorsProfile, &inscription).unwrap();
        written.digests.blob_digest
    };

    // 1. Layer header names another profile (`stelae::Error::UnknownProfile`).
    {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let (h, b) = make_body("other-profile");
        let mut expected = Expected::default();
        expected.pools.insert(h);
        let rec = record::encode(&AnchorRecord::new(h, b)).unwrap();
        seal_raw(&repo, &OtherProfile, shard_of(&h), &[rec], &expected, 1);

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid());
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(shard_of(&h)));
        assert_eq!(off.hash, None);
    }

    // 2. Corrupt body (`Error::BodyMismatch`) carries `off.hash`.
    {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let (h, _) = make_body("corrupt-body");
        let mut expected = Expected::default();
        expected.pools.insert(h);
        let rec = record::encode(&AnchorRecord::new(h, b"tampered".to_vec())).unwrap();
        seal_raw(&repo, &AnchorsProfile, shard_of(&h), &[rec], &expected, 1);

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid());
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(shard_of(&h)));
        assert_eq!(off.hash, Some(h));
    }

    // 3. Wrong-shard record (`Error::WrongShard`) carries `off.hash`.
    {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let (h, b) = make_body("wrong-shard");
        let wrong_shard = shard_of(&h).wrapping_add(1);
        let mut expected = Expected::default();
        expected.pools.insert(h);
        let rec = record::encode(&AnchorRecord::new(h, b)).unwrap();
        seal_raw(&repo, &AnchorsProfile, wrong_shard, &[rec], &expected, 1);

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid());
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(wrong_shard));
        assert_eq!(off.hash, Some(h));
    }

    // 4. Out-of-order records (`Error::OutOfOrder`) carries `off.hash`.
    {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let mut pair = bodies_in_shard("unordered", 0x07, 2);
        pair.sort_by_key(|(h, _)| *h);
        let (lo_h, lo_b) = pair.remove(0);
        let (hi_h, hi_b) = pair.remove(0);
        let mut expected = Expected::default();
        expected.pools.insert(lo_h);
        expected.pools.insert(hi_h);
        let recs = vec![
            record::encode(&AnchorRecord::new(hi_h, hi_b)).unwrap(),
            record::encode(&AnchorRecord::new(lo_h, lo_b)).unwrap(),
        ];
        seal_raw(&repo, &AnchorsProfile, 0x07, &recs, &expected, 2);

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid());
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(0x07));
        assert_eq!(off.hash, Some(lo_h));
    }

    // 5. Corrupt compressed blob bytes (`stelae::Error::LayerMismatch`).
    {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let (h, b) = make_body("corrupt-zstd");
        let mut expected = Expected::default();
        expected.pools.insert(h);
        let rec = record::encode(&AnchorRecord::new(h, b)).unwrap();
        let blob_digest = seal_raw(&repo, &AnchorsProfile, shard_of(&h), &[rec], &expected, 1);
        std::fs::write(repo.blob_path(&blob_digest), b"not a zstd frame").unwrap();

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid());
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(shard_of(&h)));
        assert_eq!(off.hash, None);
    }
}

#[test]
fn validate_and_bodies_of_refuse_wrong_layer_media_type() {
    let (h, b) = make_body("media-type");
    let mut expected = Expected::default();
    expected.pools.insert(h);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h, b.clone());

    for bad_mt in [
        "application/vnd.cardano.stelae.anchors-pool.v2+zstd",
        "application/vnd.cardano.stelae.anchors-pool.v1+gzip",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();
        let mut layer = write_layer(
            &repo,
            Kind::Pool,
            ShardScope::new(MAGIC, shard_of(&h)),
            COMPRESSION_LEVEL,
            [AnchorRecord::new(h, b.clone())],
        )
        .unwrap()
        .descriptor;
        layer.media_type = bad_mt.to_owned();

        let mut cov = Coverage::for_expected(&expected);
        cov.pools.present = 1;
        let mut inscription = Inscription::new(
            &AnchorsProfile,
            1,
            position(&Position {
                network_magic: MAGIC,
                epoch: 1,
            }),
            parameters(&cov),
            compression(),
        );
        place_layers(&AnchorsProfile, &mut inscription, [layer]).unwrap();
        repo.seal(&AnchorsProfile, &inscription).unwrap();

        let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
        let report = validate(&pulled, &expected).unwrap();
        assert!(!report.is_valid(), "{bad_mt}");
        let off = report.first_offending.unwrap();
        assert_eq!(off.kind, Some(Kind::Pool));
        assert_eq!(off.shard, Some(shard_of(&h)));

        let err = bodies_of(&pulled).unwrap_err();
        assert!(
            matches!(err, Error::Stelae(stelae::Error::InvalidMediaType { .. })),
            "{bad_mt}: {err:?}"
        );
    }
}

struct InMemorySnapshot {
    inscription: Inscription,
    blob: Vec<u8>,
}

impl SnapshotReader for InMemorySnapshot {
    type Blob = io::Cursor<Vec<u8>>;

    fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
        Ok(self.inscription.clone())
    }

    fn blob_index(&self) -> Result<BlobIndex, stelae::Error> {
        Ok(BlobIndex::default())
    }

    fn compressed_size(
        &self,
        _index: &BlobIndex,
        _descriptor: &LayerDescriptor,
    ) -> Result<Option<u64>, stelae::Error> {
        Ok(Some(self.blob.len() as u64))
    }

    fn stream_layer(
        &self,
        _index: &BlobIndex,
        profile: &dyn Profile,
        descriptor: &LayerDescriptor,
        limits: Limits,
    ) -> Result<LayerReader<Self::Blob>, stelae::Error> {
        LayerReader::new(
            io::Cursor::new(self.blob.clone()),
            profile,
            descriptor,
            limits,
        )
    }
}

#[test]
fn validate_and_bodies_of_catch_layer_finish_mismatches() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (h, b) = make_body("finish-check");
    let mut expected = Expected::default();
    expected.pools.insert(h);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h, b);

    let sealed = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();
    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let blob_digest = pulled
        .blob_index()
        .unwrap()
        .blob_for(&sealed.inscription.tip[0].diff_id)
        .unwrap();
    let blob = std::fs::read(repo.blob_path(&blob_digest)).unwrap();

    // 1. Forged `diff_id`: records iterate cleanly; only `reader.finish()` fails.
    let mut wrong_diff = sealed.inscription.clone();
    let mut bytes = *wrong_diff.tip[0].diff_id.as_bytes();
    bytes[0] ^= 0xff;
    wrong_diff.tip[0].diff_id = Digest::from_bytes(bytes);
    let snap = InMemorySnapshot {
        inscription: wrong_diff,
        blob: blob.clone(),
    };
    let report = validate(&snap, &expected).unwrap();
    assert!(!report.is_valid());
    assert!(matches!(
        bodies_of(&snap).unwrap_err(),
        Error::Stelae(stelae::Error::DigestMismatch { .. })
    ));

    // 2. Forged `records` count: `diff_id` and `uncompressed_size` match; only
    //    `reader.finish()` catches the extra record count.
    let mut wrong_count = sealed.inscription;
    wrong_count.tip[0].records += 1;
    let snap = InMemorySnapshot {
        inscription: wrong_count,
        blob,
    };
    let report = validate(&snap, &expected).unwrap();
    assert!(!report.is_valid());
    assert!(matches!(
        bodies_of(&snap).unwrap_err(),
        Error::Stelae(stelae::Error::LayerMismatch { .. })
    ));
}

#[test]
fn bodies_of_enforces_inscription_parameters_and_forward_compatibility() {
    let dir = tempfile::tempdir().unwrap();
    let repo = SnapshotDir::create(dir.path().join("anchors")).unwrap();

    let (h, b) = make_body("pool-known");
    let mut expected = Expected::default();
    expected.pools.insert(h);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h, b.clone());

    let sealed = seal(&repo, MAGIC, 1, None, &expected, &bodies).unwrap();
    let pulled = repo.pull_latest(&AnchorsProfile).unwrap();
    let blob_digest = pulled
        .blob_index()
        .unwrap()
        .blob_for(&sealed.inscription.tip[0].diff_id)
        .unwrap();
    let blob = std::fs::read(repo.blob_path(&blob_digest)).unwrap();

    let wrap = |inscription| InMemorySnapshot {
        inscription,
        blob: blob.clone(),
    };

    // 1. Non-empty `diff` is refused.
    let mut with_diff = sealed.inscription.clone();
    with_diff.diff = with_diff.tip.split_off(0);
    let err = bodies_of(&wrap(with_diff)).unwrap_err();
    assert!(
        matches!(err, Error::MalformedInscription { ref field, .. } if field == "diff"),
        "{err:?}"
    );

    // 2. Wrong profile is refused.
    let mut wrong_profile = sealed.inscription.clone();
    wrong_profile.profile.name = "io.txpipe.cardano.blocks".to_owned();
    let err = bodies_of(&wrap(wrong_profile)).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::UnknownProfile { .. })),
        "{err:?}"
    );

    // 3. Future v1 optional unknown kind is skipped by `bodies_of` and refused by
    //    `validate`.
    let mut with_optional = sealed.inscription.clone();
    with_optional.tip.push(LayerDescriptor {
        kind: "anchors-constitution".to_owned(),
        media_type: "application/vnd.cardano.stelae.anchors-constitution.v1+zstd".to_owned(),
        diff_id: Digest::from_bytes([0xaa; 32]),
        records: 2,
        uncompressed_size: 64,
        scope: json!({"shard": 0}),
    });
    with_optional.parameters["schemas"]["anchors-constitution"] = json!(1);
    with_optional.parameters["coverage"]["anchors-constitution"] = json!({
        "expected": 1,
        "expectedDigest": "0".repeat(64),
        "present": 1,
    });
    let optional_snap = wrap(with_optional.clone());
    let read_back = bodies_of(&optional_snap).unwrap();
    assert_eq!(read_back, bodies);
    assert!(!validate(&optional_snap, &expected).unwrap().is_valid());

    // 4. Future v1 required unknown kind (`required: true`) is refused, naming both
    //    kind and scope.
    let mut with_required = with_optional;
    with_required.tip.last_mut().unwrap().scope = json!({"shard": 0, "required": true});
    let err = bodies_of(&wrap(with_required)).unwrap_err();
    assert!(
        matches!(
            err,
            Error::RequiredUnknownLayer { ref kind, ref scope }
                if kind == "anchors-constitution" && scope["required"] == json!(true)
        ),
        "{err:?}"
    );

    // 5. Retired known kind (`schemas["anchors-pool"] = 0`) is refused.
    let mut retired = sealed.inscription.clone();
    retired.parameters["schemas"]["anchors-pool"] = json!(0);
    let err = bodies_of(&wrap(retired)).unwrap_err();
    assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");

    // 6. Missing `parameters` is refused.
    let mut no_params = sealed.inscription.clone();
    no_params.parameters = json!({});
    let err = bodies_of(&wrap(no_params)).unwrap_err();
    assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");

    // 7. Mismatched `position.epoch != sequence` is refused.
    let mut wrong_epoch = sealed.inscription.clone();
    wrong_epoch.sequence = 2;
    let err = bodies_of(&wrap(wrong_epoch)).unwrap_err();
    assert!(
        matches!(err, Error::MalformedInscription { ref field, .. } if field == "position.epoch"),
        "{err:?}"
    );

    // 8. Mismatched `coverage.present` (both under- and over-reported) is refused.
    let mut under_present = sealed.inscription.clone();
    under_present.parameters["coverage"]["anchors-pool"]["present"] = json!(0);
    let err = bodies_of(&wrap(under_present)).unwrap_err();
    assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");

    let mut over_present = sealed.inscription.clone();
    over_present.parameters["coverage"]["anchors-pool"]["expected"] = json!(2);
    over_present.parameters["coverage"]["anchors-pool"]["present"] = json!(2);
    let err = bodies_of(&wrap(over_present)).unwrap_err();
    assert!(matches!(err, Error::MalformedInscription { .. }), "{err:?}");

    // 9. Structurally invalid inscription (bypassing `Inscription::parse`) is
    //    caught by `inscription.validate()`.
    let mut bad_schema = sealed.inscription.clone();
    bad_schema.schema = 99;
    let err = bodies_of(&wrap(bad_schema)).unwrap_err();
    assert!(
        matches!(
            err,
            Error::Stelae(stelae::Error::UnsupportedSchema { found: 99 })
        ),
        "{err:?}"
    );

    let mut dup_layer = sealed.inscription;
    let first = dup_layer.tip[0].clone();
    dup_layer.tip.push(first);
    let err = bodies_of(&wrap(dup_layer)).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::DuplicateLayer { .. })),
        "{err:?}"
    );
}
