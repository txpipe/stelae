//! Sealing, validating and reading whole anchors snapshots end to end.

use std::collections::BTreeMap;

use serde_json::json;
use stelae::{
    dir::SnapshotDir,
    frame::DEFAULT_MAX_RECORD,
    inscription::{link_for, Inscription, LayerDescriptor},
    BlobIndex, Compression, Discarding, LayerReader, Limits, Profile, SnapshotReader,
    SnapshotWriter,
};
use stelae_anchors::{
    bodies_of, body_hash, compression, expected_digest, parameters, position, read_parameters,
    seal, shard_of, validate, write_layer, AnchorRecord, AnchorsProfile, Bodies, Coverage, Error,
    Expected, Kind, Position, ShardScope, COMPRESSION_LEVEL, SCHEMA_REVISION,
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

    // 2. Tampered `expected` (claims 3 instead of 2).
    let mut bad_expected = good_params.clone();
    bad_expected["coverage"]["anchors-pool"]["expected"] = json!(3);
    let report = seal_with_params(bad_expected);
    assert!(!report.is_valid());
    let off = report.first_offending.unwrap();
    assert_eq!(off.kind, Some(Kind::Pool));
    assert!(off.reason.contains("expected"), "{off}");

    // 3. Tampered `expectedDigest`.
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
    struct MissingBlobReader(Inscription);

    impl SnapshotReader for MissingBlobReader {
        type Blob = std::io::Cursor<Vec<u8>>;

        fn read_inscription(&self) -> Result<Inscription, stelae::Error> {
            Ok(self.0.clone())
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
            Err(stelae::Error::LayerNotFound {
                kind: descriptor.kind.clone(),
                diff_id: descriptor.diff_id.to_string(),
            })
        }
    }

    let (h, b) = make_body("missing-blob");
    let mut expected = Expected::default();
    expected.pools.insert(h);
    let mut bodies = Bodies::default();
    bodies.insert(Kind::Pool, h, b);

    let sealed = seal(&Discarding, MAGIC, 1, None, &expected, &bodies).unwrap();
    let err = validate(&MissingBlobReader(sealed.inscription), &expected).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::LayerNotFound { .. })),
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
