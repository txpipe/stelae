//! An anchors layer end to end: the profile's names against the protocol's
//! rules, a pinned golden, and a write and read through a directory.

use std::fs::File;

use stelae::{
    dir::SnapshotDir,
    frame::DEFAULT_MAX_RECORD,
    profile::{checked_layer_media_type, checked_tag_for_sequence, validate_profile_name},
    CanonicalCbor, Compression, Discarding, Inscription, LayerHeader, LayerSpec, MediaType,
    Profile, RecordSink, SeqReader, SnapshotReader, SnapshotWriter, WrittenLayer,
};
use stelae_anchors::{
    body_hash, position, read_layer, record, shard_of, write_layer, AnchorRecord, AnchorsProfile,
    AnchorsReader, AnchorsWriter, Error, Kind, Position, ShardScope, COMPRESSION_LEVEL, KINDS,
    PROFILE_NAME,
};
use stelae_driver::place_layers;

const SHARD: u8 = 0x2a;

/// Preview's magic and one shard.
fn scope() -> ShardScope {
    ShardScope::new(2, SHARD)
}

/// The first `count` files of a numbered series that fall in `shard`, sorted
/// by hash.
fn records(shard: u8, count: usize) -> Vec<AnchorRecord> {
    let mut records: Vec<_> = (0u32..)
        .map(|n| format!(r#"{{"name":"anchor {n}"}}"#).into_bytes())
        .map(|body| AnchorRecord::new(body_hash(&body), body))
        .filter(|record| shard_of(&record.hash) == shard)
        .take(count)
        .collect();
    records.sort_by_key(|record| record.hash);

    records
}

fn fixture() -> Vec<AnchorRecord> {
    records(SHARD, 3)
}

fn reversed() -> Vec<AnchorRecord> {
    fixture().into_iter().rev().collect()
}

/// One record twice in a row.
fn repeated() -> Vec<AnchorRecord> {
    let first = fixture().remove(0);
    vec![first.clone(), first]
}

/// A valid record followed by one whose body was replaced.
fn replaced() -> Vec<AnchorRecord> {
    let mut records = fixture();
    records[1].body = b"not the file".to_vec();
    records
}

/// A valid record followed by a valid record of the next shard.
fn strayed() -> Vec<AnchorRecord> {
    let mut records = records(SHARD, 1);
    records.extend(self::records(SHARD + 1, 1));
    records
}

fn write(records: Vec<AnchorRecord>) -> Result<WrittenLayer, Error> {
    write_layer(&Discarding, Kind::Pool, scope(), COMPRESSION_LEVEL, records)
}

#[test]
fn the_profile_names_pass_the_protocol_rules() {
    let profile = AnchorsProfile;

    validate_profile_name(profile.name()).unwrap();
    assert_eq!(profile.name(), PROFILE_NAME);
    assert_eq!(profile.version(), 1);
    assert_eq!(
        profile.kinds(),
        &["anchors-pool", "anchors-drep", "anchors-proposal"]
    );
    assert_eq!(profile.max_record(), 16 * 1024 * 1024);

    for kind in KINDS {
        let media_type = checked_layer_media_type(&profile, kind).unwrap();
        assert_eq!(
            media_type,
            format!("application/vnd.cardano.stelae.{kind}.v1+zstd")
        );
        assert_eq!(MediaType::parse(&media_type).unwrap().vendor, "cardano");
    }
    assert!(checked_layer_media_type(&profile, "blocks").is_err());

    for (sequence, tag) in [(0, "epoch-0"), (667, "epoch-667")] {
        assert_eq!(checked_tag_for_sequence(&profile, sequence).unwrap(), tag);
    }
}

/// The layer's identity for a fixed input. A change here is a format change.
#[test]
fn the_golden_layer_keeps_its_diff_id() {
    let descriptor = write(fixture()).unwrap().descriptor;

    assert_eq!(descriptor.kind, "anchors-pool");
    assert_eq!(descriptor.media_type, Kind::Pool.media_type());
    assert_eq!(descriptor.records, 4);
    assert_eq!(descriptor.scope, serde_json::json!({"shard": 42}));
    assert_eq!(descriptor.uncompressed_size, GOLDEN_SIZE);
    assert_eq!(descriptor.diff_id.to_string(), GOLDEN_DIFF_ID);
}

/// Computed outside this crate, from the CBOR bytes of the header and the
/// three records.
const GOLDEN_DIFF_ID: &str =
    "sha256:75b8fc183fb9fefa66c508dbbd052e3fc7406b59d3551cf2197378c80fa7cd7c";
const GOLDEN_SIZE: u64 = 206;

#[test]
fn the_same_records_make_the_same_layer() {
    let first = write(fixture()).unwrap();
    assert_eq!(write(fixture()).unwrap(), first);

    let fewer = write(records(SHARD, 2)).unwrap();
    assert_ne!(fewer.descriptor.diff_id, first.descriptor.diff_id);

    // The kind is inside the identity: one file set under two kinds is two
    // layers.
    let drep = write_layer(
        &Discarding,
        Kind::Drep,
        scope(),
        COMPRESSION_LEVEL,
        fixture(),
    )
    .unwrap();
    assert_ne!(drep.descriptor.diff_id, first.descriptor.diff_id);
}

#[test]
fn a_layer_reads_back_as_written() {
    for kind in Kind::ALL {
        let dir = tempfile::tempdir().unwrap();
        let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();

        let written = write_layer(&snapshot, kind, scope(), COMPRESSION_LEVEL, fixture()).unwrap();

        let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
        let mut reader = AnchorsReader::open(blob, &written.descriptor).unwrap();

        assert_eq!(reader.kind(), kind);
        assert_eq!(reader.scope(), &scope());

        let read: Vec<_> = reader.by_ref().collect::<Result<_, _>>().unwrap();
        assert_eq!(read, fixture());
        assert_eq!(reader.finish().unwrap(), written.digests);
    }
}

/// A published snapshot read through `read_layer`, its layers placed by the
/// profile.
#[test]
fn a_snapshot_is_read_layer_by_layer() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();

    let expected = [
        (Kind::Pool, 0x00, records(0x00, 2)),
        (Kind::Pool, 0xff, records(0xff, 1)),
        (Kind::Proposal, 0x00, records(0x00, 1)),
    ];
    let layers: Vec<_> = expected
        .iter()
        .map(|(kind, shard, records)| {
            let scope = ShardScope::new(2, *shard);
            write_layer(
                &snapshot,
                *kind,
                scope,
                COMPRESSION_LEVEL,
                records.to_owned(),
            )
            .unwrap()
            .descriptor
        })
        .collect();

    let at = Position {
        network_magic: 2,
        epoch: 7,
    };
    let compression = Compression {
        algo: "zstd".to_owned(),
        level: COMPRESSION_LEVEL as i64,
    };
    let mut inscription = Inscription::new(
        &AnchorsProfile,
        7,
        position(&at),
        serde_json::json!({}),
        compression,
    );
    place_layers(&AnchorsProfile, &mut inscription, layers).unwrap();
    assert!(inscription.diff.is_empty());
    snapshot.seal(&AnchorsProfile, &inscription).unwrap();

    let pulled = snapshot.pull_latest(&AnchorsProfile).unwrap();
    let index = pulled.blob_index().unwrap();
    let tip = pulled.read_inscription().unwrap().tip;
    assert_eq!(tip.len(), expected.len());

    for (descriptor, (kind, shard, records)) in tip.iter().zip(expected) {
        let mut reader = read_layer(&pulled, &index, descriptor).unwrap();
        assert_eq!((reader.kind(), reader.scope().shard), (kind, shard));

        let read: Vec<_> = reader.by_ref().collect::<Result<_, _>>().unwrap();
        assert_eq!(read, records);
        reader.finish().unwrap();
    }
}

/// A blob with no registry, inscription or descriptor beside it still says
/// what it holds.
#[test]
fn a_detached_blob_names_its_profile_kind_network_and_shard() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();
    let written =
        write_layer(&snapshot, Kind::Drep, scope(), COMPRESSION_LEVEL, fixture()).unwrap();

    let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
    let bytes = zstd::decode_all(blob).unwrap();
    let mut sequence = SeqReader::new(&bytes);

    let header = LayerHeader::decode(sequence.next().unwrap().unwrap()).unwrap();
    assert_eq!(header.profile, PROFILE_NAME);
    assert_eq!(header.kind.parse::<Kind>().unwrap(), Kind::Drep);
    assert_eq!(
        ShardScope::read_header(header.scope.as_bytes()).unwrap(),
        scope()
    );

    let read: Vec<_> = sequence
        .map(|bytes| record::decode(bytes.unwrap()).unwrap())
        .collect();
    assert_eq!(read, fixture());
}

#[test]
fn the_writer_refuses_what_a_reader_would() {
    for records in [reversed(), repeated()] {
        let err = write(records).unwrap_err();
        assert!(matches!(err, Error::OutOfOrder { .. }), "{err:?}");
    }

    let err = write(replaced()).unwrap_err();
    assert!(matches!(err, Error::BodyMismatch { .. }), "{err:?}");

    let err = write(strayed()).unwrap_err();
    assert!(
        matches!(err, Error::WrongShard { shard: SHARD, .. }),
        "{err:?}"
    );

    let err = write(vec![]).unwrap_err();
    assert!(
        matches!(
            err,
            Error::EmptyLayer {
                kind: Kind::Pool,
                shard: SHARD
            }
        ),
        "{err:?}"
    );
}

/// A caller may skip a refused record and carry on.
#[test]
fn a_refused_record_leaves_the_layer_as_it_was() {
    let [first, second, third] = <[_; 3]>::try_from(fixture()).unwrap();
    let mut replaced = second.clone();
    replaced.body = b"not the file".to_vec();

    let mut layer =
        AnchorsWriter::open(&Discarding, Kind::Pool, scope(), COMPRESSION_LEVEL).unwrap();
    layer.push(&first).unwrap();
    layer.push(&replaced).unwrap_err();
    layer.push(&first).unwrap_err();
    layer.push(&second).unwrap();
    layer.push(&third).unwrap();

    assert_eq!(layer.finish().unwrap(), write(fixture()).unwrap());
}

/// The ceiling is on the encoded record: the body's 5-byte and the hash's
/// 2-byte CBOR heads and the array's own byte count against it.
const FRAMING: usize = 1 + 2 + 32 + 5;

#[test]
fn a_record_over_the_ceiling_is_refused() {
    for (len, fits) in [
        (DEFAULT_MAX_RECORD - FRAMING, true),
        (DEFAULT_MAX_RECORD - FRAMING + 1, false),
    ] {
        let body = vec![0; len];
        let record = AnchorRecord::new(body_hash(&body), body);
        let scope = ShardScope::new(2, shard_of(&record.hash));
        let written = write_layer(&Discarding, Kind::Pool, scope, 1, [record]);

        match written {
            Ok(_) => assert!(fits, "{len}"),
            Err(Error::Stelae(stelae::Error::RecordTooLarge { .. })) => assert!(!fits, "{len}"),
            Err(other) => panic!("{len}: {other:?}"),
        }
    }
}

/// The profile as a writer with no record ceiling would implement it.
struct Unbounded;

impl Profile for Unbounded {
    fn name(&self) -> &str {
        AnchorsProfile.name()
    }

    fn version(&self) -> u64 {
        AnchorsProfile.version()
    }

    fn kinds(&self) -> &[&str] {
        AnchorsProfile.kinds()
    }

    fn layer_media_type(&self, kind: &str) -> Result<String, stelae::Error> {
        AnchorsProfile.layer_media_type(kind)
    }

    fn tag_for_sequence(&self, sequence: u64) -> Result<String, stelae::Error> {
        AnchorsProfile.tag_for_sequence(sequence)
    }

    fn max_record(&self) -> usize {
        usize::MAX
    }
}

/// A reader takes the largest record a writer may write, and refuses a larger
/// one that some other writer let through.
#[test]
fn the_reader_holds_the_writers_ceiling() {
    for (len, fits) in [
        (DEFAULT_MAX_RECORD - FRAMING, true),
        (DEFAULT_MAX_RECORD - FRAMING + 1, false),
    ] {
        let body = vec![0; len];
        let record = AnchorRecord::new(body_hash(&body), body);
        let scope = ShardScope::new(2, shard_of(&record.hash));

        let dir = tempfile::tempdir().unwrap();
        let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();
        let spec = scope.layer_spec(Kind::Pool).unwrap();
        let mut sink = snapshot.layer_sink(&Unbounded, &spec, 1).unwrap();
        sink.write_record(&record::encode(&record).unwrap())
            .unwrap();
        let written = sink.finish().unwrap();

        let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
        let read = AnchorsReader::open(blob, &written.descriptor).and_then(AnchorsReader::finish);

        match read {
            Ok(_) => assert!(fits, "{len}"),
            Err(Error::Stelae(stelae::Error::RecordTooLarge { .. })) => assert!(!fits, "{len}"),
            Err(other) => panic!("{len}: {other:?}"),
        }
    }
}

/// A layer some other writer produced through a raw sink, skipping the
/// profile's checks. Returns the reader over it.
fn raw_layer(
    header: ShardScope,
    descriptor: serde_json::Value,
    records: &[CanonicalCbor],
) -> Result<AnchorsReader<File>, Error> {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();

    let spec = LayerSpec::new(Kind::Pool.as_str(), header.header().unwrap(), descriptor);
    let mut sink = snapshot
        .layer_sink(&AnchorsProfile, &spec, COMPRESSION_LEVEL)
        .unwrap();
    for record in records {
        sink.write_record(record).unwrap();
    }
    let written = sink.finish().unwrap();

    // The open file outlives the directory.
    let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
    AnchorsReader::open(blob, &written.descriptor)
}

fn encoded(records: &[AnchorRecord]) -> Vec<CanonicalCbor> {
    records.iter().map(|r| record::encode(r).unwrap()).collect()
}

/// Each layer's second record is the bad one. It is refused on read and by
/// `finish`, however little of the layer was iterated, and a layer that failed
/// cannot then be confirmed.
#[test]
fn the_reader_refuses_a_bad_record_wherever_it_is_met() {
    let not_an_anchor = stelae::frame::encode(|e| {
        e.array(1)?.bytes(&[0; 32])?;
        Ok(())
    })
    .unwrap();
    let mut malformed = encoded(&records(SHARD, 1));
    malformed.push(not_an_anchor);

    type Expected = fn(&Error) -> bool;
    let cases: [(Vec<CanonicalCbor>, Expected); 5] = [
        (encoded(&reversed()), |e| {
            matches!(e, Error::OutOfOrder { .. })
        }),
        (encoded(&repeated()), |e| {
            matches!(e, Error::OutOfOrder { .. })
        }),
        (encoded(&replaced()), |e| {
            matches!(e, Error::BodyMismatch { .. })
        }),
        (encoded(&strayed()), |e| {
            matches!(e, Error::WrongShard { shard: SHARD, .. })
        }),
        (malformed, |e| matches!(e, Error::MalformedRecord(_))),
    ];

    for (records, expected) in cases {
        let open = || raw_layer(scope(), scope().descriptor(), &records).unwrap();

        let mut reader = open();
        assert!(reader.next().unwrap().is_ok());
        let err = reader.next().unwrap().unwrap_err();
        assert!(expected(&err), "{err:?}");
        assert!(reader.next().is_none());
        assert!(reader.finish().is_err());

        for iterated in [0, 1] {
            let mut reader = open();
            for _ in 0..iterated {
                assert!(reader.next().unwrap().is_ok());
            }
            let err = reader.finish().unwrap_err();
            assert!(expected(&err), "{iterated}: {err:?}");
        }
    }
}

#[test]
fn the_reader_refuses_a_layer_with_no_record() {
    let err = raw_layer(scope(), scope().descriptor(), &[]).err().unwrap();
    assert!(matches!(err, Error::EmptyLayer { .. }), "{err:?}");
}

#[test]
fn the_reader_refuses_a_descriptor_that_is_not_the_layers() {
    let records = encoded(&fixture());

    let other_shard = ShardScope::new(2, SHARD + 1).descriptor();
    let err = raw_layer(scope(), other_shard, &records).err().unwrap();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::LayerMismatch { .. })),
        "{err:?}"
    );

    for malformed in [
        serde_json::json!({}),
        serde_json::json!({"shard": 256}),
        serde_json::json!({"shard": SHARD, "epoch": 7}),
    ] {
        let err = raw_layer(scope(), malformed, &records).err().unwrap();
        assert!(matches!(err, Error::MalformedScope(_)), "{err:?}");
    }
}

/// `from_layer` takes a layer opened elsewhere, so it checks the kind itself.
#[test]
fn the_reader_refuses_a_descriptor_of_another_kind() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();
    let written =
        write_layer(&snapshot, Kind::Pool, scope(), COMPRESSION_LEVEL, fixture()).unwrap();

    let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
    let layer = stelae::LayerReader::new(
        blob,
        &AnchorsProfile,
        &written.descriptor,
        stelae_anchors::layer::limits(),
    )
    .unwrap();

    let mut drep = written.descriptor;
    drep.kind = Kind::Drep.to_string();
    let err = AnchorsReader::from_layer(layer, &drep).err().unwrap();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::LayerMismatch { .. })),
        "{err:?}"
    );
}

#[test]
fn the_reader_refuses_wrong_media_type_version_or_codec() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot = SnapshotDir::create(dir.path().join("snapshot")).unwrap();
    let written =
        write_layer(&snapshot, Kind::Pool, scope(), COMPRESSION_LEVEL, fixture()).unwrap();

    for bad_mt in [
        "application/vnd.cardano.stelae.anchors-pool.v2+zstd",
        "application/vnd.cardano.stelae.anchors-pool.v1+gzip",
    ] {
        let mut bad = written.descriptor.clone();
        bad.media_type = bad_mt.to_owned();

        let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
        let err = AnchorsReader::open(blob, &bad).err().unwrap();
        assert!(
            matches!(err, Error::Stelae(stelae::Error::InvalidMediaType { .. })),
            "{bad_mt}: {err:?}"
        );

        let blob = File::open(snapshot.blob_path(&written.digests.blob_digest)).unwrap();
        let layer =
            stelae::LayerReader::new(blob, &AnchorsProfile, &bad, stelae_anchors::layer::limits())
                .unwrap();
        let err = AnchorsReader::from_layer(layer, &bad).err().unwrap();
        assert!(
            matches!(err, Error::Stelae(stelae::Error::InvalidMediaType { .. })),
            "{bad_mt}: {err:?}"
        );
    }
}

/// A sink that fails one write with an I/O error and records any later calls.
struct FlakyWriter {
    fail_on_call: usize,
}

struct FlakySink {
    inner: stelae::DiscardingSink,
    calls: usize,
    fail_on_call: usize,
    finished: bool,
}

impl RecordSink for FlakySink {
    fn write_record(&mut self, record: &CanonicalCbor) -> Result<(), stelae::Error> {
        self.calls += 1;
        if self.calls == self.fail_on_call {
            return Err(std::io::Error::other("injected sink failure").into());
        }
        self.inner.write_record(record)
    }

    fn records(&self) -> u64 {
        self.inner.records()
    }

    fn finish(mut self) -> Result<WrittenLayer, stelae::Error> {
        self.finished = true;
        self.inner.finish()
    }
}

impl SnapshotWriter for FlakyWriter {
    type Sink = FlakySink;

    fn layer_sink(
        &self,
        profile: &dyn Profile,
        spec: &LayerSpec,
        level: i32,
    ) -> Result<Self::Sink, stelae::Error> {
        Ok(FlakySink {
            inner: Discarding.layer_sink(profile, spec, level)?,
            calls: 0,
            fail_on_call: self.fail_on_call,
            finished: false,
        })
    }

    fn seal(
        &self,
        profile: &dyn Profile,
        inscription: &Inscription,
    ) -> Result<stelae::Digest, stelae::Error> {
        Discarding.seal(profile, inscription)
    }
}

/// After a sink I/O error, the writer is poisoned and refuses both further
/// pushes and `finish`. `RecordTooLarge` does not poison it.
#[test]
fn a_sink_error_poisons_the_writer_but_record_too_large_does_not() {
    let [first, second, third] = <[_; 3]>::try_from(fixture()).unwrap();

    let writer = FlakyWriter { fail_on_call: 2 };
    let mut layer = AnchorsWriter::open(&writer, Kind::Pool, scope(), COMPRESSION_LEVEL).unwrap();
    layer.push(&first).unwrap();

    let err = layer.push(&second).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::Io(_))),
        "{err:?}"
    );

    let err = layer.push(&third).unwrap_err();
    assert!(
        matches!(
            err,
            Error::WriterFailed {
                kind: Kind::Pool,
                shard: SHARD
            }
        ),
        "{err:?}"
    );

    let err = layer.finish().unwrap_err();
    assert!(
        matches!(
            err,
            Error::WriterFailed {
                kind: Kind::Pool,
                shard: SHARD
            }
        ),
        "{err:?}"
    );

    // `RecordTooLarge` rejects before writing bytes, so the writer stays usable.
    let oversized_body = vec![0u8; DEFAULT_MAX_RECORD - FRAMING + 1];
    let oversized_hash = body_hash(&oversized_body);
    let oversized_shard = shard_of(&oversized_hash);
    let oversized_scope = ShardScope::new(2, oversized_shard);
    let oversized = AnchorRecord::new(oversized_hash, oversized_body);

    let before = (0u32..)
        .map(|n| format!(r#"{{"n":{n}}}"#).into_bytes())
        .map(|b| AnchorRecord::new(body_hash(&b), b))
        .find(|r| shard_of(&r.hash) == oversized_shard && r.hash < oversized_hash)
        .unwrap();
    let after = (0u32..)
        .map(|n| format!(r#"{{"m":{n}}}"#).into_bytes())
        .map(|b| AnchorRecord::new(body_hash(&b), b))
        .find(|r| shard_of(&r.hash) == oversized_shard && r.hash > oversized_hash)
        .unwrap();

    let mut layer = AnchorsWriter::open(&Discarding, Kind::Pool, oversized_scope, 1).unwrap();
    layer.push(&before).unwrap();
    let err = layer.push(&oversized).unwrap_err();
    assert!(
        matches!(err, Error::Stelae(stelae::Error::RecordTooLarge { .. })),
        "{err:?}"
    );
    layer.push(&after).unwrap();
    assert_eq!(
        layer.finish().unwrap(),
        write_layer(
            &Discarding,
            Kind::Pool,
            oversized_scope,
            1,
            vec![before, after]
        )
        .unwrap()
    );
}
