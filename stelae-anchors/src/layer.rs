//! Writing an anchors layer from records, and reading one back.
//!
//! Both ends hold the same rules: each body is the file its hash names, every
//! hash belongs to the layer's shard, hashes strictly ascend, and a layer
//! holds at least one record. The writer refuses a record before it reaches
//! the sink, so a refused record leaves the layer as it was.

use std::io::Read;

use stelae::{
    frame::Limits, BlobIndex, LayerDescriptor, LayerDigests, LayerReader, Profile, RecordSink,
    SnapshotReader, SnapshotWriter, WrittenLayer,
};

use crate::{
    record::{self, AnchorRecord, OrderCheck},
    scope::ShardScope,
    AnchorsProfile, Error, Kind, PROFILE_NAME,
};

/// Records every layer has before its first anchor: the header.
const HEADER_RECORDS: u64 = 1;

/// The record ceiling both ends read under: the profile's own.
pub fn limits() -> Limits {
    Limits {
        max_record: AnchorsProfile.max_record(),
        ..Limits::default()
    }
}

/// One shard's layer being written, one record at a time.
pub struct AnchorsWriter<S: RecordSink> {
    sink: S,
    kind: Kind,
    scope: ShardScope,
    order: OrderCheck,
    failed: bool,
}

impl<S: RecordSink> AnchorsWriter<S> {
    /// Open the layer of `kind` for `scope` on `writer`, compressing at
    /// `level`.
    pub fn open<W>(writer: &W, kind: Kind, scope: ShardScope, level: i32) -> Result<Self, Error>
    where
        W: SnapshotWriter<Sink = S>,
    {
        let sink = writer.layer_sink(&AnchorsProfile, &scope.layer_spec(kind)?, level)?;

        Ok(Self {
            sink,
            kind,
            scope,
            order: OrderCheck::default(),
            failed: false,
        })
    }

    /// Append the next record in ascending order of hash.
    ///
    /// A record over the profile's ceiling is refused as
    /// [`stelae::Error::RecordTooLarge`] without poisoning the writer. Any
    /// other error from the underlying sink marks the writer failed so later
    /// `push` and `finish` calls cannot close a damaged layer.
    pub fn push(&mut self, record: &AnchorRecord) -> Result<(), Error> {
        self.push_parts(&record.hash, &record.body)
    }

    pub(crate) fn push_parts(&mut self, hash: &[u8; 32], body: &[u8]) -> Result<(), Error> {
        if self.failed {
            return Err(Error::WriterFailed {
                kind: self.kind,
                shard: self.scope.shard,
            });
        }

        self.scope.check(hash)?;

        let mut order = self.order;
        order.check(hash)?;
        record::check_body(hash, body)?;

        let encoded = record::encode_parts(hash, body)?;
        if let Err(err) = self.sink.write_record(&encoded) {
            if !matches!(err, stelae::Error::RecordTooLarge { .. }) {
                self.failed = true;
            }
            return Err(err.into());
        }
        self.order = order;

        Ok(())
    }

    /// Close the layer and hand back its descriptor. Refused when nothing was
    /// written or an earlier sink write failed.
    pub fn finish(self) -> Result<WrittenLayer, Error> {
        if self.failed {
            return Err(Error::WriterFailed {
                kind: self.kind,
                shard: self.scope.shard,
            });
        }
        check_not_empty(self.kind, &self.scope, self.sink.records())?;

        Ok(self.sink.finish()?)
    }
}

/// Write one shard of `kind`, its records in ascending order of hash, as a
/// layer.
pub fn write_layer<W, I>(
    writer: &W,
    kind: Kind,
    scope: ShardScope,
    level: i32,
    records: I,
) -> Result<WrittenLayer, Error>
where
    W: SnapshotWriter,
    I: IntoIterator<Item = AnchorRecord>,
{
    let mut layer = AnchorsWriter::open(writer, kind, scope, level)?;

    for record in records {
        layer.push(&record)?;
    }

    layer.finish()
}

/// Open the layer `descriptor` describes in `snapshot`, whichever transport
/// holds it. `index` is the snapshot's own [`SnapshotReader::blob_index`].
pub fn read_layer<S: SnapshotReader>(
    snapshot: &S,
    index: &BlobIndex,
    descriptor: &LayerDescriptor,
) -> Result<AnchorsReader<S::Blob>, Error> {
    let layer = snapshot.stream_layer(index, &AnchorsProfile, descriptor, limits())?;

    AnchorsReader::from_layer(layer, descriptor)
}

/// An anchors layer being read: its kind and scope up front, then its records.
///
/// Each record yielded is checked against its own hash. That the layer is the
/// one its descriptor names is confirmed only by [`AnchorsReader::finish`].
pub struct AnchorsReader<R: Read> {
    layer: LayerReader<R>,
    kind: Kind,
    scope: ShardScope,
    order: OrderCheck,
    failed: bool,
}

impl<R: Read> AnchorsReader<R> {
    /// Open the compressed blob `source` holds, as `descriptor` describes it.
    pub fn open(source: R, descriptor: &LayerDescriptor) -> Result<Self, Error> {
        let layer = LayerReader::new(source, &AnchorsProfile, descriptor, limits())?;

        Self::from_layer(layer, descriptor)
    }

    /// Read a layer a transport has already opened against `descriptor`, as
    /// [`SnapshotReader::stream_layers`] hands them out.
    ///
    /// The header's scope must be the descriptor's, read on the header's
    /// network. That the network is the inscription's `position` is the
    /// consumer's check: this reader never sees the position.
    pub fn from_layer(layer: LayerReader<R>, descriptor: &LayerDescriptor) -> Result<Self, Error> {
        let header = layer.header();
        let mismatch = |reason: String| {
            Error::Stelae(stelae::Error::LayerMismatch {
                kind: descriptor.kind.clone(),
                reason,
            })
        };

        if header.profile != PROFILE_NAME || header.kind != descriptor.kind {
            return Err(mismatch(format!(
                "header names profile {:?}, kind {:?}; expected {PROFILE_NAME:?}, kind {:?}",
                header.profile, header.kind, descriptor.kind
            )));
        }

        let kind: Kind = header.kind.parse()?;
        crate::check_media_type(kind, &descriptor.media_type)?;
        let scope = ShardScope::read_header(header.scope.as_bytes())?;
        let described = ShardScope::read_descriptor(scope.network_magic, &descriptor.scope)?;

        if described != scope {
            return Err(mismatch(format!(
                "header names shard {}, its descriptor shard {}",
                scope.shard, described.shard
            )));
        }

        // `finish` holds the layer to the descriptor's count.
        check_not_empty(kind, &scope, descriptor.records)?;

        Ok(Self {
            layer,
            kind,
            scope,
            order: OrderCheck::default(),
            failed: false,
        })
    }

    /// The kind the layer's header declares.
    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// The network and shard the layer's header declares.
    pub fn scope(&self) -> &ShardScope {
        &self.scope
    }

    fn next_anchor(&mut self) -> Option<Result<AnchorRecord, Error>> {
        let bytes = match self.layer.next_record()? {
            Ok(bytes) => bytes,
            Err(e) => return Some(Err(e.into())),
        };

        let checked = record::decode(bytes).and_then(|record| {
            self.scope.check(&record.hash)?;
            self.order.check(&record.hash)?;
            Ok(record)
        });

        Some(checked)
    }

    /// Read what is left through the same checks as iteration, then confirm
    /// the layer's digest, size and record count. Refused if any record
    /// failed.
    pub fn finish(mut self) -> Result<LayerDigests, Error> {
        for record in self.by_ref() {
            record?;
        }

        // A record that failed before this call ended the iteration above.
        if self.failed {
            return Err(Error::Stelae(stelae::Error::LayerMismatch {
                kind: self.kind.to_string(),
                reason: "a record failed validation; the layer cannot be confirmed".to_owned(),
            }));
        }

        Ok(self.layer.finish()?)
    }
}

/// Records in ascending order of hash. Ends after the first error.
impl<R: Read> Iterator for AnchorsReader<R> {
    type Item = Result<AnchorRecord, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }

        let next = self.next_anchor();
        self.failed = matches!(next, Some(Err(_)));

        next
    }
}

/// Refuse a layer of `records` records, header included, that holds no anchor.
fn check_not_empty(kind: Kind, scope: &ShardScope, records: u64) -> Result<(), Error> {
    if records <= HEADER_RECORDS {
        return Err(Error::EmptyLayer {
            kind,
            shard: scope.shard,
        });
    }

    Ok(())
}
