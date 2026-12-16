//! Sealing, validating and reading whole anchors snapshots.
//!
//! [`seal`] filters held bodies against the active set and the 16 MiB record
//! ceiling, writes one layer per non-empty shard in fixed order, and seals an
//! inscription with `diff` empty and every layer in `tip`. [`validate`] checks
//! a snapshot against an active set and reports counts plus the first defect.
//! [`bodies_of`] reads a snapshot's verified bodies back into a [`Bodies`] map.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use serde_json::{json, Map, Value};
use sha2::{Digest as _, Sha256};
use stelae::{
    inscription::{check_safe_numbers, Inscription, LayerDescriptor, Link},
    BlobIndex, Digest, Profile, SnapshotReader, SnapshotWriter,
};
use stelae_driver::place_layers;

use crate::{
    check_media_type, compression,
    layer::{read_layer, AnchorsWriter},
    position, read_position, record,
    scope::{shard_of, ShardScope},
    AnchorsProfile, Error, Kind, Position, COMPRESSION_LEVEL, KINDS,
};

/// Schema revision written into `parameters.schemas` for every kind in profile
/// version 1.
pub const SCHEMA_REVISION: u64 = 1;

/// The active set at one epoch cut: the anchor hashes registered on chain, per
/// kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Expected {
    pub pools: BTreeSet<[u8; 32]>,
    pub dreps: BTreeSet<[u8; 32]>,
    pub proposals: BTreeSet<[u8; 32]>,
}

impl Expected {
    pub fn of(&self, kind: Kind) -> &BTreeSet<[u8; 32]> {
        match kind {
            Kind::Pool => &self.pools,
            Kind::Drep => &self.dreps,
            Kind::Proposal => &self.proposals,
        }
    }

    pub fn of_mut(&mut self, kind: Kind) -> &mut BTreeSet<[u8; 32]> {
        match kind {
            Kind::Pool => &mut self.pools,
            Kind::Drep => &mut self.dreps,
            Kind::Proposal => &mut self.proposals,
        }
    }

    pub fn contains(&self, kind: Kind, hash: &[u8; 32]) -> bool {
        self.of(kind).contains(hash)
    }
}

/// Off-chain metadata bodies held for a snapshot, keyed by kind and hash.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bodies {
    pub pools: BTreeMap<[u8; 32], Vec<u8>>,
    pub dreps: BTreeMap<[u8; 32], Vec<u8>>,
    pub proposals: BTreeMap<[u8; 32], Vec<u8>>,
}

impl Bodies {
    pub fn of(&self, kind: Kind) -> &BTreeMap<[u8; 32], Vec<u8>> {
        match kind {
            Kind::Pool => &self.pools,
            Kind::Drep => &self.dreps,
            Kind::Proposal => &self.proposals,
        }
    }

    pub fn of_mut(&mut self, kind: Kind) -> &mut BTreeMap<[u8; 32], Vec<u8>> {
        match kind {
            Kind::Pool => &mut self.pools,
            Kind::Drep => &mut self.dreps,
            Kind::Proposal => &mut self.proposals,
        }
    }

    pub fn insert(
        &mut self,
        kind: Kind,
        hash: [u8; 32],
        body: impl Into<Vec<u8>>,
    ) -> Option<Vec<u8>> {
        self.of_mut(kind).insert(hash, body.into())
    }

    pub fn get(&self, kind: Kind, hash: &[u8; 32]) -> Option<&[u8]> {
        self.of(kind).get(hash).map(Vec::as_slice)
    }

    pub fn len(&self) -> usize {
        self.pools.len() + self.dreps.len() + self.proposals.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Commitment to one kind's active set and how many of its files a snapshot
/// holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindCoverage {
    pub expected: u64,
    /// sha256 over the sorted expected hashes, 32 raw bytes each concatenated.
    pub expected_digest: [u8; 32],
    pub present: u64,
}

/// Coverage across every kind of the profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Coverage {
    pub pools: KindCoverage,
    pub dreps: KindCoverage,
    pub proposals: KindCoverage,
}

impl Coverage {
    /// Expected counts and digests from `expected`, with every `present` at 0.
    pub fn for_expected(expected: &Expected) -> Self {
        let for_kind = |kind: Kind| {
            let set = expected.of(kind);
            KindCoverage {
                expected: set.len() as u64,
                expected_digest: expected_digest(set),
                present: 0,
            }
        };
        Self {
            pools: for_kind(Kind::Pool),
            dreps: for_kind(Kind::Drep),
            proposals: for_kind(Kind::Proposal),
        }
    }

    pub fn of(&self, kind: Kind) -> &KindCoverage {
        match kind {
            Kind::Pool => &self.pools,
            Kind::Drep => &self.dreps,
            Kind::Proposal => &self.proposals,
        }
    }

    pub fn of_mut(&mut self, kind: Kind) -> &mut KindCoverage {
        match kind {
            Kind::Pool => &mut self.pools,
            Kind::Drep => &mut self.dreps,
            Kind::Proposal => &mut self.proposals,
        }
    }
}

/// sha256 over `hashes` in ascending byte order, 32 raw bytes each and
/// concatenated. For an empty set this is the sha256 of no bytes.
pub fn expected_digest(hashes: &BTreeSet<[u8; 32]>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for hash in hashes {
        hasher.update(hash);
    }
    hasher.finalize().into()
}

/// `parameters`: `{"schemas": ..., "coverage": ...}` with entries for all three
/// kinds.
pub fn parameters(coverage: &Coverage) -> Value {
    let entry = |c: &KindCoverage| {
        json!({
            "expected": c.expected,
            "expectedDigest": hex::encode(c.expected_digest),
            "present": c.present,
        })
    };
    json!({
        "schemas": {
            Kind::Pool.as_str(): SCHEMA_REVISION,
            Kind::Drep.as_str(): SCHEMA_REVISION,
            Kind::Proposal.as_str(): SCHEMA_REVISION,
        },
        "coverage": {
            Kind::Pool.as_str(): entry(&coverage.pools),
            Kind::Drep.as_str(): entry(&coverage.dreps),
            Kind::Proposal.as_str(): entry(&coverage.proposals),
        },
    })
}

fn malformed(field: impl Into<String>, reason: &str) -> Error {
    Error::MalformedInscription {
        field: field.into(),
        reason: reason.to_owned(),
    }
}

fn object<'a>(
    value: &'a Value,
    prefix: &str,
    allowed: Option<&[&str]>,
) -> Result<&'a Map<String, Value>, Error> {
    let map = value
        .as_object()
        .ok_or_else(|| malformed(prefix, "not an object"))?;
    if let Some(allowed) = allowed {
        if let Some(extra) = map.keys().find(|k| !allowed.contains(&k.as_str())) {
            return Err(malformed(
                format!("{prefix}.{}", extra.escape_debug()),
                "not a field of this profile",
            ));
        }
    }
    Ok(map)
}

fn field<'a>(map: &'a Map<String, Value>, prefix: &str, key: &str) -> Result<&'a Value, Error> {
    map.get(key)
        .ok_or_else(|| malformed(format!("{prefix}.{key}"), "missing"))
}

fn uint(map: &Map<String, Value>, prefix: &str, key: &str) -> Result<u64, Error> {
    field(map, prefix, key)?
        .as_u64()
        .ok_or_else(|| malformed(format!("{prefix}.{key}"), "not a u64"))
}

/// Read `parameters` back, validating `schemas` and `coverage` and refusing any
/// other shape.
pub fn read_parameters(value: &Value) -> Result<Coverage, Error> {
    read_parameters_with(value, true)
}

fn read_parameters_with(value: &Value, strict: bool) -> Result<Coverage, Error> {
    let root = object(value, "parameters", Some(&["schemas", "coverage"]))?;
    let kind_keys = strict.then_some(KINDS.as_slice());
    let schemas = object(
        field(root, "parameters", "schemas")?,
        "parameters.schemas",
        kind_keys,
    )?;
    for kind in Kind::ALL {
        if uint(schemas, "parameters.schemas", kind.as_str())? == 0 {
            return Err(malformed(
                format!("parameters.schemas.{kind}"),
                "schema revision 0 means retired",
            ));
        }
    }

    let cov = object(
        field(root, "parameters", "coverage")?,
        "parameters.coverage",
        kind_keys,
    )?;
    let kind_cov = |kind: Kind| -> Result<KindCoverage, Error> {
        let p = format!("parameters.coverage.{kind}");
        let m = object(
            field(cov, "parameters.coverage", kind.as_str())?,
            &p,
            Some(&["expected", "expectedDigest", "present"]),
        )?;
        let expected = uint(m, &p, "expected")?;
        let present = uint(m, &p, "present")?;
        if present > expected {
            return Err(malformed(
                format!("{p}.present"),
                "present exceeds expected",
            ));
        }
        let raw = field(m, &p, "expectedDigest")?
            .as_str()
            .ok_or_else(|| malformed(format!("{p}.expectedDigest"), "not a string"))?;
        let expected_digest = parse_hex32(raw).ok_or_else(|| {
            malformed(
                format!("{p}.expectedDigest"),
                "expected 64 lowercase hex digits with no prefix",
            )
        })?;
        Ok(KindCoverage {
            expected,
            expected_digest,
            present,
        })
    };

    Ok(Coverage {
        pools: kind_cov(Kind::Pool)?,
        dreps: kind_cov(Kind::Drep)?,
        proposals: kind_cov(Kind::Proposal)?,
    })
}

fn parse_hex32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64
        || s.bytes()
            .any(|b| !b.is_ascii_digit() && !(b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(s, &mut out).ok()?;
    Some(out)
}

/// A sealed anchors snapshot, with its coverage and what sealing left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    pub inscription: Inscription,
    /// The snapshot's identity: the digest of its canonical inscription.
    pub digest: Digest,
    /// Per-kind coverage recorded in the inscription's `parameters`.
    pub coverage: Coverage,
    /// Bodies whose hash was not in their kind's expected set.
    pub dropped_unexpected: u64,
    /// Expected bodies whose encoded record exceeded the 16 MiB ceiling.
    pub dropped_oversized: u64,
}

/// Build and seal an anchors snapshot for `network_magic` at `epoch`.
///
/// Leaves out bodies whose hash is not in `expected` for their kind and
/// expected bodies whose encoded record exceeds the 16 MiB ceiling, reporting
/// the count of each. Writes one layer per shard that still holds a record in
/// fixed order (pool, drep, proposal; shard ascending) with `diff` empty.
pub fn seal<W: SnapshotWriter>(
    writer: &W,
    network_magic: u64,
    epoch: u64,
    previous: Option<Link>,
    expected: &Expected,
    bodies: &Bodies,
) -> Result<Sealed, Error> {
    if let Some(link) = previous {
        if link.sequence.checked_add(1) != Some(epoch) {
            return Err(Error::Lineage {
                sequence: epoch,
                reason: format!(
                    "it would follow sequence {}, not the one before it",
                    link.sequence
                ),
            });
        }
    }

    let pos = position(&Position {
        network_magic,
        epoch,
    });
    check_safe_numbers(&pos)?;

    let max_record = AnchorsProfile.max_record();
    let (mut dropped_unexpected, mut dropped_oversized) = (0u64, 0u64);
    let mut accepted: [Vec<(&[u8; 32], &[u8])>; 3] = Default::default();

    // Validate and filter before opening any sink so a bad body leaves the
    // writer untouched and an oversized-only shard opens no layer.
    for (idx, kind) in Kind::ALL.into_iter().enumerate() {
        for (hash, body) in bodies.of(kind) {
            if !expected.contains(kind, hash) {
                dropped_unexpected += 1;
                continue;
            }
            record::check_body(hash, body)?;
            if record::encoded_len(body.len()) > max_record {
                dropped_oversized += 1;
                continue;
            }
            accepted[idx].push((hash, body.as_slice()));
        }
    }

    let mut coverage = Coverage::for_expected(expected);
    let mut layers = Vec::new();
    for (idx, kind) in Kind::ALL.into_iter().enumerate() {
        let mut open: Option<(u8, AnchorsWriter<W::Sink>)> = None;
        for &(hash, body) in &accepted[idx] {
            let shard = shard_of(hash);
            if open.as_ref().is_some_and(|(s, _)| *s != shard) {
                layers.push(open.take().expect("checked").1.finish()?.descriptor);
            }
            let layer = match &mut open {
                Some((_, layer)) => layer,
                None => {
                    let scope = ShardScope::new(network_magic, shard);
                    let w = AnchorsWriter::open(writer, kind, scope, COMPRESSION_LEVEL)?;
                    &mut open.insert((shard, w)).1
                }
            };
            layer.push_parts(hash, body)?;
            coverage.of_mut(kind).present += 1;
        }
        if let Some((_, layer)) = open {
            layers.push(layer.finish()?.descriptor);
        }
    }

    let mut inscription = Inscription::new(
        &AnchorsProfile,
        epoch,
        pos,
        parameters(&coverage),
        compression(),
    );
    inscription.previous = previous;
    place_layers(&AnchorsProfile, &mut inscription, layers)?;
    inscription.validate()?;

    let digest = writer.seal(&AnchorsProfile, &inscription)?;
    Ok(Sealed {
        inscription,
        digest,
        coverage,
        dropped_unexpected,
        dropped_oversized,
    })
}

/// The first defect [`validate`] found in a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offending {
    pub kind: Option<Kind>,
    pub shard: Option<u8>,
    pub hash: Option<[u8; 32]>,
    pub reason: String,
}

impl Offending {
    fn doc(reason: impl fmt::Display) -> Self {
        Self {
            kind: None,
            shard: None,
            hash: None,
            reason: reason.to_string(),
        }
    }

    fn kind(kind: Kind, reason: impl Into<String>) -> Self {
        Self {
            kind: Some(kind),
            shard: None,
            hash: None,
            reason: reason.into(),
        }
    }

    fn layer(kind: Kind, shard: u8, hash: Option<[u8; 32]>, reason: impl Into<String>) -> Self {
        Self {
            kind: Some(kind),
            shard: Some(shard),
            hash,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for Offending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(kind) = self.kind {
            write!(f, "{kind}")?;
            if let Some(shard) = self.shard {
                write!(f, " shard {shard}")?;
            }
            if let Some(hash) = &self.hash {
                write!(f, " record {}", hex::encode(hash))?;
            }
            write!(f, ": ")?;
        }
        f.write_str(&self.reason)
    }
}

/// Result of validating an anchors snapshot against an expected set.
///
/// Valid when [`Report::is_valid`] is true (`first_offending` is `None`).
/// Transport and I/O faults are returned from [`validate`] as `Err`, never as
/// an invalid report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Snapshot position read from the inscription, if it parsed.
    pub position: Option<Position>,
    /// Per-kind expected counts from `Expected` and present counts observed in
    /// the snapshot's layers.
    pub coverage: Coverage,
    /// Number of layers read and confirmed.
    pub layers: u64,
    /// Number of anchor records verified across those layers.
    pub records: u64,
    /// First offending inscription field, layer, or record found.
    pub first_offending: Option<Offending>,
}

impl Report {
    pub fn is_valid(&self) -> bool {
        self.first_offending.is_none()
    }

    fn fail(mut self, offending: Offending) -> Self {
        self.first_offending = Some(offending);
        self
    }
}

type PlannedLayer<'a> = (&'a LayerDescriptor, Kind, u8);

fn check_inscription<'a>(
    inscription: &'a Inscription,
    report: &mut Report,
) -> Result<(Position, Coverage, Vec<PlannedLayer<'a>>), Offending> {
    inscription.validate().map_err(Offending::doc)?;
    inscription
        .check_profile_strict(&AnchorsProfile)
        .map_err(Offending::doc)?;
    if !inscription.diff.is_empty() {
        return Err(Offending::doc(format!(
            "inscription lists {} diff layer(s); anchors snapshots carry none",
            inscription.diff.len()
        )));
    }
    let pos = read_position(&inscription.position).map_err(Offending::doc)?;
    report.position = Some(pos);
    if pos.epoch != inscription.sequence {
        return Err(Offending::doc(format!(
            "position.epoch ({}) does not equal sequence ({})",
            pos.epoch, inscription.sequence
        )));
    }

    let declared = read_parameters(&inscription.parameters).map_err(Offending::doc)?;
    for kind in Kind::ALL {
        let (decl, exp) = (*declared.of(kind), *report.coverage.of(kind));
        if decl.expected != exp.expected {
            return Err(Offending::kind(
                kind,
                format!(
                    "coverage declares expected {}, active set has {}",
                    decl.expected, exp.expected
                ),
            ));
        }
        if decl.expected_digest != exp.expected_digest {
            return Err(Offending::kind(
                kind,
                format!(
                    "coverage declares expectedDigest {}, active set hashes to {}",
                    hex::encode(decl.expected_digest),
                    hex::encode(exp.expected_digest)
                ),
            ));
        }
    }

    let mut planned = Vec::with_capacity(inscription.tip.len());
    let mut last: Option<(Kind, u8)> = None;
    for descriptor in &inscription.tip {
        let kind: Kind = descriptor.kind.parse().map_err(Offending::doc)?;
        let scope = ShardScope::read_descriptor(pos.network_magic, &descriptor.scope)
            .map_err(|e| Offending::kind(kind, e.to_string()))?;
        check_media_type(kind, &descriptor.media_type)
            .map_err(|e| Offending::layer(kind, scope.shard, None, e.to_string()))?;
        if last.is_some_and(|prev| (kind, scope.shard) <= prev) {
            return Err(Offending::layer(
                kind,
                scope.shard,
                None,
                "tip layers are not ordered by kind (pool, drep, proposal) and ascending shard",
            ));
        }
        last = Some((kind, scope.shard));
        planned.push((descriptor, kind, scope.shard));
    }
    Ok((pos, declared, planned))
}

fn validate_layer<S: SnapshotReader>(
    snapshot: &S,
    index: &BlobIndex,
    (descriptor, kind, shard): PlannedLayer<'_>,
    network_magic: u64,
    expected: &Expected,
    report: &mut Report,
) -> Result<Option<Offending>, Error> {
    let defect = |e: Error| -> Result<Option<Offending>, Error> {
        if is_payload_defect(&e) {
            Ok(Some(Offending::layer(
                kind,
                shard,
                offending_hash(&e),
                e.to_string(),
            )))
        } else {
            Err(e)
        }
    };

    let mut reader = match read_layer(snapshot, index, descriptor) {
        Ok(reader) => reader,
        Err(e) => return defect(e),
    };
    if reader.scope().network_magic != network_magic {
        return Ok(Some(Offending::layer(
            kind,
            shard,
            None,
            format!(
                "layer header names network {}, inscription position names {network_magic}",
                reader.scope().network_magic
            ),
        )));
    }
    for item in reader.by_ref() {
        match item {
            Ok(rec) if !expected.contains(kind, &rec.hash) => {
                return Ok(Some(Offending::layer(
                    kind,
                    shard,
                    Some(rec.hash),
                    "hash is not in the expected set",
                )));
            }
            Ok(_) => {
                report.records += 1;
                report.coverage.of_mut(kind).present += 1;
            }
            Err(e) => return defect(e),
        }
    }
    if let Err(e) = reader.finish() {
        return defect(e);
    }
    report.layers += 1;
    Ok(None)
}

/// Validate a pulled anchors snapshot against `expected`.
///
/// Checks the inscription, `position`, `parameters`, layer order, every layer
/// header's network against `position`, every record's hash, shard, order and
/// membership in `expected`, and that declared `coverage` equals what the
/// layers hold and what `expected` gives.
pub fn validate<S: SnapshotReader>(snapshot: &S, expected: &Expected) -> Result<Report, Error> {
    let inscription = snapshot.read_inscription()?;
    let index = snapshot.blob_index()?;
    let mut report = Report {
        position: None,
        coverage: Coverage::for_expected(expected),
        layers: 0,
        records: 0,
        first_offending: None,
    };

    let (pos, declared, planned) = match check_inscription(&inscription, &mut report) {
        Ok(parts) => parts,
        Err(off) => return Ok(report.fail(off)),
    };

    for layer in planned {
        if let Some(off) = validate_layer(
            snapshot,
            &index,
            layer,
            pos.network_magic,
            expected,
            &mut report,
        )? {
            return Ok(report.fail(off));
        }
    }

    for kind in Kind::ALL {
        let (decl, obs) = (declared.of(kind).present, report.coverage.of(kind).present);
        if decl != obs {
            return Ok(report.fail(Offending::kind(
                kind,
                format!("coverage declares present {decl}, layers hold {obs}"),
            )));
        }
    }

    Ok(report)
}

/// Read every verified body of a pulled anchors snapshot into a [`Bodies`] map.
///
/// Validates the inscription, `position`, `parameters` (tolerating unknown
/// optional kinds per profile v1 compatibility while refusing retired known
/// kinds and required unknown kinds), each layer's media type and header
/// network, every record's body hash, shard and order, layer integrity on
/// `finish`, and `coverage.present` per known kind.
pub fn bodies_of<S: SnapshotReader>(snapshot: &S) -> Result<Bodies, Error> {
    let inscription = snapshot.read_inscription()?;
    inscription.validate()?;
    inscription.check_profile(&AnchorsProfile)?;
    if !inscription.diff.is_empty() {
        return Err(malformed("diff", "anchors snapshots carry no diff layers"));
    }

    if let Some(layer) = inscription
        .unknown_layers(&AnchorsProfile)
        .into_iter()
        .find(|layer| layer.scope.get("required") == Some(&Value::Bool(true)))
    {
        return Err(Error::RequiredUnknownLayer {
            kind: layer.kind.clone(),
            scope: layer.scope.clone(),
        });
    }

    let pos = read_position(&inscription.position)?;
    if pos.epoch != inscription.sequence {
        return Err(malformed(
            "position.epoch",
            &format!(
                "position.epoch ({}) does not equal sequence ({})",
                pos.epoch, inscription.sequence
            ),
        ));
    }

    let declared = read_parameters_with(&inscription.parameters, false)?;

    let mut known_layers = Vec::new();
    for descriptor in &inscription.tip {
        let Ok(kind) = descriptor.kind.parse::<Kind>() else {
            continue;
        };
        check_media_type(kind, &descriptor.media_type)?;
        known_layers.push(descriptor);
    }

    let index = snapshot.blob_index()?;
    let mut bodies = Bodies::default();
    let mut observed = [0u64; 3];

    for descriptor in known_layers {
        let mut reader = read_layer(snapshot, &index, descriptor)?;
        let (kind, scope) = (reader.kind(), *reader.scope());
        if scope.network_magic != pos.network_magic {
            return Err(Error::NetworkMismatch {
                kind,
                shard: scope.shard,
                expected: pos.network_magic,
                found: scope.network_magic,
            });
        }
        let target = bodies.of_mut(kind);
        let kind_idx = kind as usize;
        for item in reader.by_ref() {
            let record = item?;
            target.insert(record.hash, record.body);
            observed[kind_idx] += 1;
        }
        reader.finish()?;
    }

    for kind in Kind::ALL {
        let decl = declared.of(kind).present;
        let obs = observed[kind as usize];
        if decl != obs {
            return Err(malformed(
                format!("parameters.coverage.{kind}.present"),
                &format!("coverage declares present {decl}, layers hold {obs}"),
            ));
        }
    }

    Ok(bodies)
}

/// Whether `error` is a defect of the layer or record bytes rather than a
/// transport or machine fault (`Io` and `LayerNotFound` stay `Err`).
fn is_payload_defect(error: &Error) -> bool {
    match error {
        Error::MalformedRecord(_)
        | Error::OutOfOrder { .. }
        | Error::BodyMismatch { .. }
        | Error::WrongShard { .. }
        | Error::EmptyLayer { .. }
        | Error::MalformedScope(_)
        | Error::MalformedInscription { .. }
        | Error::NetworkMismatch { .. } => true,
        Error::Stelae(e) => {
            e.is_blob_refusal()
                || matches!(
                    e,
                    stelae::Error::NonCanonicalCbor { .. }
                        | stelae::Error::TruncatedCbor { .. }
                        | stelae::Error::CborTooDeep { .. }
                        | stelae::Error::RecordTooLarge { .. }
                        | stelae::Error::TrailingCbor { .. }
                        | stelae::Error::MalformedHeader(_)
                        | stelae::Error::MalformedRecord { .. }
                        | stelae::Error::LayerMismatch { .. }
                        | stelae::Error::DecompressedTooLarge { .. }
                        | stelae::Error::DigestMismatch { .. }
                        | stelae::Error::UnknownProfile { .. }
                        | stelae::Error::UnknownLayerKind { .. }
                        | stelae::Error::InvalidMediaType { .. }
                )
        }
        _ => false,
    }
}

fn offending_hash(error: &Error) -> Option<[u8; 32]> {
    match error {
        Error::BodyMismatch { hash, .. }
        | Error::WrongShard { hash, .. }
        | Error::OutOfOrder { hash, .. } => Some(*hash),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_expected_digest_is_sha256_of_no_bytes() {
        assert_eq!(
            hex::encode(expected_digest(&BTreeSet::new())),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn expected_digest_hashes_sorted_raw_bytes() {
        let (a, b) = ([0x01; 32], [0x02; 32]);
        let set = BTreeSet::from([b, a]);
        let raw: Vec<u8> = a.into_iter().chain(b).collect();
        assert_eq!(
            expected_digest(&set),
            *stelae::Digest::compute(&raw).as_bytes()
        );
    }

    #[test]
    fn parameters_round_trip_and_refuse_other_shapes() {
        let mut expected = Expected::default();
        expected.pools.insert([0xaa; 32]);
        let mut cov = Coverage::for_expected(&expected);
        cov.pools.present = 1;

        let encoded = parameters(&cov);
        assert_eq!(read_parameters(&encoded).unwrap(), cov);

        let mut retired = encoded.clone();
        retired["schemas"]["anchors-pool"] = json!(0);
        assert!(matches!(
            read_parameters(&retired),
            Err(Error::MalformedInscription { .. })
        ));

        let mut upper = encoded.clone();
        upper["coverage"]["anchors-pool"]["expectedDigest"] =
            json!(hex::encode(cov.pools.expected_digest).to_uppercase());
        assert!(matches!(
            read_parameters(&upper),
            Err(Error::MalformedInscription { .. })
        ));

        let mut prefixed = encoded.clone();
        prefixed["coverage"]["anchors-pool"]["expectedDigest"] =
            json!(format!("sha256:{}", hex::encode(cov.pools.expected_digest)));
        assert!(matches!(
            read_parameters(&prefixed),
            Err(Error::MalformedInscription { .. })
        ));

        let mut over = encoded.clone();
        over["coverage"]["anchors-pool"]["present"] = json!(2);
        assert!(matches!(
            read_parameters(&over),
            Err(Error::MalformedInscription { .. })
        ));

        let mut extra = encoded.clone();
        extra["extra"] = json!(1);
        assert!(matches!(
            read_parameters(&extra),
            Err(Error::MalformedInscription { .. })
        ));
    }
}
