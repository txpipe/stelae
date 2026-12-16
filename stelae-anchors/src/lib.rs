//! # The `cardano.anchors` profile
//!
//! The off-chain metadata files that Cardano pools, DReps and governance
//! actions register by hash, one snapshot per epoch. The profile document is
//! [`PROFILE.md`](https://github.com/txpipe/stelae/blob/main/stelae-anchors/PROFILE.md).
//!
//! ## Module map
//!
//! - [`record`] — the record codec, its hash check and its order rule.
//! - [`scope`] — the shard scope a layer carries, in both of its encodings.
//! - [`layer`] — writing a layer from records and reading one back.
//! - [`snapshot`] — sealing an expected set and body set into a snapshot,
//!   validating a snapshot against an active set, and reading bodies back.
//!
//! No layer is ever final, so every layer goes in an inscription's `tip` and
//! its `diff` is empty.

pub mod layer;
pub mod record;
pub mod scope;
pub mod snapshot;

use std::{fmt, str::FromStr};

use serde_json::json;
use stelae::{inscription::Inscription, Compression, Profile};

pub use layer::{read_layer, write_layer, AnchorsReader, AnchorsWriter};
pub use record::{body_hash, AnchorRecord, OrderCheck};
pub use scope::{shard_of, ShardScope};
pub use snapshot::{
    bodies_of, expected_digest, parameters, read_parameters, seal, validate, Bodies, Coverage,
    Expected, KindCoverage, Offending, Report, Sealed, SCHEMA_REVISION,
};

/// Name of this profile: an ecosystem name, not a vendor's.
pub const PROFILE_NAME: &str = "cardano.anchors";

/// Major version of the profile this crate implements.
pub const PROFILE_VERSION: u64 = 1;

/// Every kind's name, in the order an inscription lists them.
pub const KINDS: [&str; 3] = [
    Kind::Pool.as_str(),
    Kind::Drep.as_str(),
    Kind::Proposal.as_str(),
];

/// Compression algorithm the profile publishes under.
pub const COMPRESSION_ALGO: &str = "zstd";

/// zstd level the profile publishes at, so publishers converge on one blob.
pub const COMPRESSION_LEVEL: i32 = 9;

/// The compression this profile publishes under.
pub fn compression() -> Compression {
    Compression {
        algo: COMPRESSION_ALGO.to_owned(),
        level: COMPRESSION_LEVEL as i64,
    }
}

/// Errors raised by the profile.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Stelae(#[from] stelae::Error),

    #[error(transparent)]
    Driver(#[from] stelae_driver::Error),

    #[error("malformed anchor record: {0}")]
    MalformedRecord(String),

    /// A record that does not sort strictly after the one before it.
    #[error("anchors are out of order: {}", describe_order(.last, .hash))]
    OutOfOrder { last: [u8; 32], hash: [u8; 32] },

    /// A body that is not the file its hash names.
    #[error("the body of anchor {} hashes to {}", hex::encode(.hash), hex::encode(.found))]
    BodyMismatch { hash: [u8; 32], found: [u8; 32] },

    /// A record whose hash belongs in another shard's layer.
    #[error("anchor {} is in the layer of shard {shard}", hex::encode(.hash))]
    WrongShard { hash: [u8; 32], shard: u8 },

    /// A layer with no record. A shard that holds nothing has no layer.
    #[error("the {kind} layer of shard {shard} holds no record")]
    EmptyLayer { kind: Kind, shard: u8 },

    /// A writer that hit a sink error on an earlier record and cannot continue.
    #[error("the {kind} layer of shard {shard} failed on an earlier write and cannot continue")]
    WriterFailed { kind: Kind, shard: u8 },

    /// A layer header whose network magic disagrees with the inscription's
    /// position.
    #[error("the {kind} layer of shard {shard} is for network {found}, not {expected}")]
    NetworkMismatch {
        kind: Kind,
        shard: u8,
        expected: u64,
        found: u64,
    },

    #[error("malformed anchors scope: {0}")]
    MalformedScope(String),

    #[error("the inscription's {field} is not the shape this profile writes: {reason}")]
    MalformedInscription { field: String, reason: String },

    /// A snapshot whose link does not fit where it stands in its lineage.
    #[error("cannot seal the anchors snapshot at sequence {sequence}: {reason}")]
    Lineage { sequence: u64, reason: String },

    /// A layer of a kind this implementation does not know whose scope marks it
    /// required, so skipping it would yield a partial read.
    #[error("snapshot requires unknown layer kind {kind:?} with scope {scope}")]
    RequiredUnknownLayer {
        kind: String,
        scope: serde_json::Value,
    },
}

fn describe_order(last: &[u8; 32], hash: &[u8; 32]) -> String {
    if last == hash {
        format!("{} appears twice", hex::encode(hash))
    } else {
        format!("{} follows {}", hex::encode(hash), hex::encode(last))
    }
}

/// What registered an anchor. Each kind has layers of its own, and all three
/// share one record.
///
/// Variants are declared, and so sort, in the order an inscription lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    Pool,
    Drep,
    Proposal,
}

impl Kind {
    /// Every kind, in the order an inscription lists them.
    pub const ALL: [Kind; 3] = [Kind::Pool, Kind::Drep, Kind::Proposal];

    /// The layer kind's name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Kind::Pool => "anchors-pool",
            Kind::Drep => "anchors-drep",
            Kind::Proposal => "anchors-proposal",
        }
    }

    /// Payload media type of a layer of this kind.
    pub fn media_type(self) -> String {
        format!("application/vnd.cardano.stelae.{self}.v1+zstd")
    }
}

/// Refuse a descriptor whose media type does not match `kind`'s profile v1
/// payload version and codec.
pub(crate) fn check_media_type(kind: Kind, media_type: &str) -> Result<(), stelae::Error> {
    let expected = kind.media_type();
    if media_type != expected {
        return Err(stelae::Error::InvalidMediaType {
            value: media_type.to_owned(),
            reason: format!("expected {expected:?} for kind {kind:?}"),
        });
    }
    Ok(())
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Kind {
    type Err = stelae::Error;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.as_str() == name)
            .ok_or_else(|| stelae::Error::UnknownLayerKind {
                profile: PROFILE_NAME.to_owned(),
                kind: name.to_owned(),
            })
    }
}

/// The anchors profile. Stateless: it names things and holds no chain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AnchorsProfile;

impl Profile for AnchorsProfile {
    fn name(&self) -> &str {
        PROFILE_NAME
    }

    fn version(&self) -> u64 {
        PROFILE_VERSION
    }

    fn kinds(&self) -> &[&str] {
        &KINDS
    }

    fn layer_media_type(&self, kind: &str) -> Result<String, stelae::Error> {
        Ok(kind.parse::<Kind>()?.media_type())
    }

    /// Sequence N is the cut that opens epoch N, tagged without zero padding.
    fn tag_for_sequence(&self, sequence: u64) -> Result<String, stelae::Error> {
        Ok(format!("epoch-{sequence}"))
    }
}

/// What the lifecycle asks: no kind belongs to a closed epoch or carries node
/// state, and every layer is in `tip`, because a missing file may be obtained
/// later.
impl stelae_driver::DriverProfile for AnchorsProfile {
    fn epoch_kinds(&self) -> &[&str] {
        &[]
    }

    fn dense_epoch_kinds(&self) -> &[&str] {
        &[]
    }

    fn is_state_kind(&self, _kind: &str) -> bool {
        false
    }

    fn role(
        &self,
        kind: &str,
        _scope: &serde_json::Value,
        _sequence: u64,
    ) -> Result<stelae_driver::Role, stelae_driver::Error> {
        match kind.parse::<Kind>() {
            Ok(_) => Ok(stelae_driver::Role::Tip),
            Err(_) => Err(stelae_driver::Error::Unplaced {
                kind: kind.to_owned(),
                reason: format!("{PROFILE_NAME} has no such kind"),
            }),
        }
    }

    /// Two snapshots describe one dataset when their positions name the same
    /// network magic.
    fn check_same_dataset(
        &self,
        previous: &Inscription,
        position: &serde_json::Value,
    ) -> Result<(), stelae_driver::Error> {
        let magic = |value: &serde_json::Value| {
            read_position(value).map(|p| p.network_magic).map_err(|e| {
                let (field, reason) = match e {
                    Error::MalformedInscription { field, reason } => (field, reason),
                    other => ("position".to_owned(), other.to_string()),
                };
                stelae_driver::Error::MalformedInscription { field, reason }
            })
        };

        let found = magic(&previous.position)?;
        let expected = magic(position)?;

        if found != expected {
            return Err(stelae_driver::Error::DatasetMismatch { expected, found });
        }

        Ok(())
    }
}

/// Where an anchors snapshot stands: the network and the epoch its cut opens,
/// which equals the inscription's `sequence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub network_magic: u64,
    pub epoch: u64,
}

/// `position`: `{"networkMagic": m, "epoch": N}`.
pub fn position(position: &Position) -> serde_json::Value {
    json!({"networkMagic": position.network_magic, "epoch": position.epoch})
}

/// Read a `position` back, refusing any other shape.
pub fn read_position(value: &serde_json::Value) -> Result<Position, Error> {
    let malformed = |field: String, reason: &str| Error::MalformedInscription {
        field,
        reason: reason.to_owned(),
    };

    let object = value
        .as_object()
        .ok_or_else(|| malformed("position".to_owned(), "not an object"))?;

    if let Some(extra) = object
        .keys()
        .find(|key| !["networkMagic", "epoch"].contains(&key.as_str()))
    {
        return Err(malformed(
            format!("position.{}", extra.escape_debug()),
            "not a field of this profile",
        ));
    }

    let uint = |name: &str| {
        let field = || format!("position.{name}");

        object
            .get(name)
            .ok_or_else(|| malformed(field(), "missing"))?
            .as_u64()
            .ok_or_else(|| malformed(field(), "not a u64"))
    };

    Ok(Position {
        network_magic: uint("networkMagic")?,
        epoch: uint("epoch")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use stelae::Compression;
    use stelae_driver::{DriverProfile, Role};

    #[test]
    fn kinds_round_trip_through_their_names() {
        for (kind, name) in Kind::ALL.into_iter().zip(KINDS) {
            assert_eq!(kind.to_string(), name);
            assert_eq!(name.parse::<Kind>().unwrap(), kind);
        }

        for unknown in ["", "pool", "anchors-Pool", "anchors-token"] {
            assert!(unknown.parse::<Kind>().is_err(), "{unknown}");
        }
    }

    #[test]
    fn every_layer_is_tip_at_every_sequence() {
        for kind in KINDS {
            for sequence in [0, 1, 667] {
                assert_eq!(
                    AnchorsProfile
                        .role(kind, &json!({"shard": 0}), sequence)
                        .unwrap(),
                    Role::Tip
                );
            }
            assert!(!AnchorsProfile.is_state_kind(kind));
        }

        assert!(matches!(
            AnchorsProfile.role("blocks", &json!({"shard": 0}), 1),
            Err(stelae_driver::Error::Unplaced { .. })
        ));
        assert!(AnchorsProfile.epoch_kinds().is_empty());
        assert!(AnchorsProfile.dense_epoch_kinds().is_empty());
    }

    #[test]
    fn position_round_trips_and_refuses_other_shapes() {
        let at = Position {
            network_magic: 764824073,
            epoch: 667,
        };

        assert_eq!(read_position(&position(&at)).unwrap(), at);

        for bad in [
            json!([]),
            json!({"epoch": 1}),
            json!({"networkMagic": 2, "epoch": "1"}),
            json!({"networkMagic": 2, "epoch": 1, "network": "preview"}),
        ] {
            let err = read_position(&bad).unwrap_err();
            assert!(
                matches!(err, Error::MalformedInscription { .. }),
                "{bad}: {err:?}"
            );
        }
    }

    #[test]
    fn a_predecessor_on_another_network_is_refused() {
        let on = |network_magic, epoch| {
            position(&Position {
                network_magic,
                epoch,
            })
        };
        let compression = Compression {
            algo: "zstd".to_owned(),
            level: COMPRESSION_LEVEL as i64,
        };
        let previous = Inscription::new(&AnchorsProfile, 1, on(1, 1), json!({}), compression);

        AnchorsProfile
            .check_same_dataset(&previous, &on(1, 2))
            .unwrap();

        let err = AnchorsProfile
            .check_same_dataset(&previous, &on(2, 2))
            .unwrap_err();
        assert!(
            matches!(
                err,
                stelae_driver::Error::DatasetMismatch {
                    expected: 2,
                    found: 1
                }
            ),
            "{err:?}"
        );
    }
}
