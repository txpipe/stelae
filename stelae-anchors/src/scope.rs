//! The scope of an anchors layer: one shard of its kind, on one network.
//!
//! The layer header carries `[network_magic, shard]`; the inscription's
//! descriptor carries `{"shard": n}`, the network being the inscription's
//! `position`. A shard is the first byte of the hash.

use minicbor::Decoder;
use serde_json::json;
use stelae::{
    frame::{self, CanonicalCbor},
    LayerSpec,
};

use crate::{Error, Kind};

/// The shard a hash belongs to: its first byte.
pub fn shard_of(hash: &[u8; 32]) -> u8 {
    hash[0]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardScope {
    pub network_magic: u64,
    pub shard: u8,
}

impl ShardScope {
    pub fn new(network_magic: u64, shard: u8) -> Self {
        Self {
            network_magic,
            shard,
        }
    }

    /// Refuse a hash that belongs in another shard's layer.
    pub fn check(&self, hash: &[u8; 32]) -> Result<(), Error> {
        if shard_of(hash) != self.shard {
            return Err(Error::WrongShard {
                hash: *hash,
                shard: self.shard,
            });
        }

        Ok(())
    }

    /// The CBOR form, for the layer header record.
    pub fn header(&self) -> Result<CanonicalCbor, Error> {
        Ok(frame::encode(|e| {
            e.array(2)?.u64(self.network_magic)?.u8(self.shard)?;
            Ok(())
        })?)
    }

    /// The JSON form, for the inscription's layer descriptor.
    pub fn descriptor(&self) -> serde_json::Value {
        json!({"shard": self.shard})
    }

    /// Both encodings under `kind`, ready for a layer sink.
    pub fn layer_spec(&self, kind: Kind) -> Result<LayerSpec, Error> {
        Ok(LayerSpec::new(
            kind.as_str(),
            self.header()?,
            self.descriptor(),
        ))
    }

    /// Read the scope out of a layer header's scope bytes.
    pub fn read_header(scope: &[u8]) -> Result<Self, Error> {
        let malformed = |e: minicbor::decode::Error| Error::MalformedScope(e.to_string());
        let mut decoder = Decoder::new(scope);

        match decoder.array().map_err(malformed)? {
            Some(2) => {}
            other => {
                return Err(Error::MalformedScope(format!(
                    "expected an array of 2 fields, found {other:?}"
                )))
            }
        }

        let network_magic = decoder.u64().map_err(malformed)?;
        let shard = decoder.u8().map_err(malformed)?;

        if decoder.position() != scope.len() {
            return Err(Error::MalformedScope(format!(
                "{} trailing byte(s) after the scope",
                scope.len() - decoder.position()
            )));
        }

        Ok(Self::new(network_magic, shard))
    }

    /// Read the scope out of a layer descriptor, on the network the
    /// inscription's `position` names.
    pub fn read_descriptor(network_magic: u64, scope: &serde_json::Value) -> Result<Self, Error> {
        scope
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get("shard"))
            .and_then(|shard| shard.as_u64())
            .and_then(|shard| u8::try_from(shard).ok())
            .map(|shard| Self::new(network_magic, shard))
            .ok_or_else(|| {
                Error::MalformedScope(format!(
                    "expected only a shard from 0 to 255, found {:?}",
                    scope.to_string()
                ))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_encodings_round_trip() {
        for shard in [0, 23, 24, 255] {
            let scope = ShardScope::new(764824073, shard);

            assert_eq!(
                ShardScope::read_header(scope.header().unwrap().as_bytes()).unwrap(),
                scope
            );
            assert_eq!(
                ShardScope::read_descriptor(764824073, &scope.descriptor()).unwrap(),
                scope
            );
        }
    }

    #[test]
    fn a_shard_holds_the_hashes_its_number_starts() {
        let mut hash = [0xff; 32];
        hash[0] = 7;

        assert_eq!(shard_of(&hash), 7);
        ShardScope::new(2, 7).check(&hash).unwrap();

        let err = ShardScope::new(2, 8).check(&hash).unwrap_err();
        assert!(matches!(err, Error::WrongShard { shard: 8, .. }), "{err:?}");
    }

    #[test]
    fn malformed_headers_are_refused() {
        let encoded = |fields: &[u64]| {
            frame::encode(|e| {
                e.array(fields.len() as u64)?;
                for field in fields {
                    e.u64(*field)?;
                }
                Ok(())
            })
            .unwrap()
            .into_bytes()
        };

        let mut trailing = encoded(&[2, 0]);
        trailing.push(0x00);

        for bad in [
            encoded(&[2]),
            encoded(&[2, 256]),
            encoded(&[2, 0, 0]),
            trailing,
        ] {
            let err = ShardScope::read_header(&bad).unwrap_err();
            assert!(matches!(err, Error::MalformedScope(_)), "{bad:?}: {err:?}");
        }
    }

    #[test]
    fn malformed_descriptors_are_refused() {
        for bad in [
            json!(0),
            json!({}),
            json!({"shard": 256}),
            json!({"shard": -1}),
            json!({"shard": "0"}),
            json!({"shard": 0, "epoch": 1}),
        ] {
            let err = ShardScope::read_descriptor(2, &bad).unwrap_err();
            assert!(matches!(err, Error::MalformedScope(_)), "{bad}: {err:?}");
        }
    }

    /// A descriptor scope the error repeats is escaped, so a hostile key
    /// cannot write a terminal escape sequence into the report.
    #[test]
    fn a_malformed_descriptor_is_repeated_escaped() {
        let key: String = [0x1b, 0x9b, 0x202e]
            .into_iter()
            .filter_map(char::from_u32)
            .collect();

        let message = ShardScope::read_descriptor(2, &json!({ key.as_str(): 1 }))
            .unwrap_err()
            .to_string();

        assert!(!message.contains(|c| key.contains(c)), "{message:?}");
    }
}
