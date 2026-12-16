//! The anchor record: `[hash: bytes(32), body: bytes]`.
//!
//! `body` is the file verbatim and `hash` its blake2b-256, so a record proves
//! itself: [`decode`] refuses a body that is not the one its hash names. The
//! order of records is a property of the layer, held by [`OrderCheck`].

use blake2::{digest::consts::U32, Blake2b, Digest};
use minicbor::Decoder;
use stelae::{
    codec::{blob, close, fixed, open},
    frame::{self, CanonicalCbor},
};

use crate::Error;

/// What the codec helpers call the record. All three kinds share it.
const RECORD: &str = "anchor";

/// One off-chain file, as a layer carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnchorRecord {
    /// The hash registered on chain.
    pub hash: [u8; 32],
    /// The file, verbatim and never re-encoded.
    pub body: Vec<u8>,
}

impl AnchorRecord {
    /// A record as given. Nothing is checked until it is written.
    pub fn new(hash: [u8; 32], body: impl Into<Vec<u8>>) -> Self {
        Self {
            hash,
            body: body.into(),
        }
    }

    /// Refuse a body that is not the file `hash` names.
    pub fn check_body(&self) -> Result<(), Error> {
        check_body(&self.hash, &self.body)
    }
}

/// The hash a file is registered under: its blake2b-256.
pub fn body_hash(body: &[u8]) -> [u8; 32] {
    Blake2b::<U32>::digest(body).into()
}

pub(crate) fn check_body(hash: &[u8; 32], body: &[u8]) -> Result<(), Error> {
    let found = body_hash(body);

    if found != *hash {
        return Err(Error::BodyMismatch { hash: *hash, found });
    }

    Ok(())
}

/// Encoded byte length of `[hash: bytes(32), body: bytes]` for a body of
/// `body_len` bytes, without allocating the record.
pub(crate) fn encoded_len(body_len: usize) -> usize {
    let body_head = match body_len as u64 {
        0..=23 => 1,
        24..=255 => 2,
        256..=65_535 => 3,
        65_536..=4_294_967_295 => 5,
        _ => 9,
    };
    // array(2) + bytes(32) head + 32-byte hash + body head + body.
    (1usize + 2 + 32 + body_head).saturating_add(body_len)
}

/// The record's bytes. Encodes what it is given: the writer checks the body.
pub fn encode(record: &AnchorRecord) -> Result<CanonicalCbor, Error> {
    encode_parts(&record.hash, &record.body)
}

pub(crate) fn encode_parts(hash: &[u8; 32], body: &[u8]) -> Result<CanonicalCbor, Error> {
    Ok(frame::encode(|e| {
        e.array(2)?.bytes(hash)?.bytes(body)?;
        Ok(())
    })?)
}

pub fn decode(bytes: &[u8]) -> Result<AnchorRecord, Error> {
    let shape = |e: stelae::Error| match e {
        stelae::Error::MalformedRecord { reason, .. } => Error::MalformedRecord(reason),
        other => Error::Stelae(other),
    };

    let mut decoder = Decoder::new(bytes);

    open(RECORD, &mut decoder, 2).map_err(shape)?;

    let hash = fixed::<32>(RECORD, "hash", &mut decoder).map_err(shape)?;
    let body = blob(RECORD, "body", &mut decoder).map_err(shape)?;

    close(RECORD, &decoder, bytes).map_err(shape)?;
    check_body(&hash, body)?;

    Ok(AnchorRecord::new(hash, body))
}

/// Strictly ascending hash, compared as bytes, so no hash appears twice.
#[derive(Debug, Default, Clone, Copy)]
pub struct OrderCheck {
    last: Option<[u8; 32]>,
}

impl OrderCheck {
    pub fn check(&mut self, hash: &[u8; 32]) -> Result<(), Error> {
        if let Some(last) = self.last {
            if *hash <= last {
                return Err(Error::OutOfOrder { last, hash: *hash });
            }
        }

        self.last = Some(*hash);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(body: &[u8]) -> AnchorRecord {
        AnchorRecord::new(body_hash(body), body)
    }

    /// The hash is blake2b with a 32-byte output, not a truncated blake2b-512.
    #[test]
    fn the_body_hash_is_blake2b_256() {
        assert_eq!(
            hex::encode(body_hash(b"abc")),
            "bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"
        );
    }

    #[test]
    fn round_trips() {
        for original in [record(b""), record(b"{}"), record(&[0xff; 70_000])] {
            let encoded = encode(&original).unwrap();
            assert_eq!(decode(encoded.as_bytes()).unwrap(), original);
        }
    }

    #[test]
    fn a_body_its_hash_does_not_name_is_refused() {
        let mut bad = record(b"registered");
        bad.body = b"replaced".to_vec();

        for err in [
            bad.check_body().unwrap_err(),
            decode(encode(&bad).unwrap().as_bytes()).unwrap_err(),
        ] {
            assert!(matches!(err, Error::BodyMismatch { .. }), "{err:?}");
        }
    }

    #[test]
    fn a_wrong_width_hash_is_refused() {
        for width in [0, 28, 31, 33] {
            let bad = frame::encode(|e| {
                e.array(2)?.bytes(&vec![0u8; width])?.bytes(&[])?;
                Ok(())
            })
            .unwrap();

            let err = decode(bad.as_bytes()).unwrap_err();
            assert!(matches!(err, Error::MalformedRecord(_)), "{width}: {err:?}");
        }
    }

    #[test]
    fn a_wrong_shape_or_a_trailing_byte_is_refused() {
        let one_field = frame::encode(|e| {
            e.array(1)?.bytes(&body_hash(b""))?;
            Ok(())
        });
        let three_fields = frame::encode(|e| {
            e.array(3)?.bytes(&body_hash(b""))?.bytes(&[])?.u64(0)?;
            Ok(())
        });
        let text_body = frame::encode(|e| {
            e.array(2)?.bytes(&body_hash(b"{}"))?.str("{}")?;
            Ok(())
        });

        for bad in [one_field, three_fields, text_body] {
            let err = decode(bad.unwrap().as_bytes()).unwrap_err();
            assert!(matches!(err, Error::MalformedRecord(_)), "{err:?}");
        }

        let mut bytes = encode(&record(b"{}")).unwrap().into_bytes();
        bytes.push(0x00);
        assert!(matches!(decode(&bytes), Err(Error::MalformedRecord(_))));
    }

    #[test]
    fn hashes_only_ascend() {
        let mut order = OrderCheck::default();
        order.check(&[1; 32]).unwrap();
        order.check(&[2; 32]).unwrap();

        let repeated = order.check(&[2; 32]).unwrap_err();
        assert!(repeated.to_string().contains("appears twice"), "{repeated}");

        let backwards = order.check(&[1; 32]).unwrap_err();
        assert!(backwards.to_string().contains("follows"), "{backwards}");

        // A refused hash does not move the mark.
        order.check(&[3; 32]).unwrap();
    }

    #[test]
    fn encoded_len_matches_encode_across_cbor_length_boundaries() {
        for len in [0, 1, 23, 24, 255, 256, 65_535, 65_536] {
            let rec = AnchorRecord::new([0; 32], vec![0u8; len]);
            assert_eq!(
                encoded_len(len),
                encode(&rec).unwrap().as_bytes().len(),
                "{len}"
            );
        }
    }
}
