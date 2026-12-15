# The `cardano.anchors` profile

The off-chain metadata that Cardano's ledger pins by hash. A pool, a DRep or a
governance action registers an **anchor** on chain: a URL and the blake2b-256
of the file it points at. This profile carries the files, one snapshot per
epoch, so a file outlives its URL and anyone can check it against the chain.

This document is the profile's normative half; the protocol's is
[`SPEC.md`](../SPEC.md). Decision 0095 adopted the profile. It is an
[ecosystem profile](../SPEC.md#vendor-and-ecosystem-profiles): any
implementation can produce and read it, and no company owns it. The crate
[`stelae-anchors`](src/lib.rs) implements its records, shards and layers
against `stelae` and `stelae-driver` alone. It doesn't seal or validate a whole
snapshot yet.

## Identity

| Field | Value |
| --- | --- |
| Profile name | `cardano.anchors` |
| Profile version | `1` |
| Layer kinds | `anchors-pool`, `anchors-drep`, `anchors-proposal` |
| Media type | `application/vnd.cardano.stelae.{kind}.v1+zstd` |
| Repository | `cardano/<network>/anchors` |
| `position` | `{"networkMagic": m, "epoch": N}` |
| `parameters` | `schemas` and `coverage`, [below](#parameters) |
| Compression | `zstd`, level 9 |

The vendor token is the ecosystem, `cardano`. Compression is transport policy:
a layer's identity is the digest of its uncompressed bytes.

Only content pinned by a hash registered on chain belongs here. Token
metadata, which no on-chain hash pins, is not a kind of this profile.

## Numbering and the cut

The profile numbers its snapshots as every Cardano profile does (decision
0080, point 7):

- Sequence N is the cut that opens epoch N.
- Its tag is `epoch-N`, with no zero padding. `latest` follows the newest
  `epoch-N`.
- `position.epoch` is equal to the sequence.

The **ledger state at the cut** is the state after the transition into epoch N
and after the first block of epoch N. A Dolos snapshot at the same sequence is
taken at this cut, but its rows are not the ledger's entities one for one: it
may still list a pool, a DRep or a governance action that the ledger has
already removed, and may keep a DRep's anchor that the ledger has cleared.
Neither is in the active set.

## The active set

The expected keys of a snapshot are its **active set**: the hashes of the
anchors that the ledger state at the cut holds, per kind.

| Kind | Anchors in the active set |
| --- | --- |
| `anchors-pool` | the metadata anchor of every registered pool, from its parameters in force at the cut. A retiring pool is included until it is retired. |
| `anchors-drep` | the anchor of every registered DRep, as the ledger holds it: the one its latest registration or update set. An update that carries no anchor clears it. An expired DRep is included. |
| `anchors-proposal` | the anchor of the proposal procedure, for every governance action the ledger has not yet removed. An action that proposes a constitution also carries the constitution's own anchor, which is not included. |

An entity with no anchor adds nothing. Neither does a pool whose metadata hash
is not 32 bytes long, which the ledger does not rule out. Entities of one kind
that register the same hash add it once. A hash that two kinds expect is in
both sets, and its file goes in a layer of each.

The active set is restated whole at every sequence. An anchor whose entity
left the ledger, or replaced it, is absent from the next snapshot and stays in
the earlier ones.

## Diff and tip

Every layer goes in the inscription's `tip`, and `diff` is always empty, in the
first snapshot of a lineage too. No layer is ever final: entities come and go,
and a missing file may be obtained later.

**Tips are kept.** The profile declares [kept tips](../SPEC.md#kept-tips): a
registry that hosts an anchors repository keeps the tip of every snapshot for
as long as the lineage is kept.

`tip` lists the layers by kind, in the order `anchors-pool`, `anchors-drep`,
`anchors-proposal`, and within a kind by ascending shard. A snapshot that
holds no file lists no layer, so it has no tip manifest, and it is published
all the same: the lineage has no gap.

## Layers

Each kind is split into 256 shards by the first byte of the hash. A layer holds
one shard of one kind. A shard with no record has no layer, so a snapshot
lists at most 768. A shard whose records did not change keeps its `diffId`
from one snapshot to the next, so a registry stores its blob once when both
were compressed alike.

### Scope

| Where | Form |
| --- | --- |
| Layer header | `[network_magic, shard]` |
| Inscription descriptor | `{"shard": n}` |

`shard` is an integer from 0 to 255. The descriptor leaves the network out: the
inscription's `position` names it. A reader refuses a layer whose header scope
is not its descriptor's on the header's network; checking that network against
`position` is the consumer's part.

### Records

```
[hash: bytes(32), body: bytes]
```

- `hash` is the hash registered on chain.
- `body` is the file, verbatim: the bytes the hash was computed over. It is
  never parsed and re-encoded.

Records run in ascending order of `hash`, compared as bytes, and each hash
appears once. `blake2b-256(body)` is equal to `hash`, and the first byte of
`hash` is the layer's shard. A reader refuses a layer that breaks any of these.

An encoded record is at most 16 MiB (16,777,216 bytes), its hash and CBOR
framing included. The ceiling binds both ends: a publisher does not write a
larger record, and a reader refuses a layer that holds one. A file that does
not fit is therefore never published. Its hash stays in the active set, so
`coverage` counts it as expected and not as present.

The three kinds share this record. What a body means, such as the JSON a
standard prescribes, is outside the profile: a file that matches its hash is
valid whatever it contains.

## Parameters

```json
{ "schemas": {"anchors-pool": 1, "anchors-drep": 1, "anchors-proposal": 1},
  "coverage": {
    "anchors-pool":     {"expected": 3, "expectedDigest": "…", "present": 2},
    "anchors-drep":     {"expected": 1, "expectedDigest": "…", "present": 1},
    "anchors-proposal": {"expected": 0, "expectedDigest": "…", "present": 0} } }
```

`schemas` gives each kind's schema revision, `1` in this version. `coverage`
commits to the active set and reports how much of it the snapshot holds:

- `expected` is the number of hashes in the kind's active set.
- `expectedDigest` is the sha256 over those hashes, as 32 raw bytes each, in
  ascending order and concatenated, in lowercase hex with no prefix. For an
  empty set it is the sha256 of no bytes.
- `present` is the number of records in the kind's layers, header records left
  out. It is never above `expected`.

Both objects always have an entry for each of the three kinds, a kind with no
layer included.

## Trust model

The profile's layers are [observed data](../SPEC.md#observed-data). The chain
fixes which files are expected and what each one contains; which of them a
publisher holds is an observation. This is the profile's policy:

- **A snapshot is valid, not complete.** It is valid when every record is, its
  hash is in its kind's active set, and `coverage` agrees with both the chain
  and the layers. A snapshot that holds no file at all can be valid.
- **A signature attests validity.** It says that every record is valid and that
  the active set the snapshot commits to is the chain's at that cut. It never
  says that the snapshot is complete. `coverage` says how many files are
  missing. A signature covers the snapshot it signs, and not the records of the
  earlier ones that snapshot links to.
- **One honest signer suffices.** An invalid record cannot pass its hash
  check against the chain. A reader checks each body against its `hash`
  itself, and relies on the signer only for that `hash` being in the active
  set, which anyone who holds the chain can check too.
- **Inscriptions are not reproduced.** Two honest publishers may hold different
  files and publish different inscriptions for one sequence.
- **Publishers converge by union.** They converge on layer sets and coverage,
  by taking the union of their valid records, and never on inscription digests:
  `previous` is part of an inscription's identity.

A publisher that obtains a file after a snapshot was published puts it in its
next snapshot whose active set expects it. Published snapshots are never
amended.

## Consuming a snapshot

- **For the active set**, read the latest snapshot.
- **For every file the lineage holds**, read each sequence and take the union
  of the records. A chain walk does not do this: it reads no tip but the
  head's, so each sequence is read as a head, under its own tag. A layer whose
  `diffId` was already read holds nothing new. A signature on the latest
  snapshot does not vouch for the records of the others: each needs a
  signature of its own, or a check of its hashes against the chain.

A reader checks every body against its hash, signed or not. A reader that also
holds the chain can compute the active set and compare it with
`expectedDigest`.

Below the [record ceiling](#records), size limits are the consumer's. The
profile sets no lower one, and a reader applies its own. A body over a reader's
own limit is one that reader does not use, and it does not make the snapshot
invalid.
