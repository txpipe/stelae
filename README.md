# Stelae

A deterministic, content-addressed snapshot protocol for large reproducible
datasets, distributed through OCI registries.

A Stelae *snapshot* is a set of compressed layers plus an **inscription**:
a canonical (RFC 8785) JSON document listing the uncompressed digest of every
layer along with the profile, sequence and position that identify what the
snapshot is *of*. Determinism is anchored on the inscription's sha256:
independent parties that hold the same data produce byte-identical
inscriptions, whatever compressed their blobs. The payload is opaque to the
protocol — a **profile** names the layer kinds, scopes and parameters, so any
project shipping large reproducible datasets can put its snapshots beside anyone
else's in the same registry without colliding or forking the spec.

The protocol was designed for [Dolos](https://github.com/txpipe/dolos), the
Cardano data node, whose `io.txpipe.dolos.cardano` profile remains its first
producer and consumer; it carries no Cardano assumption.

## Crates

| Crate | What it is |
| --- | --- |
| [`stelae`](stelae/) | The wire protocol: framing, inscription, digests, plan/resume, the directory and OCI transports. The normative crate — a third party implements a profile against this and nothing else. |
| [`stelae-driver`](stelae-driver/) | Profile-generic lifecycle machinery: the chained-publish lifecycle, restore budget/checkpoint, preflight, retry, reporting. A profile author's toolkit, never required for wire compatibility. |
| [`stelae-blocks`](stelae-blocks/) | The `io.txpipe.cardano.blocks` profile: one layer of raw Cardano blocks per epoch, for any client. Its codec, a writer and a reader; no node dependency. Behind its `hardano` feature, a blocks snapshot built from the Haskell node's immutable files, through pallas. Specified in [`stelae-blocks/PROFILE.md`](stelae-blocks/PROFILE.md). |
| [`stelae-anchors`](stelae-anchors/) | The `cardano.anchors` profile: the off-chain metadata files that Cardano pins by hash. Its record codec, and a writer and a reader for its sharded layers; no node dependency. Specified in [`stelae-anchors/PROFILE.md`](stelae-anchors/PROFILE.md). |
| [`stelae-cardano`](stelae-cardano/) | Cardano application integration: cold-start restore, publication policy and the sequential Mithril backfill state machine. The only workspace crate allowed to depend on Dolos. |
| [`stelae-publisher`](stelae-publisher/) | The `stelae-publisher` executable and its operator-facing commands. |

Publisher commands (`initialize`, `publish`, `backfill`, `run`, `digest`,
`verify` and `inspect` for reading and reproducing published snapshots, and
`rebuild` for planning a lineage from before the diff chain, `rebuild
blocks` for re-encoding its blocks, and `freshness` for checking that a
network's latest snapshot is as recent as a deadline), configuration precedence and persisted-state contracts are documented in
[docs/publisher.md](docs/publisher.md). Reproducible image inputs,
release provenance and a fresh lineage's first publication on the chart are in
[docs/publisher-packaging.md](docs/publisher-packaging.md).

The boundary proof lives in the test suite: `stelae/tests/toy_profile.rs`
implements a second, trivial profile against the protocol surface alone.

## Kubernetes

[`k8s/`](k8s/) contains the instance-agnostic Helm deployment units for the
Stelae publisher and registry.

## Specification

The normative specification is [`SPEC.md`](SPEC.md). The Dolos profile's own
half — its layer kinds, record shapes, cut point, and pipelines — lives with
Dolos, in
[`crates/snapshot/PROFILE.md`](https://github.com/txpipe/dolos/blob/main/crates/snapshot/PROFILE.md).

Both are frozen with Dolos v2: protocol version 1 and the
`io.txpipe.dolos.cardano` profile at version 1. Later changes follow the
compatibility rules in [`SPEC.md`](SPEC.md#compatibility).

The blocks profile, `io.txpipe.cardano.blocks`, is specified with its crate,
in [`stelae-blocks/PROFILE.md`](stelae-blocks/PROFILE.md).

The anchors profile, `cardano.anchors`, is specified in
[`stelae-anchors/PROFILE.md`](stelae-anchors/PROFILE.md): the off-chain
metadata files that Cardano pools, DReps and governance actions register by
hash, one snapshot per epoch. It is an
[ecosystem profile](SPEC.md#vendor-and-ecosystem-profiles), owned by no
company, and its data is [observed](SPEC.md#observed-data): a signature on it
means that every file is valid, not that none is missing. The crate writes and
reads the profile's layers; nothing seals a snapshot of it yet.

A snapshot's OCI manifest names the envelope `artifactType`
`application/vnd.stelae.snapshot.v1`. Readers refuse the retired
`application/vnd.stelae.stele.v1` envelope.

## Versioning

The two crates version in lockstep, restarting at `0.x` for the protocol's
own API maturity; `stelae-driver` depends on `stelae` with an exact pin, and
every release is a single tag covering both. Consumers pin a tag, never a
branch. The crates are distributed through this repository as a git
dependency; crates.io names are deferred until a consumer outside TxPipe
needs them (the name `stelae` is taken by an unrelated crate).

`minicbor` is pinned to the 0.26 line deliberately: it is the line
[pallas](https://github.com/txpipe/pallas) pulls in, so the Dolos profile
encodes against the same codec the protocol does. Moving it is a
byte-compatibility question, not a dependency bump.

## License

Apache-2.0.
