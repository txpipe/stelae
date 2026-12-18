# Changelog

All notable changes to this project will be documented in this file.

## [0.10.1] - 2026-12-18

### 🚀 Features

- *(anchors)* Add --through to anchors backfill (chart 0.6.1) (#63)

## [0.10.0] - 2026-12-17

### 🚀 Features

- Add the stelae-anchors crate (#57)
- Seal, validate and read snapshots in stelae-anchors (#58)
- *(cardano)* Publish cardano.anchors snapshots at epoch boundaries (#59)
- *(cardano)* Fetch off-chain anchor bodies when publishing cardano.anchors (#60)
- *(cardano)* Add whole-history cardano.anchors backfill command (#61)
- *(chart)* Add cardano.anchors settings and backfill job to dolos-publisher (#62)

### 📚 Documentation

- Specify ecosystem profiles and the cardano.anchors profile (#56)

### Release

- V0.10.0

## [0.9.1] - 2026-12-08

### Build

- Move the Dolos pin to its Pallas 1.5.0-rc.3 build (#52)
- Move the Dolos pin to its Pallas 1.5.1 build (#53)
- Refresh dependencies and accept a nightly-only dalek backend advisory (#55)
- Move the Dolos pin to pick up recent sync fixes (#54)

### Release

- V0.9.1

## [0.9.0] - 2026-11-22

### 🚀 Features

- Let the registry chart render a writer that cannot delete (#48)
- Publish the Helm charts as OCI packages on release (#49)
- Run the publisher chart on a schedule (#50)
- Check that a network's published snapshots are fresh (#51)

### Release

- V0.9.0

## [0.8.0] - 2026-11-21

### 🐛 Bug Fixes

- Refuse manifest fields outside the snapshot's closed shape (#46)
- Bound the config blob size a manifest claims, and escape document text in errors (#45)

### Build

- [**breaking**] Move the publisher host to the Dolos v2-beta.1 store contract (#47)

### Release

- V0.8.0

## [0.7.1] - 2026-11-20

### 🚀 Features

- Let an operator set the single-request upload size (#43)

### 🚜 Refactor

- Say "snapshot" for the published artifact in the publisher host (#42)

### Release

- V0.7.1 (#44)

## [0.7.0] - 2026-11-18

### 🚀 Features

- Add the io.txpipe.cardano.blocks profile crate (#29)
- [**breaking**] List an inscription's layers as diff and tip, linked by previous (#31)
- [**breaking**] Upload and list only a publish's own layers (#32)
- [**breaking**] Publish each sequence as a diff manifest and a tip manifest (#33)
- [**breaking**] Resolve a snapshot by walking its chain (#35)
- Build a blocks snapshot from immutable files (#34)
- [**breaking**] Hold a repository in a directory as an OCI image layout (#36)
- [**breaking**] Move the publisher host onto the diff chain (#37)
- Plan the rebuild of a lineage from before the diff chain (#39)
- [**breaking**] Publish a blocks snapshot at every boundary (#38)
- Write a rebuilt lineage to the network root's dolos repository (#41)
- Re-encode an old lineage's blocks layers under the blocks profile (#40)

### 🚜 Refactor

- [**breaking**] Name the protocol's artifact a snapshot in stelae and stelae-driver (#28)
- [**breaking**] Move the manifest into a protocol module outside the oci feature (#30)

### Build

- Pin the publisher host to the Stelae revision its Dolos uses (#27)

### Release

- V0.7.0

## [0.6.0] - 2026-11-12

### 🚀 Features

- [**breaking**] Prepare bounded batches across replay boundaries (#19)
- [**breaking**] Publish prepared batches in order and recover safely (#20)
- [**breaking**] Retry failed and truncated registry reads with a longer backoff (#23)
- Stream layers in order, read ahead by the registry transport (#24)
- Let the publisher chart set batching (#25)

### 🔧 Continuous Integration

- Move the macOS test job to macos-15 (#21)

### 🧪 Testing

- Prove batched publication's parity and measure its cost (#22)

### Release

- V0.6.0

## [0.5.2] - 2026-11-04

### 🚀 Features

- Support opt-in direct S3 uploads to Zot blob storage (#18)

### Release

- V0.5.2

## [0.5.1] - 2026-11-03

### 🚀 Features

- [**breaking**] Pin the frozen Dolos v2 profile at e39a38a3 (#15)
- [**breaking**] Name the OCI envelope a snapshot (#17)
- [**breaking**] Refuse the `.stele.` infix and freeze SPEC at protocol v1 (#16)

### 🐛 Bug Fixes

- *(deps)* Move the dolos pin to c5e4f77e and clear the cargo deny advisories (#14)

### Release

- V0.5.1

## [0.5.0] - 2026-11-01

### 🚀 Features

- Mount the publisher's /data from an optional persistent claim (#10)
- `stelae-publisher digest | verify | inspect` replace `dolos snapshot` (#13)

### 🐛 Bug Fixes

- *(deps)* Move to zstd 0.14 and update tokio (#12)

### Release

- V0.5.0

## [0.4.0] - 2026-10-30

### 🚀 Features

- [**breaking**] Name payload media types `.stelae.`, accepting `.stele.` for one release (#8)
- [**breaking**] Move the publisher onto the Dolos v2 configuration (#9)

### Release

- V0.4.0

## [0.3.1] - 2026-10-21

### ⚙️ Miscellaneous Tasks

- Raise rustls trust components and move the publisher base to cc-debian13 (#7)

### Release

- V0.3.1

## [0.3.0] - 2026-09-14

### 🚀 Features

- Add Kubernetes deployment units (#2)
- Add Stelae-owned Cardano publisher host (#3)

### 🔧 Continuous Integration

- Package the Stelae publisher image and deployment chart (#5)

### ⚙️ Miscellaneous Tasks

- Prove Stelae publisher host parity (#4)
- Pin cleaned Dolos publisher graph (#6)

### Release

- V0.3.0

## [0.2.0] - 2026-09-02

### 📚 Documentation

- The registry gate lives here by responsibility, not leftovers

### ⚡ Performance

- *(dir)* A directory states its blob map instead of rebuilding it (#1)

### ⚙️ Miscellaneous Tasks

- Adopt the dolos release flow (cargo-release + git-cliff)

### Release

- V0.2.0

### Spec

- Stand alone — why-OCI, retention policy, the client read order
- State the schemas gate precisely — presence, with zero as absence

## [0.1.0] - 2026-09-02

### 🚀 Features

- *(stelae)* Setup a walking skeleton for the Stelae protocol (#1147)
- *(stelae)* Read layers as a stream, bounded by one record (#1148)
- *(stelae)* Write layers as a stream, bounded by one record (#1167)
- *(stelae)* Push and pull a stele to an OCI registry (#1170)
- *(snapshot)* Publish a stele into a registry, and only what is new (#1173)
- *(snapshot)* Restore from a registry, and survive being interrupted (#1176)
- *(stelae)* Authenticate a registry with basic credentials (#1184)
- *(stelae)* Give a publisher digest, verify and inspect capabilities (#1188)
- *(stelae)* Run preflight rules before publish / restore (#1192)
- *(stelae)* Support resume of interrupted publish (#1200)
- *(stelae)* Introduce restore / publish progress reports (#1210)
- *(stelae)* Make an unknown layer kind skippable at restore, strict at publish (#1242)
- *(snapshot)* Retain state dumps at configured epochs (#1246)

### 🐛 Bug Fixes

- *(stelae)* A registry client should not need a C toolchain (#1180)
- *(stelae)* Hold a publisher to the record ceiling its reader enforces (#1182)
- *(stelae)* Specify the manifest third parties read, and prove it in CI (#1183)
- *(stelae)* A blob that already exists is a dedup, not a rename (#1187)
- *(stelae)* Improve error messages on staging dir preflight checks (#1202)
- *(stelae)* Retry a read the OS interrupted instead of failing the layer (#1254)

### 🚜 Refactor

- *(stelae)* Improve DRY on layer opening prologue (#1201)
- *(stelae)* Move the dolos-free residue out of the profile (#1285)
- *(stelae)* Make the chained-publish lifecycle profile-generic (#1286)
- *(stelae)* Make the snapshot and restore commands parse and render (#1288)
- *(stelae)* Close out the repo-split leftovers (#1290)

### ⚡ Performance

- *(stelae)* Move a publish's layer round trips concurrently (#1260)
- *(snapshot)* Produce a publish's layers from a pool of workers (#1272)
- *(stelae)* Send 4 MiB upload chunks instead of 1 MiB (#1273)
- *(stelae)* Push a layer that fits as one request (#1277)

### 🧪 Testing

- *(stelae)* Point the oci harness at a deployed registry (#1185)

### ⚙️ Miscellaneous Tasks

- Stand the extracted crates up as their own workspace

<!-- generated by git-cliff -->
