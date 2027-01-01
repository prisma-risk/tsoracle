# Changelog

All notable changes to this crate are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/spec/v1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.1.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v3.0.0...tsoracle-driver-openraft-v3.1.0) - 2027-01-01

### Added

- *(server)* answer only after a quorum confirms the leadership ([#781](https://github.com/prisma-risk/tsoracle/pull/781))

### Fixed

- *(client)* wait for the next leader during an election ([#777](https://github.com/prisma-risk/tsoracle/pull/777))

### Other

- describe the driver rules without the paxos driver ([#775](https://github.com/prisma-risk/tsoracle/pull/775))

## [3.0.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.4.1...tsoracle-driver-openraft-v3.0.0) - 2026-12-08

### Fixed

- *(openraft)* [**breaking**] upgrade to openraft 0.10.2 and recover discarded advances ([#764](https://github.com/prisma-risk/tsoracle/pull/764))

### Other

- *(toolchain)* build with Rust 1.100.0 ([#757](https://github.com/prisma-risk/tsoracle/pull/757))

## [2.4.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.4.0...tsoracle-driver-openraft-v2.4.1) - 2026-10-01

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus

## [2.4.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.3.1...tsoracle-driver-openraft-v2.4.0) - 2026-09-14

### Added

- *(openraft)* upgrade to alpha.33 ([#711](https://github.com/prisma-risk/tsoracle/pull/711))
- *(driver-openraft)* persist stamping leases behind write version 7 ([#708](https://github.com/prisma-risk/tsoracle/pull/708))

## [2.3.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.3.0...tsoracle-driver-openraft-v2.3.1) - 2026-09-13

### Other

- clean up stale abstractions ([#704](https://github.com/prisma-risk/tsoracle/pull/704))
- bump toolchain to 1.96.1 and MSRV to 1.96 ([#690](https://github.com/prisma-risk/tsoracle/pull/690))

## [2.3.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.2.1...tsoracle-driver-openraft-v2.3.0) - 2026-07-11

### Added

- *(openraft)* upgrade to alpha.29 ([#670](https://github.com/prisma-risk/tsoracle/pull/670))

## [2.2.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.2.0...tsoracle-driver-openraft-v2.2.1) - 2026-07-07

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus

## [2.2.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.1.0...tsoracle-driver-openraft-v2.2.0) - 2026-05-31

### Added

- *(admin)* capability reports ([#604](https://github.com/prisma-risk/tsoracle/pull/604))

## [2.1.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.0.1...tsoracle-driver-openraft-v2.1.0) - 2026-05-31

### Added

- atomic multi-key GetSeqBatch RPC ([#601](https://github.com/prisma-risk/tsoracle/pull/601))

## [2.0.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v2.0.0...tsoracle-driver-openraft-v2.0.1) - 2026-05-30

### Fixed

- *(seq)* re-validate SeqKey on serde deserialize and dense snapshot restore ([#596](https://github.com/prisma-risk/tsoracle/pull/596))

## [2.0.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v1.0.1...tsoracle-driver-openraft-v2.0.0) - 2026-05-30

### Added

- keyed dense sequences on openraft + format-activation rollout gate ([#585](https://github.com/prisma-risk/tsoracle/pull/585))

### Other

- *(e2e)* retire synthetic e2e-max-readable-next; soak real dense v4→v5 activation ([#588](https://github.com/prisma-risk/tsoracle/pull/588))
- *(consensus)* [**breaking**] typed AdvanceOutOfRange variant end-to-end ([#569](https://github.com/prisma-risk/tsoracle/pull/569))

## [1.0.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v1.0.0...tsoracle-driver-openraft-v1.0.1) - 2026-05-27

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus

## [0.3.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.3.2...tsoracle-driver-openraft-v0.3.3) - 2026-05-26

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus

## [0.3.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.3.1...tsoracle-driver-openraft-v0.3.2) - 2026-05-26

### Added

- *(openraft-toolkit)* version-neutral e2e-max-readable-next feature ([#468](https://github.com/prisma-risk/tsoracle/pull/468))
- *(driver-openraft)* format-migration observability and runbook ([#467](https://github.com/prisma-risk/tsoracle/pull/467))
- *(driver-openraft)* joiner gate and migration-on-next-write tests ([#465](https://github.com/prisma-risk/tsoracle/pull/465))
- *(driver-openraft)* apply-keyed activation barrier with subset gate ([#464](https://github.com/prisma-risk/tsoracle/pull/464))
- *(driver-openraft)* add format-activation gate and Capabilities RPC ([#463](https://github.com/prisma-risk/tsoracle/pull/463))
- *(openraft-toolkit)* add ActiveWriteVersion cell and version constants ([#460](https://github.com/prisma-risk/tsoracle/pull/460))
- *(openraft-toolkit)* route RocksdbLogStore log/meta codec through LogStoreCodec provider seam ([#459](https://github.com/prisma-risk/tsoracle/pull/459))

### Fixed

- *(driver-openraft)* enforce lower-bound on format activation target ([#479](https://github.com/prisma-risk/tsoracle/pull/479))

## [0.3.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.3.0...tsoracle-driver-openraft-v0.3.1) - 2026-05-26

### Added

- runtime dynamic membership (openraft) — admin trait, gRPC AdminService, tsoracle admin CLI ([#453](https://github.com/prisma-risk/tsoracle/pull/453))

### Fixed

- ship per-crate READMEs to crates.io ([#451](https://github.com/prisma-risk/tsoracle/pull/451))

### Other

- expand copyright header to full Apache 2.0 block and share it via scripts/header.txt ([#449](https://github.com/prisma-risk/tsoracle/pull/449))

## [0.3.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.2.3...tsoracle-driver-openraft-v0.3.0) - 2026-05-25

### Added

- *(codec)* lift codec_io_error into tsoracle-codec ([#431](https://github.com/prisma-risk/tsoracle/pull/431))
- *(driver-openraft)* [**breaking**] membership-driven peer addressing ([#408](https://github.com/prisma-risk/tsoracle/pull/408))

### Fixed

- *(server)* enforce LeaderState::Follower driver contracts with a debug guard ([#439](https://github.com/prisma-risk/tsoracle/pull/439))
- *(driver-openraft)* make snapshot publish monotone to close build/install TOCTOU ([#426](https://github.com/prisma-risk/tsoracle/pull/426))

### Other

- *(fuzz)* decode the openraft meta corpus through the version frame ([#415](https://github.com/prisma-risk/tsoracle/pull/415))

## [0.2.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.2.2...tsoracle-driver-openraft-v0.2.3) - 2026-05-25

### Added

- *(consensus)* give the high-water advance rule a single home via AdvancePayload::merge ([#369](https://github.com/prisma-risk/tsoracle/pull/369))
- *(core)* lift a shared TsoPeer type into tsoracle-core ([#266](https://github.com/prisma-risk/tsoracle/pull/266)) ([#325](https://github.com/prisma-risk/tsoracle/pull/325))
- *(consensus)* unify HighWaterCommand advance naming across backends ([#323](https://github.com/prisma-risk/tsoracle/pull/323))
- *(openraft-toolkit)* promote leadership stream by-value entry to stable API ([#310](https://github.com/prisma-risk/tsoracle/pull/310))

### Fixed

- *(openraft-toolkit)* version-frame the log-store meta column ([#331](https://github.com/prisma-risk/tsoracle/pull/331)) ([#390](https://github.com/prisma-risk/tsoracle/pull/390))
- *(deps)* remove unused production dependencies ([#378](https://github.com/prisma-risk/tsoracle/pull/378))
- *(consensus)* reject out-of-range high-water advance before persisting ([#360](https://github.com/prisma-risk/tsoracle/pull/360))

### Other

- *(fuzz)* fuzz the openraft meta-column bare-postcard decode ([#372](https://github.com/prisma-risk/tsoracle/pull/372))
- *(fuzz)* fuzz the full openraft Entry log record ([#368](https://github.com/prisma-risk/tsoracle/pull/368))
- *(driver-openraft)* run the harness tests under tokio virtual time ([#319](https://github.com/prisma-risk/tsoracle/pull/319))

## [0.2.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.2.1...tsoracle-driver-openraft-v0.2.2) - 2026-05-24

### Added

- pin an on-disk schema version for snapshots, log entries, and meta records ([#291](https://github.com/prisma-risk/tsoracle/pull/291))

### Other

- *(driver-openraft)* narrow OpenraftHighWaterHost to a metrics-only accessor ([#95](https://github.com/prisma-risk/tsoracle/pull/95)) ([#296](https://github.com/prisma-risk/tsoracle/pull/296))

## [0.2.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.2.0...tsoracle-driver-openraft-v0.2.1) - 2026-05-24

### Added

- populate NOT_LEADER hints with leader endpoint and epoch (#88, #125) ([#234](https://github.com/prisma-risk/tsoracle/pull/234))

### Fixed

- *(driver-openraft)* validate snapshot meta.last_log_id against payload.last_applied ([#276](https://github.com/prisma-risk/tsoracle/pull/276))

## [0.2.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.1.4...tsoracle-driver-openraft-v0.2.0) - 2026-05-23

### Fixed

- *(core)* [**breaking**] widen Epoch to u128 for lossless leader-epoch encoding ([#221](https://github.com/prisma-risk/tsoracle/pull/221))

### Other

- *(release)* version crates independently to fix release-plz resolution ([#223](https://github.com/prisma-risk/tsoracle/pull/223))
- add READMEs for the remaining published crates ([#213](https://github.com/prisma-risk/tsoracle/pull/213))

## [0.1.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.1.2...tsoracle-driver-openraft-v0.1.3) - 2026-05-22

### Fixed

- *(driver-openraft)* map RaftError::Fatal to PermanentDriver ([#112](https://github.com/prisma-risk/tsoracle/pull/112))

### Other

- *(critical-path)* mark per-request and consensus files; drop shell lib.rs markers ([#113](https://github.com/prisma-risk/tsoracle/pull/113))

## [0.1.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-driver-openraft-v0.1.0...tsoracle-driver-openraft-v0.1.1) - 2026-05-21

### Other

- release v0.1.1 ([#51](https://github.com/prisma-risk/tsoracle/pull/51))

## [0.1.0] - 2026-05-21

Initial release.
