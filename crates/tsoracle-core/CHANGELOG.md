# Changelog

All notable changes to this crate are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/spec/v1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.4.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.3.1...tsoracle-core-v2.4.0) - 2027-01-01

### Added

- *(server)* limit timestamp lead over the leader clock ([#787](https://github.com/prisma-risk/tsoracle/pull/787))
- *(server)* answer only after a quorum confirms the leadership ([#781](https://github.com/prisma-risk/tsoracle/pull/781))

### Fixed

- *(server)* disable Nagle on timestamp and peer connections ([#788](https://github.com/prisma-risk/tsoracle/pull/788))

### Other

- describe the driver rules without the paxos driver ([#775](https://github.com/prisma-risk/tsoracle/pull/775))
- use the company name PrismaRisk Inc. in the source headers ([#771](https://github.com/prisma-risk/tsoracle/pull/771))

## [2.3.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.3.0...tsoracle-core-v2.3.1) - 2026-10-01

### Fixed

- *(server)* cap lease renewal issuance bounds ([#723](https://github.com/prisma-risk/tsoracle/pull/723))

## [2.3.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.2.0...tsoracle-core-v2.3.0) - 2026-07-07

### Added

- add lease API and safe frontier ([#660](https://github.com/prisma-risk/tsoracle/pull/660))

## [2.2.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.1.1...tsoracle-core-v2.2.0) - 2026-05-31

### Added

- atomic multi-key GetSeqBatch RPC ([#601](https://github.com/prisma-risk/tsoracle/pull/601))

## [2.1.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.1.0...tsoracle-core-v2.1.1) - 2026-05-30

### Fixed

- *(seq)* re-validate SeqKey on serde deserialize and dense snapshot restore ([#596](https://github.com/prisma-risk/tsoracle/pull/596))

## [2.1.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v2.0.0...tsoracle-core-v2.1.0) - 2026-05-30

### Added

- keyed dense sequences on openraft + format-activation rollout gate ([#585](https://github.com/prisma-risk/tsoracle/pull/585))
- *(server)* configurable GetSeq max count via ServerBuilder::max_seq_count ([#584](https://github.com/prisma-risk/tsoracle/pull/584))
- keyed dense sequence service (GetSeq) with file driver consensus support ([#579](https://github.com/prisma-risk/tsoracle/pull/579))

## [2.0.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v1.0.0...tsoracle-core-v2.0.0) - 2026-05-27

### Fixed

- *(core/allocator)* try_prepare_window_extension +1 overflow guard reported wrong operand ([#565](https://github.com/prisma-risk/tsoracle/pull/565))

### Other

- *(core)* use WindowGrant::new_unchecked in try_grant hot path ([#564](https://github.com/prisma-risk/tsoracle/pull/564))
- *(core)* [**breaking**] clearer leadership naming + Applied { high_water } ([#566](https://github.com/prisma-risk/tsoracle/pull/566))
- *(core)* extract advance_cursor helper from try_grant ([#563](https://github.com/prisma-risk/tsoracle/pull/563))
- *(core)* PhysicalMs newtype hoists 46-bit bound to type system ([#562](https://github.com/prisma-risk/tsoracle/pull/562))
- [**breaking**] relocate Clock to tsoracle-server ([#559](https://github.com/prisma-risk/tsoracle/pull/559))
- *(core)* PeerEndpoint newtype hoists scheme-less contract to type system ([#560](https://github.com/prisma-risk/tsoracle/pull/560))
- [**breaking**] relocate Bt to tsoracle-server, prune vestigial features ([#558](https://github.com/prisma-risk/tsoracle/pull/558))

## [0.2.5](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.2.4...tsoracle-core-v0.2.5) - 2026-05-26

### Added

- GetCurrentMaxSafe RPC ([#493](https://github.com/prisma-risk/tsoracle/pull/493))

## [0.2.4](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.2.3...tsoracle-core-v0.2.4) - 2026-05-26

### Fixed

- ship per-crate READMEs to crates.io ([#451](https://github.com/prisma-risk/tsoracle/pull/451))

### Other

- expand copyright header to full Apache 2.0 block and share it via scripts/header.txt ([#449](https://github.com/prisma-risk/tsoracle/pull/449))

## [0.2.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.2.2...tsoracle-core-v0.2.3) - 2026-05-25

### Fixed

- *(core)* normalize allocator write-back to a packable cursor ([#430](https://github.com/prisma-risk/tsoracle/pull/430))

### Other

- *(core)* extract validate_count to dedup the allocator count guard ([#428](https://github.com/prisma-risk/tsoracle/pull/428))

## [0.2.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.2.1...tsoracle-core-v0.2.2) - 2026-05-25

### Added

- *(core)* return CommitOutcome from try_commit_window_extension ([#365](https://github.com/prisma-risk/tsoracle/pull/365))
- *(core)* lift a shared TsoPeer type into tsoracle-core ([#266](https://github.com/prisma-risk/tsoracle/pull/266)) ([#325](https://github.com/prisma-risk/tsoracle/pull/325))

### Fixed

- *(core)* name all operands on window-extension overflow ([#384](https://github.com/prisma-risk/tsoracle/pull/384))
- *(core)* make WindowGrant valid-by-construction so first/last can't panic ([#363](https://github.com/prisma-risk/tsoracle/pull/363))

### Other

- reflect paxos stress topology in README and stress-testing guide ([#388](https://github.com/prisma-risk/tsoracle/pull/388))
- *(core)* extract projected_grant; try_grant writes back only on success ([#250](https://github.com/prisma-risk/tsoracle/pull/250)) ([#301](https://github.com/prisma-risk/tsoracle/pull/301))

## [0.2.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.2.0...tsoracle-core-v0.2.1) - 2026-05-24

### Fixed

- *(core)* return NotLeader from try_prepare_window_extension off-leader ([#251](https://github.com/prisma-risk/tsoracle/pull/251)) ([#280](https://github.com/prisma-risk/tsoracle/pull/280))
- *(core)* saturate SystemClock::now_ms instead of truncating ([#249](https://github.com/prisma-risk/tsoracle/pull/249)) ([#272](https://github.com/prisma-risk/tsoracle/pull/272))

## [0.2.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.1.4...tsoracle-core-v0.2.0) - 2026-05-23

### Fixed

- *(core)* [**breaking**] widen Epoch to u128 for lossless leader-epoch encoding ([#221](https://github.com/prisma-risk/tsoracle/pull/221))

### Other

- *(release)* version crates independently to fix release-plz resolution ([#223](https://github.com/prisma-risk/tsoracle/pull/223))
- add READMEs for the remaining published crates ([#213](https://github.com/prisma-risk/tsoracle/pull/213))
- *(paxos)* per-crate READMEs + driver-choice comparison ([#208](https://github.com/prisma-risk/tsoracle/pull/208))

## [0.1.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.1.2...tsoracle-core-v0.1.3) - 2026-05-22

### Added

- add opt-in bt cargo feature for error backtraces ([#120](https://github.com/prisma-risk/tsoracle/pull/120))
- tsoracle.rs marketing site ([#111](https://github.com/prisma-risk/tsoracle/pull/111))

### Other

- *(critical-path)* mark per-request and consensus files; drop shell lib.rs markers ([#113](https://github.com/prisma-risk/tsoracle/pull/113))

## [0.1.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-core-v0.1.0...tsoracle-core-v0.1.1) - 2026-05-21

### Added

- *(examples)* openraft-standalone + openraft-piggyback ([#20](https://github.com/prisma-risk/tsoracle/pull/20))

### Other

- *(readme)* refresh feature highlights for current capabilities ([#49](https://github.com/prisma-risk/tsoracle/pull/49))
- pre-seed per-crate CHANGELOG.md files ([#45](https://github.com/prisma-risk/tsoracle/pull/45))
- *(hooks)* auto-install pre-commit hook via husky-rs ([#35](https://github.com/prisma-risk/tsoracle/pull/35))
- *(core)* drop panicking convenience wrappers from Allocator ([#34](https://github.com/prisma-risk/tsoracle/pull/34))
- *(perf)* add performance-critical-path guard ([#30](https://github.com/prisma-risk/tsoracle/pull/30))
- *(lints)* warn on unwrap/expect in non-test code ([#28](https://github.com/prisma-risk/tsoracle/pull/28))
- address final-review findings ([#21](https://github.com/prisma-risk/tsoracle/pull/21))
- correct contrib.rocks attribution in README.md
- add contributors section in README.md
- update badges in README.md

## [0.1.0] - 2026-05-21

Initial release.
