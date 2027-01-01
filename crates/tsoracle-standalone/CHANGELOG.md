# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.0.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v2.0.0...tsoracle-standalone-v3.0.0) - 2027-01-01

### Fixed

- *(server)* disable Nagle on timestamp and peer connections ([#788](https://github.com/prisma-risk/tsoracle/pull/788))
- [**breaking**] end each openraft peer call and each server stop at a limit ([#782](https://github.com/prisma-risk/tsoracle/pull/782))

## [2.0.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.5.2...tsoracle-standalone-v2.0.0) - 2026-12-23

### Removed

- [**breaking**] remove the paxos driver ([#776](https://github.com/prisma-risk/tsoracle/pull/776)). The `paxos` feature, `PaxosConfig` and `DriverConfig::Paxos` are removed. `tsoracle-standalone` 1.5.2 is the last version with the driver, and it stays on crates.io. `tsoracle-driver-paxos` 2.0.6 and `tsoracle-paxos-toolkit` 1.0.7 also stay on crates.io, but they get no more releases. A paxos cluster cannot change in place to `openraft`: the new timestamps can be equal to or lower than the old ones. Read [the note for operators](https://github.com/prisma-risk/tsoracle/blob/main/docs/deployment.md#the-paxos-driver-is-removed) before you upgrade a paxos cluster.

### Fixed

- *(openraft)* [**breaking**] upgrade to openraft 0.10.2 and recover discarded advances ([#764](https://github.com/prisma-risk/tsoracle/pull/764))

## [1.5.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.5.1...tsoracle-standalone-v1.5.2) - 2026-10-31

### Other

- updated the following local packages: tsoracle-driver-file

## [1.5.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.5.0...tsoracle-standalone-v1.5.1) - 2026-10-01

### Other

- updated the following local packages: tsoracle-core, tsoracle-server, tsoracle-consensus, tsoracle-driver-file, tsoracle-driver-openraft, tsoracle-paxos-toolkit, tsoracle-driver-paxos

## [1.5.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.4.3...tsoracle-standalone-v1.5.0) - 2026-09-14

### Added

- *(openraft)* upgrade to alpha.33 ([#711](https://github.com/prisma-risk/tsoracle/pull/711))

## [1.4.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.4.2...tsoracle-standalone-v1.4.3) - 2026-09-13

### Other

- updated the following local packages: tsoracle-server, tsoracle-driver-openraft, tsoracle-driver-paxos

## [1.4.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.4.1...tsoracle-standalone-v1.4.2) - 2026-08-27

### Other

- updated the following local packages: tsoracle-driver-file

## [1.4.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.4.0...tsoracle-standalone-v1.4.1) - 2026-07-18

### Other

- updated the following local packages: tsoracle-server

## [1.4.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.3.2...tsoracle-standalone-v1.4.0) - 2026-07-11

### Added

- *(openraft)* upgrade to alpha.29 ([#670](https://github.com/prisma-risk/tsoracle/pull/670))

## [1.3.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.3.1...tsoracle-standalone-v1.3.2) - 2026-07-07

### Other

- updated the following local packages: tsoracle-server

## [1.3.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.3.0...tsoracle-standalone-v1.3.1) - 2026-07-07

### Fixed

- *(standalone)* fail fast when a peer or admin server task dies ([#644](https://github.com/prisma-risk/tsoracle/pull/644))

### Other

- replace stale line-number citations with symbol references ([#633](https://github.com/prisma-risk/tsoracle/pull/633))

## [1.3.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.2.0...tsoracle-standalone-v1.3.0) - 2026-06-01

### Added

- enable metrics feature in all published images ([#606](https://github.com/prisma-risk/tsoracle/pull/606))

## [1.2.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.1.3...tsoracle-standalone-v1.2.0) - 2026-05-31

### Added

- *(admin)* capability reports ([#604](https://github.com/prisma-risk/tsoracle/pull/604))

## [1.1.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.1.2...tsoracle-standalone-v1.1.3) - 2026-05-31

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus, tsoracle-server, tsoracle-driver-file, tsoracle-openraft-toolkit, tsoracle-driver-openraft, tsoracle-paxos-toolkit, tsoracle-driver-paxos

## [1.1.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.1.1...tsoracle-standalone-v1.1.2) - 2026-05-30

### Other

- updated the following local packages: tsoracle-core, tsoracle-driver-openraft, tsoracle-consensus, tsoracle-server, tsoracle-driver-file, tsoracle-paxos-toolkit, tsoracle-driver-paxos

## [1.1.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.1.0...tsoracle-standalone-v1.1.1) - 2026-05-30

### Other

- updated the following local packages: tsoracle-core, tsoracle-consensus, tsoracle-server, tsoracle-driver-file, tsoracle-openraft-toolkit, tsoracle-driver-openraft, tsoracle-driver-paxos, tsoracle-paxos-toolkit

## [1.1.0](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v1.0.0...tsoracle-standalone-v1.1.0) - 2026-05-27

### Added

- peer-listener secure-by-default guard + chart pass-through (closes #481) ([#539](https://github.com/prisma-risk/tsoracle/pull/539))

### Other

- *(core)* PeerEndpoint newtype hoists scheme-less contract to type system ([#560](https://github.com/prisma-risk/tsoracle/pull/560))
- *(standalone)* eliminate close/rebind port-bind race in openraft_membership tests ([#530](https://github.com/prisma-risk/tsoracle/pull/530))

## [0.1.3](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v0.1.2...tsoracle-standalone-v0.1.3) - 2026-05-26

### Fixed

- *(standalone/tests)* hold listener until bind to close port-lease TOCTOU ([#490](https://github.com/prisma-risk/tsoracle/pull/490))

### Other

- *(proto)* expand and correct service/RPC/field comments ([#492](https://github.com/prisma-risk/tsoracle/pull/492))

## [0.1.2](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v0.1.1...tsoracle-standalone-v0.1.2) - 2026-05-26

### Added

- *(openraft-toolkit)* version-neutral e2e-max-readable-next feature ([#468](https://github.com/prisma-risk/tsoracle/pull/468))
- *(driver-openraft)* add format-activation gate and Capabilities RPC ([#463](https://github.com/prisma-risk/tsoracle/pull/463))
- *(standalone)* frame openraft peer RPC bodies with format_version ([#461](https://github.com/prisma-risk/tsoracle/pull/461))
- *(openraft-toolkit)* add ActiveWriteVersion cell and version constants ([#460](https://github.com/prisma-risk/tsoracle/pull/460))
- *(openraft-toolkit)* route RocksdbLogStore log/meta codec through LogStoreCodec provider seam ([#459](https://github.com/prisma-risk/tsoracle/pull/459))

### Fixed

- *(openraft-toolkit)* clamp recovered write version to readable range ([#478](https://github.com/prisma-risk/tsoracle/pull/478))
- *(standalone)* require mTLS for non-loopback admin gRPC bind ([#462](https://github.com/prisma-risk/tsoracle/pull/462))

## [0.1.1](https://github.com/prisma-risk/tsoracle/compare/tsoracle-standalone-v0.1.0...tsoracle-standalone-v0.1.1) - 2026-05-26

### Added

- runtime dynamic membership (openraft) — admin trait, gRPC AdminService, tsoracle admin CLI ([#453](https://github.com/prisma-risk/tsoracle/pull/453))

### Fixed

- ship per-crate READMEs to crates.io ([#451](https://github.com/prisma-risk/tsoracle/pull/451))
- *(standalone)* bound openraft peer unary RPCs with the RPCOption deadline ([#443](https://github.com/prisma-risk/tsoracle/pull/443))

### Other

- expand copyright header to full Apache 2.0 block and share it via scripts/header.txt ([#449](https://github.com/prisma-risk/tsoracle/pull/449))

## [0.1.0](https://github.com/prisma-risk/tsoracle/releases/tag/tsoracle-standalone-v0.1.0) - 2026-05-25

### Added

- *(standalone)* TLS/mTLS for peer transport + client API ([#445](https://github.com/prisma-risk/tsoracle/pull/445))
- *(standalone)* multi-driver tsoracle-standalone crate + serve file|openraft|paxos CLI ([#438](https://github.com/prisma-risk/tsoracle/pull/438))
