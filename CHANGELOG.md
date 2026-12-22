# Changelog

## [0.12.2](https://github.com/rudderlabs/rudder-schemas/compare/v0.12.1...v0.12.2) (2026-12-22)


### Miscellaneous

* add dependabot cooldown ([#255](https://github.com/rudderlabs/rudder-schemas/issues/255)) ([6559241](https://github.com/rudderlabs/rudder-schemas/commit/6559241eec97b472f321b3a1004e46b58b89dcde))
* bump rudder-go-kit to v0.86.1 ([#253](https://github.com/rudderlabs/rudder-schemas/issues/253)) ([6762c23](https://github.com/rudderlabs/rudder-schemas/commit/6762c2310b492b61f6356388dea1ff99d149b86e))
* bump rudder-go-kit to v0.91.0 ([#266](https://github.com/rudderlabs/rudder-schemas/issues/266)) ([f0bff8c](https://github.com/rudderlabs/rudder-schemas/commit/f0bff8cbb916ee8efd05981313f25df56a73af72))
* **ci:** align go version, dependabot, and pr title workflow with standard-ci ([#263](https://github.com/rudderlabs/rudder-schemas/issues/263)) ([6e1daf8](https://github.com/rudderlabs/rudder-schemas/commit/6e1daf8d2a1c569706eb1578fdc3566d77bd8424))
* **ci:** remove pr-description-enforcer workflow ([#262](https://github.com/rudderlabs/rudder-schemas/issues/262)) ([cb766e6](https://github.com/rudderlabs/rudder-schemas/commit/cb766e6f82d9e954bb0b68b84b4aa8980b8b09ed))
* **ci:** turn off the setup-go cache in tests and verify ([#258](https://github.com/rudderlabs/rudder-schemas/issues/258)) ([f272ee6](https://github.com/rudderlabs/rudder-schemas/commit/f272ee6e68922ac23ef2e41738bf190fe99393fc))

## [0.12.1](https://github.com/rudderlabs/rudder-schemas/compare/v0.12.0...v0.12.1) (2026-10-23)


### Bug Fixes

* bump dependency versions ([#236](https://github.com/rudderlabs/rudder-schemas/issues/236)) ([22346b5](https://github.com/rudderlabs/rudder-schemas/commit/22346b5b4bba5a4b2d2fe1a8e8feac7d645d5bd2))


### Miscellaneous

* enforce errors.AsType and add AGENTS.md ([#235](https://github.com/rudderlabs/rudder-schemas/issues/235)) ([df4f7c9](https://github.com/rudderlabs/rudder-schemas/commit/df4f7c90d69496ae401131bc72465d124be5a369))

## [0.12.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.11.0...v0.12.0) (2026-07-02)


### Features

* add support in migration types for jobsdb fan-out ([#203](https://github.com/rudderlabs/rudder-schemas/issues/203)) ([5e83dd7](https://github.com/rudderlabs/rudder-schemas/commit/5e83dd7059bac61ed9f2d3e3d5e9ec685cc26b07))


### Miscellaneous

* pin and bump action refs (SEC-171) ([#174](https://github.com/rudderlabs/rudder-schemas/issues/174)) ([c936ee7](https://github.com/rudderlabs/rudder-schemas/commit/c936ee72df979a6b8bebebdb9fcb43d39920aad5))
* scope workflow permissions to least privilege (SEC-167) ([#184](https://github.com/rudderlabs/rudder-schemas/issues/184)) ([b3fb4bd](https://github.com/rudderlabs/rudder-schemas/commit/b3fb4bd675ce4813a1e8e6cd4939ec0c4622571d))
* **vuln:** zizmor --fix=all findings (SEC-199) ([#183](https://github.com/rudderlabs/rudder-schemas/issues/183)) ([4183d14](https://github.com/rudderlabs/rudder-schemas/commit/4183d143aae5e238b2d63f7dc0e9241c2ffdb10c))

## [0.11.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.10.0...v0.11.0) (2026-03-17)


### Features

* add StartTime field to PartitionMigration and related structures ([#165](https://github.com/rudderlabs/rudder-schemas/issues/165)) ([ba93667](https://github.com/rudderlabs/rudder-schemas/commit/ba9366725db5ecfc6185915eae1a02def5779ee2))

## [0.10.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.9.3...v0.10.0) (2026-03-06)


### Features

* introduce PartitionMigrationInfo ([#162](https://github.com/rudderlabs/rudder-schemas/issues/162)) ([cf292f4](https://github.com/rudderlabs/rudder-schemas/commit/cf292f4e7ff92fd62fe26491aec02b1d78441792))

## [0.9.3](https://github.com/rudderlabs/rudder-schemas/compare/v0.9.2...v0.9.3) (2026-02-26)


### Miscellaneous

* add PreviousStatus field to PartitionMigration ([#159](https://github.com/rudderlabs/rudder-schemas/issues/159)) ([14c20a6](https://github.com/rudderlabs/rudder-schemas/commit/14c20a661c8f6e6ddb789cb4e9c3b6eb6dd20213))
* **ci:** migrate from PAT to GitHub App token [SEC-58] ([#147](https://github.com/rudderlabs/rudder-schemas/issues/147)) ([918c002](https://github.com/rudderlabs/rudder-schemas/commit/918c0023d9786bd6f0a271ed5dd9bf8d912bebf6))
* enable gosec security linter ([#155](https://github.com/rudderlabs/rudder-schemas/issues/155)) ([ab2b0d8](https://github.com/rudderlabs/rudder-schemas/commit/ab2b0d8e93bc71e793ef26ca6bcdc63236207ea8))

## [0.9.2](https://github.com/rudderlabs/rudder-schemas/compare/v0.9.1...v0.9.2) (2026-01-27)


### Miscellaneous

* implement Clone methods for PartitionMigration and PartitionMigrationJobHeader ([#144](https://github.com/rudderlabs/rudder-schemas/issues/144)) ([4517c5a](https://github.com/rudderlabs/rudder-schemas/commit/4517c5af490b111a310234b62f752a2a7cac4894))

## [0.9.1](https://github.com/rudderlabs/rudder-schemas/compare/v0.9.0...v0.9.1) (2026-01-16)


### Miscellaneous

* chores should trigger a patch release ([#140](https://github.com/rudderlabs/rudder-schemas/issues/140)) ([d44beb9](https://github.com/rudderlabs/rudder-schemas/commit/d44beb9d3a099cfda1f653e8d61a93f79223f885))
* partition migration types ackKeyPrefix ([#139](https://github.com/rudderlabs/rudder-schemas/issues/139)) ([2a4e1ae](https://github.com/rudderlabs/rudder-schemas/commit/2a4e1aeb9a94b2211ed4dd7ac1fe5661da4397db))

## [0.9.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.8.0...v0.9.0) (2026-01-09)


### Features

* introduce new common types for partition migration ([#135](https://github.com/rudderlabs/rudder-schemas/issues/135)) ([f4a66bf](https://github.com/rudderlabs/rudder-schemas/commit/f4a66bf406682359a2bb4bc5aa32869dbafdef5f))

## [0.8.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.7.0...v0.8.0) (2025-11-19)


### Features

* add partitionID in message properties ([#114](https://github.com/rudderlabs/rudder-schemas/issues/114)) ([b4fcdcf](https://github.com/rudderlabs/rudder-schemas/commit/b4fcdcf0d1d8703af6626e41c0c537d143254998))

## [0.7.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.6.0...v0.7.0) (2025-06-09)


### Features

* add botAction field to message properties ([#74](https://github.com/rudderlabs/rudder-schemas/issues/74)) ([54a067d](https://github.com/rudderlabs/rudder-schemas/commit/54a067d1c5af9d5566b4b415635a9855257d7d93))

## [0.6.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.5...v0.6.0) (2025-05-09)


### Features

* add bot details as message properties ([#66](https://github.com/rudderlabs/rudder-schemas/issues/66)) ([a7b3808](https://github.com/rudderlabs/rudder-schemas/commit/a7b3808f7cd6673f2375a3863da3e6a7ff1672a9))

## [0.5.5](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.4...v0.5.5) (2025-04-01)


### Bug Fixes

* update GitHub Actions workflow and release config ([#58](https://github.com/rudderlabs/rudder-schemas/issues/58)) ([fd3dd5c](https://github.com/rudderlabs/rudder-schemas/commit/fd3dd5ca67de72d74a422c0bb4dad154ac910cb0))

## [0.5.4](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.3...v0.5.4) (2024-12-18)


### Miscellaneous Chores

* empty commit to fix release ([#42](https://github.com/rudderlabs/rudder-schemas/issues/42)) ([9d4fbce](https://github.com/rudderlabs/rudder-schemas/commit/9d4fbceb0a12e1c42382bd9c39fb76c304ff056c))

## [0.5.3](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.2...v0.5.3) (2024-09-30)


### Bug Fixes

* message properties should contain reqType instead of messageID [PIPE-1557] ([#35](https://github.com/rudderlabs/rudder-schemas/issues/35)) ([85e4694](https://github.com/rudderlabs/rudder-schemas/commit/85e4694e7bab733b1c1bf5bad1fbc0af375caf02))

## [0.5.2](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.1...v0.5.2) (2024-09-11)


### Bug Fixes

* add empty commit ([#33](https://github.com/rudderlabs/rudder-schemas/issues/33)) ([16fef7e](https://github.com/rudderlabs/rudder-schemas/commit/16fef7e7d7e7aaac50c87ce02e6a59e24f68a253))

## [0.5.1](https://github.com/rudderlabs/rudder-schemas/compare/v0.5.0...v0.5.1) (2024-08-27)

### Features
* (https://github.com/rudderlabs/rudder-schemas/pull/22) ([ef2fa77](https://github.com/rudderlabs/rudder-schemas/commit/ef2fa777f70b020971e94a0275a0673ee72859e6))

### Bug Fixes

* release please ([70f9055](https://github.com/rudderlabs/rudder-schemas/commit/70f905512de8885d16c3deaa78e43dcebc257936))

## [0.5.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.4.0...v0.5.0) (2024-06-25)


### Features

* addition properties sourceType, webhookFailureReason, stage for webhook ([#17](https://github.com/rudderlabs/rudder-schemas/issues/17)) ([9bff470](https://github.com/rudderlabs/rudder-schemas/commit/9bff4703d06a1b7c2a02abdb08ea9aeeb9afce67))

## [0.4.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.3.0...v0.4.0) (2024-04-22)


### Features

* adding destination id ([#9](https://github.com/rudderlabs/rudder-schemas/issues/9)) ([ee57769](https://github.com/rudderlabs/rudder-schemas/commit/ee5776901487b123808416f9fc0c06eef5615a53))

## [0.3.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.2.0...v0.3.0) (2024-04-18)


### Features

* introduce request ip, optional user id ([#7](https://github.com/rudderlabs/rudder-schemas/issues/7)) ([5cba8c2](https://github.com/rudderlabs/rudder-schemas/commit/5cba8c25928b6345ea5441607ecb5d641c501c86))

## [0.2.0](https://github.com/rudderlabs/rudder-schemas/compare/v0.1.0...v0.2.0) (2024-04-17)


### Features

* add received at in properties ([#5](https://github.com/rudderlabs/rudder-schemas/issues/5)) ([2479913](https://github.com/rudderlabs/rudder-schemas/commit/2479913eee5ea4350cf9f70b83eda47614535a32))

## 0.1.0 (2024-04-17)


### Features

* introduce stream message schema and validation ([#1](https://github.com/rudderlabs/rudder-schemas/issues/1)) ([a45cbdb](https://github.com/rudderlabs/rudder-schemas/commit/a45cbdb5acbaec4fba5ebc68c1ebb9c8fd19c711))


### Miscellaneous Chores

* forcing release 0.1.0 ([8ddf016](https://github.com/rudderlabs/rudder-schemas/commit/8ddf0162d8c7b3b7c1cffe07bb1d325f9920c3c5))
