# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.2.1] — 2026-12-18

### Fixed

- Fix seeding of recurring jobs (#15)

## [v0.2.0] — 2026-12-18

### Added

- Recurring job support (#13)
- File-based store driver (`file.New(dir)`) as an alternative to the in-memory store
- Example: `example-file` for the file store; example schedule
- README

### Changed

- Separate business logic from data persistence (store refactor)
- Refactor in-memory store

## [v0.1.0] — 2026-12-17

### Added

- Initial scheduler: `Engine`, job kinds with handlers, enqueue / enqueue-in
- Durable job lifecycle — leases, retry with backoff, dead-letter after max attempts
- In-memory store driver
- Docs & CI

### Fixed

- Enqueue validation (no overwrite of existing jobs)
- Timing and attempt calculation
- Config defaults

[v0.2.1]: https://github.com/ahmaruff/sched/compare/v0.2.0...v0.2.1
[v0.2.0]: https://github.com/ahmaruff/sched/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/ahmaruff/sched/releases/tag/v0.1.0
