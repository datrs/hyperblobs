# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `GetOptions::wait`, the equivalent of JS's `opts.wait`. Defaults to `true`.

### Changed

- `GetOptions::timeout` is now honored, bounding each block read with
  `HypercoreError::Timeout`. `None` waits indefinitely, which is what JS's default
  `timeout: 0` means.
- A read waits for blocks that are not stored locally, even before any peer is replicating,
  as in JS. Only a read with `wait: false` fails with `Error::BlockNotAvailable`. Needs
  hypercore's unreleased `Hypercore::get_with_options`, patched in from a local checkout for
  now.

### Removed



## [0.1.1] - 2026-11-06

### Added

### Changed

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperblobs/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/cowlicks/hyperblobs/compare/v0.1.0...v0.1.1
