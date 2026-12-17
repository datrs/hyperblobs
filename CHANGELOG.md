# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `Hyperblobs::download` fetches every block of any number of blobs, to read them offline later.
- Blobs that JS stored with `dedup: true` can be read. `PutBlob::block_map` marks them, and
  `GetBlob::block_map_length` says where their list of blocks is.
- `Error::InvalidBlockMap`, for such a list that cannot be read.

### Changed

- Uses the `hypercore` that supports JS hypercore 11's manifests, so blobs can be read from a core
  whose key is its manifest's hash.

### Fixed

### Removed



## [0.3.0] - 2026-12-15

### Added

- `Hyperblobs::put_reader`: store a blob read from any `AsyncRead`, holding at most 16 blocks in
  memory, so a blob of any size can be stored from a file. The equivalent of JS's
  `createWriteStream`. Every block but the last is exactly the block size, as `put` makes them.
- `Error::Read`, for a failed read in `put_reader`.

### Changed

- Puts wait for each other (an `async-lock` mutex), so a blob's blocks are always contiguous even
  when puts run concurrently; reads never wait. `put` is now `put_reader` of the slice.
- New dependency: `async-lock`.
- `Error` is `#[non_exhaustive]`, so later variants are not breaking changes. A `match` on it
  needs a `_` arm.

### Fixed

### Removed



## [0.2.0] - 2026-12-06

### Added

- `GetOptions::wait`, the equivalent of JS's `opts.wait`. Defaults to `true`.

### Changed

- `hypercore` bumped to `0.17.0-alpha.2`, which uses `hypercore_handshake` 0.7.
- `GetOptions::timeout` is now honored, bounding each block read with
  `HypercoreError::Timeout`. `None` waits indefinitely, which is what JS's default
  `timeout: 0` means.
- A read waits for blocks that are not stored locally, even before any peer is replicating,
  as in JS. Only a read with `wait: false` fails with `Error::BlockNotAvailable`. Uses
  hypercore 0.17.0-alpha.2's `Hypercore::get_with_options`.
- No longer depends on `hypercore_handshake` directly; use hypercore's re-export,
  `hypercore::hypercore_handshake`. `tokio` is now only a dev-dependency.
- `Hyperblobs::read_stream` prefetches the rest of its range once the first block says the
  blob's block size, as JS's `BlobReadStream` does, so a stream reads a window of blocks at a
  time instead of one round trip per block. The download is held for the stream's lifetime.
  Nothing is prefetched with `wait: false`.
- Clippy now lints the public API too (`avoid-breaking-exported-api = false` in `.clippy.toml`).

### Removed

- `Hyperblobs::add_stream`, which spawned the replicator onto tokio where the caller could not
  poll, drop or see the errors of it. Replicate through the core instead:
  `blobs.core().replicate(stream)`, and poll the returned `Replicator`.


## [0.1.1] - 2026-11-06

### Added

### Changed

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperblobs/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/cowlicks/hyperblobs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/cowlicks/hyperblobs/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/cowlicks/hyperblobs/compare/v0.1.0...v0.1.1
