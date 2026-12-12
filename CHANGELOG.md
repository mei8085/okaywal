# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Fixed

- Rolling back an entry no longer leaves its already-flushed bytes on disk.
  Previously `revert_to` only moved the write position back, so data that had
  left the write buffer remained in the segment file. On the next open,
  recovery could interpret those stale bytes as log entries, which could
  surface aborted data, silently truncate the scan before entries committed
  after the rollback, and adopt a phantom entry id as the high-water mark so
  that later allocations reused an already-confirmed id. Rollbacks now
  physically truncate the segment, guaranteeing the discarded bytes can never
  be read back.
- Recovery now derives the allocated-entry-id high-water mark from the highest
  segment file label rather than assuming the ids below each label are
  contiguous. This keeps entry ids unique after a rollback even when the
  rolled-back id survives only in a segment's label.
- Reopening an empty segment (a freshly created or recycled file whose header
  has not yet been synchronized) no longer fails with an unexpected end-of-file
  error.
- Removed a stray debug `println!` emitted whenever a segment writer was
  created.

### Changed

- Checkpoint segment recycling no longer truncates and re-zero-fills the file.
  A checkpointed segment is reset to a fresh header while keeping its
  preallocated storage, preserving the single-writer commit throughput on the
  rotation path. Entry rollbacks still truncate physically, as they require it
  for correctness.

## v0.3.1

### Fixed

- Rolling back the first entry of a log file caused its data to become skipped
  during recovery due to a small logic bug that rewrote the file's header if no
  entries had been fsynced. Thanks to @losfair for the succinct test case in
  issue [#14][14].

[14]: https://github.com/khonsulabs/okaywal/issues/14

## v0.3.0

### Added

- `WriteAheadLog::checkpoint_active()` is a new function that checkpoints the
  currently stored data, regardless of whether the configured thresholds are
  met. This function returns after the active file has been rotated and the
  checkpointing thread has been notified of the file to checkpoint. Thanks to
  @blakesmith for implementing this in [#11][11]

[11]: https://github.com/khonsulabs/okaywal/pull/11

## v0.2.0

### Breaking Changes

- `LogManager::checkpoint_to` now has an additional parameter, `wal:
  &WriteAheadLog`. This is provided for convenience because it may be necessary
  to randomly access information in the WAL while performing a checkpointing
  operation.

### Added

- `LogPosition::serialize_to`/`LogPosition::deserialize_from` provide methods
  for reading and writing a `LogPosition` from an arbitrary `Write`/`Read`
  implementor (respectively). This uses a fixed-length serialization with a
  length of `LogPosition::SERIALIZED_LENGTH` -- 16 bytes.

### Changed

- `WriteAheadLog::shutdown()` now no longer requires all instances of
  `WriteAheadLog` to be dropped to succeed.

### Fixed

- When the WAL recycles a segment file, the `LogPosition` returned is now
  correct. Previously, returned `LogPosition`s would contain the segment file's
  old id, causing those positions to be unreadable.
- When reading from a `LogPosition`, if the data has not been flushed or
  synchronized to disk yet, the read will be blocked until the sync operation
  finishes.

## v0.1.0

- Initial public preview release. No stability guarantees are being made at this
  stage. Feedback is welcome.
