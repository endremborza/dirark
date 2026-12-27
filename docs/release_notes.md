## v1.1.0

- The ark format is unchanged (`SCHEMA_VERSION` 2): an ark written by 1.0 reads as it is, and there is nothing to migrate.
- Add `BlobStore.read_many(checksums)`: reads a batch in any order and yields it in storage order. It decodes each frame once, only as far as its last requested blob, with several frames decoding ahead and no cache. An unknown checksum raises `KeyError` before anything is yielded.
- Reading never writes an ark. `restore_ark`, `ArkReader` and `BlobStore` lookups open the index read-only, so they work on a read-only mount. A read path on a directory without an index, or one with no schema, raises `sqlite3.OperationalError` instead of leaving an empty `index.sqlite` behind. The journal of a writer that died mid-transaction is still rolled back on the next read.
- Constructing a `BlobStore` creates nothing. `staging/` and `ark/` appear with the first write that needs them, and `push` on a store with nothing committed pushes an empty ark so the remote always has one to pull from.
- `BlobStore.read` and `has` look the ark up before staging, so a committed blob costs no staging lookup.
- Fix `BlobStore.commit` packing a dead writer's temp file as a blob. Those temp files are now skipped and cleared.
- Fix a purged `BlobStore` serving frames from the ark it deleted.
- `migrate_ark` no longer creates an empty index in a directory that has none and raises `sqlite3.OperationalError` instead.
- `migrate_ark` packs the objects of all old tars through one packing, so frames and tars fill to their caps whatever the old tars' sizes.
- `storage.open_db` gains a keyword-only `readonly` option, and `storage.connect` is now public.

---

## v1.0.0

- **Breaking:** the ark storage format changed (index schema version 2): a binary SQLite index and tars of independent zstd frames replace the old hex index and single-stream tars; existing arks must be converted with the new `dirark migrate` command before they can be read or written.
- **Breaking:** `archive_dir`, `merge_arks`, `push_ark`, and `pull_ark` now take their options as keyword-only arguments, and gained a `max_frame_mb` option.
- Added `dirark migrate` (and `migrate_ark`) to re-pack a format-1 ark in place, locally or over rsync, with a `--work` option to put its scratch space on another disk; it raises `MigrationError` and leaves the ark untouched if an indexed tar is missing or an object is missing, corrupt, or orphaned.
- Re-archiving is now incremental: a file whose size, mtime, and mode are unchanged is skipped without rehashing, instead of only skipping paths already indexed.
- `restore_ark` now restores each file's original mode and mtime.
- `ArkFormatError` is now exported from `dirark`.

---

## v0.4.1

fix relative package

---

## v0.4.0

heavy optimization and dispatch

---

## v0.3.0

sync and tests

---

## v0.1.0

syncing
