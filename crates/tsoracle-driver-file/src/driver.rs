//
//  ░▀█▀░█▀▀░█▀█░█▀▄░█▀█░█▀▀░█░░░█▀▀
//  ░░█░░▀▀█░█░█░█▀▄░█▀█░█░░░█░░░█▀▀
//  ░░▀░░▀▀▀░▀▀▀░▀░▀░▀░▀░▀▀▀░▀▀▀░▀▀▀
//
//  tsoracle — Distributed Timestamp Oracle
//  https://www.tsoracle.rs
//
//  Copyright (c) 2026 PrismaRisk Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//

// #[PerformanceCriticalPath]

use core::pin::Pin;
use futures::{Stream, StreamExt};
use std::fs;
use std::io::Write;
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::watch;
use tokio_stream::wrappers::WatchStream;
use tsoracle_consensus::{ConsensusDriver, ConsensusError, LeaderState};
use tsoracle_core::{Epoch, LeaseRecord, PHYSICAL_MS_MAX};

use crate::{dense_record, lease_record, record};

/// Default genesis cardinality cap for a freshly-initialized dense record.
/// Immutable once written (Plan 1 has no reconfiguration path).
pub const DEFAULT_DENSE_CARDINALITY_CAP: u64 = 10_000;

pub(crate) const LOCK_FILE: &str = "LOCK";
pub(crate) const STATE_FILE: &str = "state";
pub(crate) const DENSE_FILE: &str = "dense";
pub(crate) const LEASES_FILE: &str = "leases";

#[derive(Debug)]
struct DenseState {
    map: std::collections::BTreeMap<String, u64>,
    cap: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum FileDriverError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("decode: {0}")]
    Decode(#[from] record::RecordError),
    #[error("physical_ms {0} exceeds 46-bit maximum")]
    PhysicalMsOutOfRange(u64),
    #[error("invalid stored state in {path}: {source}")]
    InvalidState {
        path: PathBuf,
        #[source]
        source: crate::StoredStateError,
    },
    #[error("state directory {path} is already locked by another FileDriver: {source}")]
    AlreadyLocked {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug)]
pub struct FileDriver {
    dir: PathBuf,
    // Published high-water for readers. Writers are externally serialized by
    // `write_lock`, so this is a publish-to-readers cell, not a mutual-exclusion
    // lock. Reads (`load_high_water`) are wait-free; writers do disk I/O
    // without holding any state lock and then publish via a Release store.
    state: Arc<AtomicU64>,
    write_lock: tokio::sync::Mutex<()>,
    // Held to keep the watch channel open; FileDriver never sends after the
    // initial Leader { epoch: 0 } published at construction. Dropping it would
    // close the channel and terminate every `WatchStream::new(leader_rx.clone())`
    // consumer prematurely.
    #[expect(
        dead_code,
        reason = "kept to hold the watch channel open for leader_rx consumers"
    )]
    leader_tx: watch::Sender<LeaderState>,
    leader_rx: watch::Receiver<LeaderState>,
    // Holds the OS-level exclusive lock on `dir/LOCK` for the driver's
    // lifetime. The kernel releases the flock when this file is closed —
    // on graceful Drop, on panic unwind, and on hard process death — so
    // there is no stale-lock cleanup path to maintain.
    _lock: fs::File,
    /// In-memory mirror of the on-disk dense map. The `Mutex` serializes
    /// the read-modify-write fetch-add so concurrent callers don't race.
    dense: tokio::sync::Mutex<DenseState>,
    /// In-memory mirror of the on-disk lease set.
    leases: tokio::sync::Mutex<Vec<LeaseRecord>>,
}

impl FileDriver {
    /// Open the state directory. Creates it if missing. Reads and validates the
    /// state file if present. Single-node deployments serve `Leader { epoch: 0 }`
    /// continuously.
    ///
    /// Acquires an exclusive OS-level lock on the `LOCK` sentinel file under
    /// `dir` before reading state, and holds it for the lifetime of the
    /// returned driver. A second concurrent `open_or_init` against the same
    /// directory returns [`FileDriverError::AlreadyLocked`] immediately —
    /// `FileDriver` enforces its one-writer-per-directory precondition rather
    /// than trusting the operator to. The lock is released by the kernel when
    /// the driver is dropped or the process exits (including crash).
    pub fn open_or_init(dir: impl AsRef<Path>) -> Result<Arc<Self>, FileDriverError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        // Lock BEFORE reading state so the in-memory snapshot can't race a
        // concurrent writer in another process. The sentinel is a stable
        // inode — `write_record` replaces `state` via atomic rename, so a
        // lock held on `state` itself would not cover the post-rename file.
        let lock_path = dir.join(LOCK_FILE);
        let lock_file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        acquire_exclusive_lock(&lock_file, &lock_path)?;

        let state_path = dir.join(STATE_FILE);
        let current = if state_path.exists() {
            let bytes = fs::read(&state_path)?;
            let high_water = record::decode(&bytes)?;
            if high_water > PHYSICAL_MS_MAX {
                return Err(FileDriverError::PhysicalMsOutOfRange(high_water));
            }
            high_water
        } else {
            0
        };
        let dense_path = dir.join(DENSE_FILE);
        let dense_state = if dense_path.exists() {
            let bytes = fs::read(&dense_path)?;
            let (map, cap) = dense_record::decode(&bytes)
                .map_err(|e| FileDriverError::Io(std::io::Error::other(e)))?;
            DenseState { map, cap }
        } else {
            DenseState {
                map: std::collections::BTreeMap::new(),
                cap: DEFAULT_DENSE_CARDINALITY_CAP,
            }
        };
        let leases_path = dir.join(LEASES_FILE);
        let leases = if leases_path.exists() {
            let bytes = fs::read(&leases_path)?;
            lease_record::decode(&bytes)
                .map_err(|e| FileDriverError::Io(std::io::Error::other(e)))?
        } else {
            Vec::new()
        };

        #[cfg(feature = "stopped-state-export")]
        crate::validation::validate(current, &dense_state.map, dense_state.cap, &leases).map_err(
            |source| FileDriverError::InvalidState {
                path: dir.clone(),
                source,
            },
        )?;

        let (tx, rx) = watch::channel(LeaderState::Leader { epoch: Epoch::ZERO });
        Ok(Arc::new(FileDriver {
            dir,
            state: Arc::new(AtomicU64::new(current)),
            write_lock: tokio::sync::Mutex::new(()),
            leader_tx: tx,
            leader_rx: rx,
            _lock: lock_file,
            dense: tokio::sync::Mutex::new(dense_state),
            leases: tokio::sync::Mutex::new(leases),
        }))
    }

    /// Seed a fresh state directory with a high-water value. Used by the `init`
    /// CLI subcommand for migrations. Fails if state already exists.
    ///
    /// The stored high-water is a physical_ms (the same units the allocator
    /// uses for `committed_high_water`), NOT a packed `Timestamp`. The seed
    /// argument is interpreted as the maximum physical_ms ever observed in the
    /// prior system; on first serve, the failover fence will advance above it.
    pub fn init_seeded(
        dir: impl AsRef<Path>,
        seed_physical_ms: u64,
    ) -> Result<(), FileDriverError> {
        if seed_physical_ms > PHYSICAL_MS_MAX {
            return Err(FileDriverError::PhysicalMsOutOfRange(seed_physical_ms));
        }
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        #[cfg(feature = "stopped-state-export")]
        let _lock = {
            let path = dir.join(LOCK_FILE);
            let lock = fs::OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&path)?;
            acquire_exclusive_lock(&lock, &path)?;
            lock
        };
        let state_path = dir.join(STATE_FILE);
        if state_path.exists() {
            return Err(FileDriverError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "state file already exists; refusing to overwrite",
            )));
        }
        write_record(dir, seed_physical_ms)?;
        Ok(())
    }
}

/// Try-acquire an exclusive flock on `lock_file`. Classify the contended
/// case (another live `FileDriver` holds it) as
/// [`FileDriverError::AlreadyLocked`]; any other I/O error becomes
/// [`FileDriverError::Io`].
///
/// We don't trust `io::Error::kind()` alone here: on Unix the contended
/// errno is `EWOULDBLOCK` (mapped to `ErrorKind::WouldBlock`), but on
/// Windows `LockFileEx` returns `ERROR_LOCK_VIOLATION`, which stdlib does
/// not necessarily map to `WouldBlock`. `fs2::lock_contended_error()`
/// returns the exact `io::Error` shape the platform uses, so we match on
/// `raw_os_error()` for a portable check.
pub(crate) fn acquire_exclusive_lock(
    lock_file: &fs::File,
    lock_path: &Path,
) -> Result<(), FileDriverError> {
    use fs2::FileExt;
    match lock_file.try_lock_exclusive() {
        Ok(()) => Ok(()),
        Err(err) if err.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            Err(FileDriverError::AlreadyLocked {
                path: lock_path.to_path_buf(),
                source: err,
            })
        }
        Err(err) => Err(FileDriverError::Io(err)),
    }
}

fn write_record(dir: &Path, high_water: u64) -> Result<(), FileDriverError> {
    tsoracle_failpoint::failpoint!(
        "file_driver::before_write",
        |arg: Option<String>| -> Result<(), FileDriverError> {
            let _ = arg; // currently only one action shape; future tags can match here
            Err(FileDriverError::Io(std::io::Error::other(
                "failpoint: file_driver::before_write",
            )))
        }
    );

    let tmp = dir.join(format!("{STATE_FILE}.tmp"));
    let final_path = dir.join(STATE_FILE);
    let bytes = record::encode(high_water);

    let mut file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);

    tsoracle_failpoint::failpoint!(
        "file_driver::after_tmp_fsync_before_rename",
        |arg: Option<String>| -> Result<(), FileDriverError> {
            let _ = arg;
            Err(FileDriverError::Io(std::io::Error::other(
                "failpoint: file_driver::after_tmp_fsync_before_rename",
            )))
        }
    );

    fs::rename(&tmp, &final_path)?;

    tsoracle_failpoint::failpoint!("file_driver::after_rename_before_dir_fsync");

    // Force the rename's metadata to durable media. The tmpfile `sync_all`
    // above keeps the *data* durable on both platforms; this block adds the
    // *metadata* barrier that makes the new directory entry survive a crash.
    //
    // Unix: open the parent directory and `fsync` its descriptor. This is
    // the canonical POSIX barrier for a rename — it flushes the directory
    // entry that names the new inode.
    //
    // Windows: there is no portable directory-level flush. `FlushFileBuffers`
    // on a directory handle is undefined for most filesystems. NTFS journals
    // `MoveFileEx` as a metadata transaction, but the `$LogFile` record is
    // itself only durable after a checkpoint or an explicit
    // `FlushFileBuffers` on a file on the same volume. Re-opening the
    // renamed file with write access (required by `FlushFileBuffers`) and
    // calling `sync_all` flushes the journal entry covering this rename.
    // This is the pattern SQLite and RocksDB use on Windows.
    #[cfg(unix)]
    {
        let dir_file = fs::File::open(dir)?;
        let fd = dir_file.as_raw_fd();
        // SAFETY: fd is a valid open directory descriptor for the duration of this call.
        let rc = unsafe { libc::fsync(fd) };
        if rc != 0 {
            return Err(FileDriverError::Io(std::io::Error::last_os_error()));
        }
    }
    #[cfg(not(unix))]
    {
        // `write(true)` is required: `FlushFileBuffers` rejects handles
        // without `GENERIC_WRITE`. Default `truncate: false` leaves the
        // file contents (the record we just renamed into place) intact.
        let final_file = fs::OpenOptions::new().write(true).open(&final_path)?;
        final_file.sync_all()?;
    }
    Ok(())
}

struct FramedFileWrite {
    name: &'static str,
    before_write: &'static str,
    after_tmp_fsync_before_rename: &'static str,
    after_rename_before_dir_fsync: &'static str,
}

const DENSE_FILE_WRITE: FramedFileWrite = FramedFileWrite {
    name: DENSE_FILE,
    before_write: "file_driver::dense::before_write",
    after_tmp_fsync_before_rename: "file_driver::dense::after_tmp_fsync_before_rename",
    after_rename_before_dir_fsync: "file_driver::dense::after_rename_before_dir_fsync",
};

const LEASES_FILE_WRITE: FramedFileWrite = FramedFileWrite {
    name: LEASES_FILE,
    before_write: "file_driver::leases::before_write",
    after_tmp_fsync_before_rename: "file_driver::leases::after_tmp_fsync_before_rename",
    after_rename_before_dir_fsync: "file_driver::leases::after_rename_before_dir_fsync",
};

fn failpoint_io_error(name: &str) -> FileDriverError {
    FileDriverError::Io(std::io::Error::other(format!("failpoint: {name}")))
}

/// Atomically persist a framed file through tmp+fsync+rename+dir-fsync.
fn write_framed_file(
    dir: &Path,
    spec: FramedFileWrite,
    bytes: &[u8],
) -> Result<(), FileDriverError> {
    tsoracle_failpoint::failpoint!(
        spec.before_write,
        |_arg: Option<String>| -> Result<(), FileDriverError> {
            Err(failpoint_io_error(spec.before_write))
        }
    );

    let tmp = dir.join(format!("{}.tmp", spec.name));
    let final_path = dir.join(spec.name);

    let mut file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);

    tsoracle_failpoint::failpoint!(spec.after_tmp_fsync_before_rename, |_arg: Option<
        String,
    >|
     -> Result<
        (),
        FileDriverError,
    > {
        Err(failpoint_io_error(spec.after_tmp_fsync_before_rename))
    });

    fs::rename(&tmp, &final_path)?;

    tsoracle_failpoint::failpoint!(spec.after_rename_before_dir_fsync);

    #[cfg(unix)]
    {
        let dir_file = fs::File::open(dir)?;
        let fd = dir_file.as_raw_fd();
        // SAFETY: fd is a valid open directory descriptor for the duration of this call.
        let rc = unsafe { libc::fsync(fd) };
        if rc != 0 {
            return Err(FileDriverError::Io(std::io::Error::last_os_error()));
        }
    }
    #[cfg(not(unix))]
    {
        let final_file = fs::OpenOptions::new().write(true).open(&final_path)?;
        final_file.sync_all()?;
    }
    Ok(())
}

/// Atomically persist the dense map.
fn write_dense_record(
    dir: &Path,
    map: &std::collections::BTreeMap<String, u64>,
    cap: u64,
) -> Result<(), FileDriverError> {
    let bytes = dense_record::encode(map, cap);
    write_framed_file(dir, DENSE_FILE_WRITE, &bytes)
}

/// Atomically persist the lease set.
fn write_lease_record(dir: &Path, records: &[LeaseRecord]) -> Result<(), FileDriverError> {
    let bytes = lease_record::encode(records);
    write_framed_file(dir, LEASES_FILE_WRITE, &bytes)
}

#[async_trait::async_trait]
impl ConsensusDriver for FileDriver {
    fn leadership_events(&self) -> Pin<Box<dyn Stream<Item = LeaderState> + Send>> {
        Box::pin(WatchStream::new(self.leader_rx.clone()).boxed())
    }

    async fn load_high_water(&self) -> Result<u64, ConsensusError> {
        // Wait-free read; pairs with the Release store in `persist_high_water`.
        Ok(self.state.load(Ordering::Acquire))
    }

    /// The directory lock admits one process, so no other leader can exist while this driver lives.
    async fn confirm_leadership(&self, _epoch: Epoch) -> Result<(), ConsensusError> {
        Ok(())
    }

    async fn persist_high_water(
        &self,
        at_least: u64,
        _epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        // Shared with the consensus backends so every driver rejects an
        // out-of-range advance at the same bound before persisting it.
        tsoracle_consensus::reject_out_of_range_advance(at_least)?;

        // `write_lock` serializes writers — no two `persist_high_water` calls
        // can race the disk write or the publish step below.
        let _guard = self.write_lock.lock().await;

        let current = self.state.load(Ordering::Acquire);
        if at_least <= current {
            return Ok(current);
        }
        let target = at_least;

        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || {
            tsoracle_failpoint::failpoint!("file_driver::write_blocked");
            write_record(&dir, target)
        })
        .await
        // spawn_blocking JoinError: the worker thread panicked. That is a
        // bug, not a transient condition — fail permanently.
        .map_err(|e| ConsensusError::PermanentDriver(Box::new(std::io::Error::other(e))))?
        // FileDriverError covers the disk path: I/O failure, CRC/length
        // checks, fsync failure. None of these are safely retried at this
        // layer without operator visibility (a stuck disk does not clear
        // itself). Classify as permanent.
        .map_err(|e| ConsensusError::PermanentDriver(Box::new(e)))?;

        // Publish only after the disk write is durable. Release pairs with
        // the Acquire load in `load_high_water` and the snapshot above.
        self.state.store(target, Ordering::Release);
        Ok(target)
    }

    async fn load_dense_seq(&self, key: &tsoracle_core::SeqKey) -> Result<u64, ConsensusError> {
        let dense = self.dense.lock().await;
        Ok(dense.map.get(key.as_str()).copied().unwrap_or(0))
    }

    async fn advance_dense(
        &self,
        key: &tsoracle_core::SeqKey,
        count: u32,
        _expected_epoch: Epoch,
    ) -> Result<u64, ConsensusError> {
        let mut dense = self.dense.lock().await;

        let present = dense.map.contains_key(key.as_str());
        if !present && dense.map.len() as u64 >= dense.cap {
            return Err(ConsensusError::SeqKeyCardinalityExceeded { cap: dense.cap });
        }
        let start = dense.map.get(key.as_str()).copied().unwrap_or(0);
        let next = start
            .checked_add(u64::from(count))
            .ok_or(ConsensusError::SeqOverflow)?;

        // Build the would-be-new map, persist it durably, THEN publish in memory.
        let mut new_map = dense.map.clone();
        new_map.insert(key.as_str().to_string(), next);
        let cap = dense.cap;
        let dir = self.dir.clone();
        let to_write = new_map.clone();
        tokio::task::spawn_blocking(move || write_dense_record(&dir, &to_write, cap))
            .await
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(std::io::Error::other(e))))?
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(e)))?;

        dense.map = new_map;
        Ok(start)
    }

    async fn advance_dense_batch(
        &self,
        entries: &[(tsoracle_core::SeqKey, u32)],
        _expected_epoch: Epoch,
    ) -> Result<Vec<u64>, ConsensusError> {
        // An empty batch is a no-op: return before locking or touching disk so a
        // degenerate call never triggers a gratuitous durable rewrite.
        if entries.is_empty() {
            return Ok(Vec::new());
        }

        let mut dense = self.dense.lock().await;

        // Phase 1: cardinality. Count distinct keys not already present;
        // duplicates within the batch count only once.
        let new_keys: std::collections::BTreeSet<&str> = entries
            .iter()
            .map(|(key, _)| key.as_str())
            .filter(|k| !dense.map.contains_key(*k))
            .collect();
        if dense.map.len() as u64 + new_keys.len() as u64 > dense.cap {
            return Err(ConsensusError::SeqKeyCardinalityExceeded { cap: dense.cap });
        }

        // Phase 2: sequential fold into a scratch map seeded from current
        // counters; each entry's start is the running value before the advance.
        // Overflow against the accumulated value rejects the whole batch.
        let mut scratch: std::collections::BTreeMap<String, u64> =
            std::collections::BTreeMap::new();
        let mut starts: Vec<u64> = Vec::with_capacity(entries.len());
        for (key, count) in entries {
            let key_str = key.as_str();
            let running = scratch
                .get(key_str)
                .copied()
                .or_else(|| dense.map.get(key_str).copied())
                .unwrap_or(0);
            starts.push(running);
            let next = running
                .checked_add(u64::from(*count))
                .ok_or(ConsensusError::SeqOverflow)?;
            scratch.insert(key_str.to_string(), next);
        }

        // Phase 3: build the would-be-new map, persist it durably ONCE, THEN
        // publish. A crash before the publish leaves the prior map intact.
        let mut new_map = dense.map.clone();
        for (key_str, next) in &scratch {
            new_map.insert(key_str.clone(), *next);
        }
        let cap = dense.cap;
        let dir = self.dir.clone();
        let to_write = new_map.clone();
        tokio::task::spawn_blocking(move || write_dense_record(&dir, &to_write, cap))
            .await
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(std::io::Error::other(e))))?
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(e)))?;

        dense.map = new_map;
        Ok(starts)
    }

    async fn load_leases(&self) -> Result<Vec<LeaseRecord>, ConsensusError> {
        Ok(self.leases.lock().await.clone())
    }

    async fn persist_leases(
        &self,
        live: &[LeaseRecord],
        _epoch: Epoch,
    ) -> Result<(), ConsensusError> {
        let _guard = self.write_lock.lock().await;
        let dir = self.dir.clone();
        let to_write = live.to_vec();
        tokio::task::spawn_blocking(move || write_lease_record(&dir, &to_write))
            .await
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(std::io::Error::other(e))))?
            .map_err(|e| ConsensusError::PermanentDriver(Box::new(e)))?;
        *self.leases.lock().await = live.to_vec();
        Ok(())
    }
}

#[cfg(test)]
mod dense_tests {
    use super::*;
    use tsoracle_core::{Epoch, SeqKey};

    fn key(s: &str) -> SeqKey {
        SeqKey::try_new(s).unwrap()
    }

    #[tokio::test]
    async fn advance_is_gapless_and_per_key() {
        let dir = tempfile::tempdir().unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();

        // First block for "orders": [0, 5).
        assert_eq!(
            d.advance_dense(&key("orders"), 5, Epoch(1)).await.unwrap(),
            0
        );
        // Next block for "orders": [5, 8).
        assert_eq!(
            d.advance_dense(&key("orders"), 3, Epoch(1)).await.unwrap(),
            5
        );
        // "users" is independent, starts at 0.
        assert_eq!(
            d.advance_dense(&key("users"), 1, Epoch(1)).await.unwrap(),
            0
        );
        // load reflects committed counters.
        assert_eq!(d.load_dense_seq(&key("orders")).await.unwrap(), 8);
        assert_eq!(d.load_dense_seq(&key("users")).await.unwrap(), 1);
        assert_eq!(d.load_dense_seq(&key("absent")).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn counters_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let d = FileDriver::open_or_init(dir.path()).unwrap();
            d.advance_dense(&key("orders"), 10, Epoch(1)).await.unwrap();
        }
        let d2 = FileDriver::open_or_init(dir.path()).unwrap();
        // Next start is exactly the persisted counter — no gap, no rewind.
        assert_eq!(
            d2.advance_dense(&key("orders"), 1, Epoch(1)).await.unwrap(),
            10
        );
    }

    #[tokio::test]
    async fn fresh_key_advance_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        // Sanity: a fresh key with a small count succeeds.
        assert!(d.advance_dense(&key("k"), 1, Epoch(1)).await.is_ok());
    }

    #[tokio::test]
    async fn advance_past_u64_max_is_seq_overflow() {
        use std::collections::BTreeMap;
        let dir = tempfile::tempdir().unwrap();
        // Seed a dense record with "k" already near the ceiling.
        let mut m = BTreeMap::new();
        m.insert("k".to_string(), u64::MAX - 1);
        let bytes = crate::dense_record::encode(&m, DEFAULT_DENSE_CARDINALITY_CAP);
        std::fs::write(dir.path().join("dense"), bytes).unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        // count=2 would need u64::MAX-1 + 2 = overflow.
        let err = d.advance_dense(&key("k"), 2, Epoch(1)).await;
        assert!(matches!(
            err,
            Err(tsoracle_consensus::ConsensusError::SeqOverflow)
        ));
        // count=1 is exactly representable (lands at u64::MAX), so it succeeds.
        assert_eq!(
            d.advance_dense(&key("k"), 1, Epoch(1)).await.unwrap(),
            u64::MAX - 1
        );
    }

    #[tokio::test]
    async fn cardinality_cap_rejects_new_keys_when_full() {
        use std::collections::BTreeMap;
        let dir = tempfile::tempdir().unwrap();
        let mut m = BTreeMap::new();
        m.insert("a".to_string(), 1u64);
        m.insert("b".to_string(), 1u64);
        let bytes = crate::dense_record::encode(&m, 2); // cap = 2, already full
        std::fs::write(dir.path().join("dense"), bytes).unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        // Existing keys still advance.
        assert!(d.advance_dense(&key("a"), 1, Epoch(1)).await.is_ok());
        // A NEW key is rejected at the cap.
        let err = d.advance_dense(&key("c"), 1, Epoch(1)).await;
        assert!(matches!(
            err,
            Err(tsoracle_consensus::ConsensusError::SeqKeyCardinalityExceeded { cap: 2 })
        ));
    }

    #[tokio::test]
    async fn batch_advance_is_gapless_atomic_and_one_durable_write() {
        let dir = tempfile::tempdir().unwrap();
        // FileDriver holds an EXCLUSIVE directory lock for its lifetime, so the
        // first driver must be dropped (scope) before reopening — mirroring the
        // existing `counters_survive_reopen` test.
        {
            let d = FileDriver::open_or_init(dir.path()).unwrap();
            let starts = d
                .advance_dense_batch(&[(key("orders"), 5), (key("users"), 2)], Epoch(1))
                .await
                .unwrap();
            assert_eq!(starts, vec![0, 0]);
        }
        // Reopen: the whole batch was one durable write.
        let d2 = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(d2.load_dense_seq(&key("orders")).await.unwrap(), 5);
        assert_eq!(d2.load_dense_seq(&key("users")).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn batch_advance_duplicate_key_yields_adjacent_starts() {
        // A duplicate key within one batch (rejected by the server pre-commit,
        // but handled deterministically here so the driver is never the weak
        // link) must produce ADJACENT, non-overlapping blocks: the second
        // entry's start is the first entry's post-advance value. This pins the
        // accumulation contract directly, since the file driver returns starts.
        let dir = tempfile::tempdir().unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        let starts = d
            .advance_dense_batch(&[(key("k"), 3), (key("k"), 5)], Epoch(1))
            .await
            .unwrap();
        assert_eq!(starts, vec![0, 3]); // [0,3) then [3,8)
        assert_eq!(d.load_dense_seq(&key("k")).await.unwrap(), 8);
    }

    #[tokio::test]
    async fn batch_advance_empty_is_noop() {
        // An empty batch returns an empty start list without touching disk.
        let dir = tempfile::tempdir().unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(d.advance_dense_batch(&[], Epoch(1)).await.unwrap(), vec![]);
    }

    #[tokio::test]
    async fn batch_cardinality_is_atomic() {
        use std::collections::BTreeMap;
        let dir = tempfile::tempdir().unwrap();
        let mut m = BTreeMap::new();
        m.insert("a".to_string(), 1u64);
        let bytes = crate::dense_record::encode(&m, 1); // cap 1, full
        std::fs::write(dir.path().join("dense"), bytes).unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        let err = d
            .advance_dense_batch(&[(key("a"), 1), (key("b"), 1)], Epoch(1))
            .await;
        assert!(matches!(
            err,
            Err(tsoracle_consensus::ConsensusError::SeqKeyCardinalityExceeded { cap: 1 })
        ));
        // "a" unchanged — nothing committed.
        assert_eq!(d.load_dense_seq(&key("a")).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn batch_overflow_is_atomic_and_accumulates_duplicates() {
        use std::collections::BTreeMap;
        let dir = tempfile::tempdir().unwrap();
        let mut m = BTreeMap::new();
        m.insert("k".to_string(), u64::MAX - 5);
        let bytes = crate::dense_record::encode(&m, DEFAULT_DENSE_CARDINALITY_CAP);
        std::fs::write(dir.path().join("dense"), bytes).unwrap();
        let d = FileDriver::open_or_init(dir.path()).unwrap();
        let err = d
            .advance_dense_batch(&[(key("k"), 4), (key("k"), 4)], Epoch(1))
            .await;
        assert!(matches!(
            err,
            Err(tsoracle_consensus::ConsensusError::SeqOverflow)
        ));
        assert_eq!(d.load_dense_seq(&key("k")).await.unwrap(), u64::MAX - 5);
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;
    use tempfile::tempdir;

    fn rec(lease_id: u64) -> LeaseRecord {
        LeaseRecord {
            lease_id,
            holder: format!("holder-{lease_id}").into_bytes(),
            holder_epoch: lease_id + 10,
            ttl_ms: 10_000,
            ts_upper_bound: lease_id * 100,
            expires_at_ms: lease_id * 100 + 10_000,
            superseded: lease_id.is_multiple_of(2),
        }
    }

    #[tokio::test]
    async fn fresh_dir_has_empty_lease_set() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(
            driver.load_leases().await.unwrap(),
            Vec::<LeaseRecord>::new()
        );
    }

    #[tokio::test]
    async fn persist_leases_then_load_leases_roundtrips() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        let records = vec![rec(1), rec(2)];
        driver.persist_high_water(200, Epoch(1)).await.unwrap();
        driver.persist_leases(&records, Epoch(1)).await.unwrap();
        assert_eq!(driver.load_leases().await.unwrap(), records);
    }

    #[tokio::test]
    async fn leases_survive_reopen() {
        let dir = tempdir().unwrap();
        let records = vec![rec(1), rec(2)];
        {
            let driver = FileDriver::open_or_init(dir.path()).unwrap();
            driver.persist_high_water(200, Epoch(1)).await.unwrap();
            driver.persist_leases(&records, Epoch(1)).await.unwrap();
        }
        let reopened = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(reopened.load_leases().await.unwrap(), records);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn fresh_init_starts_at_zero() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(driver.load_high_water().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn persist_then_reload() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        let actual = driver.persist_high_water(12345, Epoch::ZERO).await.unwrap();
        assert_eq!(actual, 12345);
        drop(driver);
        let reopened = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(reopened.load_high_water().await.unwrap(), 12345);
    }

    #[tokio::test]
    async fn persist_is_monotonic() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(
            driver.persist_high_water(100, Epoch::ZERO).await.unwrap(),
            100
        );
        assert_eq!(
            driver.persist_high_water(50, Epoch::ZERO).await.unwrap(),
            100
        );
        assert_eq!(
            driver.persist_high_water(200, Epoch::ZERO).await.unwrap(),
            200
        );
    }

    #[tokio::test]
    async fn init_seeded_rejects_existing_state() {
        let dir = tempdir().unwrap();
        FileDriver::init_seeded(dir.path(), 1_700_000_000_000).unwrap();
        let err = FileDriver::init_seeded(dir.path(), 1_700_000_000_000).unwrap_err();
        match err {
            FileDriverError::Io(e) => assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists),
            _ => panic!("expected AlreadyExists"),
        }
    }

    #[tokio::test]
    async fn init_seeded_reloads_as_physical_ms() {
        // The seed argument is a physical_ms; on reload the driver reports the
        // same value (NOT shifted into a packed Timestamp). The allocator's
        // bounds and the file driver's stored value must use identical units.
        let dir = tempdir().unwrap();
        let seed = 1_700_000_000_000u64;
        FileDriver::init_seeded(dir.path(), seed).unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        assert_eq!(driver.load_high_water().await.unwrap(), seed);
        assert!(seed < tsoracle_core::PHYSICAL_MS_MAX);
    }

    #[tokio::test]
    async fn init_seeded_rejects_out_of_range_physical_ms() {
        let dir = tempdir().unwrap();
        let err = FileDriver::init_seeded(dir.path(), PHYSICAL_MS_MAX + 1).unwrap_err();
        assert!(matches!(err, FileDriverError::PhysicalMsOutOfRange(_)));
    }

    #[tokio::test]
    async fn persist_rejects_out_of_range_physical_ms() {
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        let err = driver
            .persist_high_water(PHYSICAL_MS_MAX + 1, Epoch::ZERO)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ConsensusError::AdvanceOutOfRange(at_least) if at_least == PHYSICAL_MS_MAX + 1),
            "out-of-range advance must surface as AdvanceOutOfRange carrying the offending value, got {err:?}"
        );
    }

    #[tokio::test]
    async fn open_or_init_rejects_out_of_range_state() {
        // Hand-write a state file whose encoded high_water exceeds the
        // 46-bit physical_ms cap. open_or_init must refuse to load it
        // rather than silently propagating an invariant violation into
        // the allocator.
        let dir = tempdir().unwrap();
        let state_path = dir.path().join("state");
        let bytes = record::encode(PHYSICAL_MS_MAX + 1);
        fs::write(&state_path, bytes).unwrap();
        let err = FileDriver::open_or_init(dir.path()).unwrap_err();
        assert!(
            matches!(err, FileDriverError::PhysicalMsOutOfRange(v) if v == PHYSICAL_MS_MAX + 1)
        );
    }

    #[tokio::test]
    async fn leadership_events_emits_initial_leader_at_epoch_zero() {
        // FileDriver is single-node by design: every observer sees a single,
        // permanent `Leader { epoch: 0 }` transition on subscription.
        let dir = tempdir().unwrap();
        let driver = FileDriver::open_or_init(dir.path()).unwrap();
        let mut stream = driver.leadership_events();
        let first = tokio::time::timeout(std::time::Duration::from_secs(1), stream.next())
            .await
            .expect("stream emits initial state within the timeout")
            .expect("stream is not closed");
        assert_eq!(first, LeaderState::Leader { epoch: Epoch::ZERO });
    }
}

#[cfg(test)]
mod stored_state_validation_tests {
    use super::*;
    use std::collections::BTreeMap;

    fn invalid_fixture(dir: &Path, case: u8) {
        fs::write(dir.join(STATE_FILE), record::encode(500)).unwrap();
        let mut dense = BTreeMap::new();
        let mut cap = DEFAULT_DENSE_CARDINALITY_CAP;
        let mut lease = LeaseRecord {
            lease_id: 100,
            holder: vec![1],
            holder_epoch: 1,
            ttl_ms: 5,
            ts_upper_bound: 200,
            expires_at_ms: 1000,
            superseded: false,
        };
        match case {
            0 => {
                dense.insert("a".to_string(), 1);
                cap = 0;
            }
            1 => {
                dense.insert(String::new(), 1);
            }
            2 => lease.lease_id = 201,
            3 => lease.ts_upper_bound = 501,
            4 => lease.holder.clear(),
            5 => lease.holder = vec![1; tsoracle_core::MAX_LEASE_HOLDER_LEN + 1],
            _ => lease.ttl_ms = 0,
        }
        fs::write(dir.join(DENSE_FILE), dense_record::encode(&dense, cap)).unwrap();
        fs::write(dir.join(LEASES_FILE), lease_record::encode(&[lease])).unwrap();
    }

    #[cfg(feature = "stopped-state-export")]
    #[test]
    fn startup_and_export_reject_the_same_invalid_records() {
        for case in 0..7 {
            let dir = tempfile::tempdir().unwrap();
            invalid_fixture(dir.path(), case);
            let driver_error = FileDriver::open_or_init(dir.path()).unwrap_err();
            let FileDriverError::InvalidState {
                source: driver_source,
                ..
            } = driver_error
            else {
                panic!("expected typed stored-state validation");
            };
            let export_error = crate::StoppedFileState::open(dir.path())
                .unwrap()
                .receipt()
                .unwrap_err();
            let crate::ExportError::Validation {
                source: export_source,
                ..
            } = export_error
            else {
                panic!("expected typed export validation");
            };
            assert_eq!(export_source, driver_source, "case {case}");
        }
    }

    #[cfg(not(feature = "stopped-state-export"))]
    #[test]
    fn default_startup_preserves_semantic_record_acceptance() {
        for case in 0..7 {
            let dir = tempfile::tempdir().unwrap();
            invalid_fixture(dir.path(), case);
            assert!(FileDriver::open_or_init(dir.path()).is_ok(), "case {case}");
        }
    }

    #[cfg(not(feature = "stopped-state-export"))]
    #[test]
    fn default_seed_does_not_create_a_lock() {
        let dir = tempfile::tempdir().unwrap();
        FileDriver::init_seeded(dir.path(), 500).unwrap();
        assert!(dir.path().join(STATE_FILE).exists());
        assert!(!dir.path().join(LOCK_FILE).exists());
    }

    #[cfg(not(feature = "stopped-state-export"))]
    #[test]
    fn default_seed_accepts_a_live_owner() {
        let dir = tempfile::tempdir().unwrap();
        let _owner = FileDriver::open_or_init(dir.path()).unwrap();
        FileDriver::init_seeded(dir.path(), 500).unwrap();
    }

    #[cfg(feature = "stopped-state-export")]
    #[test]
    fn seeded_state_refuses_a_live_owner() {
        let dir = tempfile::tempdir().unwrap();
        let _owner = FileDriver::open_or_init(dir.path()).unwrap();
        assert!(matches!(
            FileDriver::init_seeded(dir.path(), 500),
            Err(FileDriverError::AlreadyLocked { .. })
        ));
        assert!(!dir.path().join(STATE_FILE).exists());
    }
}
