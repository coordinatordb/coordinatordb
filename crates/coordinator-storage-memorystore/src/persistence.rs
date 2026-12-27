/*! Durable appends and per-database grouped synchronization of independent MemoryStore tables. */

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{Error, Result, table_data_path};

use crate::format;
use crate::observer::Observer;

pub const FILE_NAME: &str = "memory.bin";
pub const TEMP_FILE_NAME: &str = "memory.bin.tmp";

/** One file awaiting its own synchronization result. */
struct Pending {
    file: Arc<dyn StoreFile>,
    name: String,
    observer: Option<Arc<dyn Observer>>,
    result: Mutex<Option<Result<()>>>,
}

#[derive(Default)]
struct Queue {
    pending: VecDeque<Arc<Pending>>,
    running: bool,
}

/**
 * The database's group-commit queue. A leader drains batches while other writers enqueue;
 * queue locks never cover encoding or appends. Every file receives its own result, and one
 * failed synchronization neither suppresses nor guarantees another file's result.
 */
#[derive(Default)]
pub struct GroupCommit {
    queue: Mutex<Queue>,
    ready: Condvar,
}

/** RAII guard ensuring a panicking group-commit leader never leaves `running = true` forever. */
struct LeaderGuard<'a> {
    group: &'a GroupCommit,
    in_flight: Vec<Arc<Pending>>,
    finished: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut queue = self.group.queue();
        for item in self.in_flight.drain(..) {
            let mut slot = GroupCommit::result(&item);
            if slot.is_none() {
                *slot = Some(Err(Error::internal("Memory group commit leader panicked")));
            }
        }
        queue.running = false;
        self.group.ready.notify_all();
    }
}

impl GroupCommit {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn result(pending: &Pending) -> MutexGuard<'_, Option<Result<()>>> {
        pending
            .result
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /** Synchronize one appended file and wait for its individual durable outcome. */
    fn sync(
        self: &Arc<Self>,
        file: Arc<dyn StoreFile>,
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
    ) -> Result<()> {
        let pending = Arc::new(Pending {
            file,
            name: name.to_owned(),
            observer: observer.clone(),
            result: Mutex::new(None),
        });
        let mut queue = self.queue();
        queue.pending.push_back(Arc::clone(&pending));
        loop {
            if let Some(result) = Self::result(&pending).take() {
                return result;
            }
            if !queue.running {
                queue.running = true;
                break;
            }
            queue = self
                .ready
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
        }
        let mut guard = LeaderGuard {
            group: self,
            in_flight: Vec::new(),
            finished: false,
        };
        loop {
            let batch = queue.pending.drain(..).collect::<Vec<_>>();
            if batch.is_empty() {
                queue.running = false;
                guard.finished = true;
                self.ready.notify_all();
                return Self::result(&pending)
                    .take()
                    .expect("the leader synchronized its own file");
            }
            guard.in_flight = batch;
            drop(queue);
            let width = guard.in_flight.len();
            let results = guard
                .in_flight
                .iter()
                .map(|item| item.file.sync())
                .collect::<Vec<_>>();
            queue = self.queue();
            for (item, result) in guard.in_flight.iter().zip(results) {
                *Self::result(item) = Some(result);
            }
            self.ready.notify_all();
            drop(queue);
            let completed = std::mem::take(&mut guard.in_flight);
            for item in completed {
                if let Some(observer) = &item.observer {
                    observer.group_sync(&item.name, width);
                }
            }
            queue = self.queue();
        }
    }
}

/** The open append handle, its immutable-base boundary, and its last valid offset. */
pub struct Persistence {
    pub(crate) file: Arc<dyn StoreFile>,
    pub(crate) path: String,
    pub(crate) base: u64,
    pub offset: u64,
    /** Highest commit sequence persisted in this file (base snapshot or last ordinary frame). */
    pub(crate) last_commit: u64,
    pub(crate) failed: bool,
    group: Arc<GroupCommit>,
}

impl Persistence {
    /** Create and synchronize an empty-base file before its catalog metadata is published. */
    pub fn create(files: &dyn FileStore, table_id: u128) -> Result<Persistence> {
        let path = format!("{}/{FILE_NAME}", table_data_path(table_id));
        let file = files.create(&path)?;
        let base = format::empty_base(table_id);
        file.write_all_at(&base, 0)?;
        file.sync()?;
        files.sync_dir(&table_data_path(table_id))?;
        Ok(Persistence {
            file: Arc::from(file),
            path,
            base: base.len() as u64,
            offset: base.len() as u64,
            last_commit: 0,
            failed: false,
            group: files.caches().get::<GroupCommit>(),
        })
    }

    /** Adopt a recovered file at its last valid offset and join the database sync queue. */
    pub fn recovered(
        file: Box<dyn StoreFile>,
        path: String,
        base: u64,
        offset: u64,
        last_commit: u64,
        group: Arc<GroupCommit>,
    ) -> Persistence {
        Persistence {
            file: Arc::from(file),
            path,
            base,
            offset,
            last_commit,
            failed: false,
            group,
        }
    }

    /** Whether the append-only portion reached the automatic snapshot threshold. */
    pub fn needs_snapshot(&self) -> bool {
        const MIN_JOURNAL: u64 = 256 * 1024 * 1024;
        self.offset.saturating_sub(self.base) >= MIN_JOURNAL.max(self.base)
    }

    /** Reject writes after a rollback whose result could not be made durable. */
    pub fn check(&self) -> Result<()> {
        if self.failed {
            return Err(Error::io(format!(
                "Memory journal {} needs recovery before another write",
                self.path
            )));
        }
        Ok(())
    }

    /**
     * Append and group-synchronize a complete frame. On failure, restore the previous valid
     * length; if that cannot be guaranteed, reject every later write until recovery.
     */
    pub fn append(
        &mut self,
        frame: &[u8],
        name: &str,
        observer: &Option<Arc<dyn Observer>>,
        appended: impl FnOnce(),
    ) -> Result<()> {
        self.check()?;
        let previous = self.offset;
        let result = self.file.write_all_at(frame, previous).and_then(|()| {
            appended();
            self.group.sync(Arc::clone(&self.file), name, observer)
        });
        if let Err(error) = result {
            let rollback = self
                .file
                .set_len(previous)
                .and_then(|()| self.group.sync(Arc::clone(&self.file), name, observer));
            if let Err(rollback) = rollback {
                self.failed = true;
                return Err(Error::io(format!(
                    "cannot roll back Memory journal {} after [{}]; rollback failed [{}]",
                    self.path,
                    error.message(),
                    rollback.message()
                )));
            }
            return Err(error);
        }
        self.offset = previous + frame.len() as u64;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use coordinator_types::ErrorCode;

    use super::*;

    #[derive(Default)]
    struct State {
        bytes: Vec<u8>,
        fail_write: bool,
        fail_sync_once: bool,
        fail_set_len: bool,
    }

    struct FaultFile(Arc<Mutex<State>>);

    impl StoreFile for FaultFile {
        fn len(&self) -> Result<u64> {
            Ok(self.0.lock().unwrap().bytes.len() as u64)
        }

        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
            let state = self.0.lock().unwrap();
            let offset = offset as usize;
            if offset + buf.len() > state.bytes.len() {
                return Err(Error::format("short test read"));
            }
            buf.copy_from_slice(&state.bytes[offset..offset + buf.len()]);
            Ok(())
        }

        fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.fail_write {
                return Err(Error::io("injected write failure"));
            }
            let offset = offset as usize;
            if state.bytes.len() < offset + data.len() {
                state.bytes.resize(offset + data.len(), 0);
            }
            state.bytes[offset..offset + data.len()].copy_from_slice(data);
            Ok(())
        }

        fn set_len(&self, len: u64) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.fail_set_len {
                return Err(Error::io("injected truncate failure"));
            }
            state.bytes.resize(len as usize, 0);
            Ok(())
        }

        fn sync(&self) -> Result<()> {
            let mut state = self.0.lock().unwrap();
            if state.fail_sync_once {
                state.fail_sync_once = false;
                return Err(Error::io("injected sync failure"));
            }
            Ok(())
        }
    }

    fn writer_in(group: Arc<GroupCommit>) -> (Persistence, Arc<Mutex<State>>) {
        let state = Arc::new(Mutex::new(State {
            bytes: b"abc".to_vec(),
            ..State::default()
        }));
        let persistence = Persistence::recovered(
            Box::new(FaultFile(Arc::clone(&state))),
            "test".into(),
            0,
            3,
            0,
            group,
        );
        (persistence, state)
    }

    fn writer() -> (Persistence, Arc<Mutex<State>>) {
        writer_in(Arc::new(GroupCommit::default()))
    }

    #[test]
    fn append_and_sync_failures_roll_back_before_another_write() {
        for sync in [false, true] {
            let (mut persistence, state) = writer();
            {
                let mut state = state.lock().unwrap();
                state.fail_write = !sync;
                state.fail_sync_once = sync;
            }
            let error = persistence.append(b"new", "t", &None, || ()).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::IoError);
            assert_eq!(persistence.offset, 3);
            assert_eq!(persistence.file.len().unwrap(), 3);
            state.lock().unwrap().fail_write = false;
            persistence.append(b"ok", "t", &None, || ()).unwrap();
            assert_eq!(persistence.offset, 5);
        }
    }

    #[test]
    fn an_unsuccessful_rollback_fails_the_writer() {
        let (mut persistence, state) = writer();
        {
            let mut state = state.lock().unwrap();
            state.fail_write = true;
            state.fail_set_len = true;
        }
        assert_eq!(
            persistence
                .append(b"new", "t", &None, || ())
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            persistence.check().unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(
            persistence
                .append(b"again", "t", &None, || ())
                .unwrap_err()
                .error_code(),
            ErrorCode::IoError
        );
    }

    #[test]
    fn snapshot_threshold_uses_the_larger_of_256_mib_and_the_base() {
        let (persistence, _) = writer();
        let mut persistence = persistence;
        persistence.base = 64;
        persistence.offset = 64 + 256 * 1024 * 1024 - 1;
        assert!(!persistence.needs_snapshot());
        persistence.offset += 1;
        assert!(persistence.needs_snapshot());
        persistence.base = 512 * 1024 * 1024;
        persistence.offset = persistence.base + 256 * 1024 * 1024;
        assert!(!persistence.needs_snapshot());
        persistence.offset = persistence.base * 2;
        assert!(persistence.needs_snapshot());
    }

    #[test]
    fn grouped_sync_is_batched_and_one_file_failure_does_not_fail_another() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        struct Gate(Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>);
        impl Observer for Gate {
            fn group_sync(&self, table: &str, batch: usize) {
                if table != "a" || batch != 1 {
                    return;
                }
                if let Some((entered, release)) = self.0.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    release.recv_timeout(Duration::from_secs(5)).unwrap();
                }
            }
        }

        let group = Arc::new(GroupCommit::default());
        let (mut first, first_state) = writer_in(Arc::clone(&group));
        let (mut second, second_state) = writer_in(Arc::clone(&group));
        second_state.lock().unwrap().fail_sync_once = true;
        let (entered_tx, entered) = mpsc::channel();
        let (release_tx, release) = mpsc::channel();
        let observer = Arc::new(Gate(Mutex::new(Some((entered_tx, release)))));
        let first_thread =
            std::thread::spawn(move || first.append(b"one", "a", &Some(observer), || ()));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let second_thread = std::thread::spawn(move || second.append(b"two", "b", &None, || ()));
        let deadline = Instant::now() + Duration::from_secs(5);
        while group.queue().pending.len() != 1 {
            assert!(
                Instant::now() < deadline,
                "the second writer did not enqueue"
            );
            std::thread::yield_now();
        }
        release_tx.send(()).unwrap();
        first_thread.join().unwrap().unwrap();
        assert_eq!(
            second_thread.join().unwrap().unwrap_err().error_code(),
            ErrorCode::IoError
        );
        assert_eq!(first_state.lock().unwrap().bytes, b"abcone");
        assert_eq!(second_state.lock().unwrap().bytes, b"abc");
    }

    #[test]
    fn concurrent_sync_waiters_never_miss_a_batch_notification() {
        for _ in 0..20 {
            let group = Arc::new(GroupCommit::default());
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    let group = Arc::clone(&group);
                    scope.spawn(move || {
                        for _ in 0..50 {
                            let file: Arc<dyn StoreFile> =
                                Arc::new(FaultFile(Arc::new(Mutex::new(State::default()))));
                            group.sync(file, "t", &None).unwrap();
                        }
                    });
                }
            });
            assert!(!group.queue().running);
            assert!(group.queue().pending.is_empty());
        }
    }

    #[test]
    fn a_failed_commit_neither_publishes_nor_skips_its_sequence() {
        use coordinator_columns::ColumnBuffer;
        use coordinator_types::{DataType, Value};

        use crate::block::{Block, BlockRef, BlockSchema};
        use crate::store::{MemTable, Prepared};
        use crate::version::{Version, VersionChange};

        fn prepared(base: &Version) -> Result<Prepared<()>> {
            let mut change = VersionChange::new(base);
            change.next_block = 2;
            change.adds.push(BlockRef::whole(Block::new(
                1,
                Arc::new(BlockSchema {
                    names: vec!["k".into()],
                    types: vec![DataType::Int64],
                }),
                {
                    let mut column = ColumnBuffer::new(&DataType::Int64);
                    column.push(Value::Int64(1))?;
                    vec![column]
                },
            )));
            let version = change.apply(base)?;
            Ok(Prepared {
                version,
                change,
                value: (),
            })
        }

        for sync in [false, true] {
            let (persistence, state) = writer();
            let table = MemTable::recovered(Version::default(), 0, persistence);
            {
                let mut state = state.lock().unwrap();
                state.fail_write = !sync;
                state.fail_sync_once = sync;
            }
            assert_eq!(
                table.commit("t", &None, prepared).unwrap_err().error_code(),
                ErrorCode::IoError
            );
            assert_eq!((table.current().rows, table.current().next_block), (0, 1));
            state.lock().unwrap().fail_write = false;
            let ((), version) = table.commit("t", &None, prepared).unwrap();
            assert_eq!((version.rows, version.next_block), (1, 2));
            assert_eq!(table.current().rows, 1);
            let state = state.lock().unwrap();
            assert_eq!(
                u64::from_le_bytes(state.bytes[11..19].try_into().unwrap()),
                1,
                "the failed attempt did not consume a commit sequence"
            );
        }
    }
}
