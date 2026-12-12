use std::{
    collections::{BTreeMap, HashMap},
    io::{ErrorKind, Read, Write},
    iter::repeat_with,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use file_manager::{fs::StdFileManager, memory::MemoryFileManager, FileManager};
use parking_lot::{Condvar, Mutex};
use tempfile::tempdir;

use crate::{
    entry::NEW_ENTRY, Configuration, Entry, EntryId, LogManager, LogPosition, ReadChunkResult,
    RecoveredSegment, Recovery, SegmentReader, WriteAheadLog,
};

#[derive(Default, Debug, Clone)]
struct LoggingCheckpointer {
    invocations: Arc<Mutex<Vec<CheckpointCall>>>,
}

#[derive(Debug)]
enum CheckpointCall {
    ShouldRecoverSegment {
        version_info: Vec<u8>,
    },
    Recover {
        entry_id: EntryId,
        data: Vec<Vec<u8>>,
    },
    Checkpoint {
        data: HashMap<EntryId, Vec<Vec<u8>>>,
    },
}

impl<M> LogManager<M> for LoggingCheckpointer
where
    M: file_manager::FileManager,
{
    fn should_recover_segment(&mut self, segment: &RecoveredSegment) -> std::io::Result<Recovery> {
        let mut invocations = self.invocations.lock();
        invocations.push(CheckpointCall::ShouldRecoverSegment {
            version_info: segment.version_info.clone(),
        });

        Ok(Recovery::Recover)
    }

    fn recover(&mut self, entry: &mut Entry<'_, M::File>) -> std::io::Result<()> {
        let entry_id = entry.id;

        if let Some(chunks) = entry.read_all_chunks()? {
            let mut invocations = self.invocations.lock();
            invocations.push(CheckpointCall::Recover {
                entry_id,
                data: chunks,
            });
        }

        Ok(())
    }

    fn checkpoint_to(
        &mut self,
        _last_checkpointed_id: EntryId,
        entries: &mut SegmentReader<M::File>,
        _wal: &WriteAheadLog<M>,
    ) -> std::io::Result<()> {
        let mut invocations = self.invocations.lock();
        let mut data = HashMap::new();
        while let Some(mut entry) = entries.read_entry()? {
            if let Some(entry_chunks) = entry.read_all_chunks()? {
                data.insert(entry.id(), entry_chunks);
            }
        }
        invocations.push(CheckpointCall::Checkpoint { data });

        Ok(())
    }
}

fn basic<M: FileManager, P: AsRef<Path>>(manager: M, path: P) {
    let checkpointer = LoggingCheckpointer::default();

    let message = b"hello world";

    let config = Configuration::default_with_manager(path, manager);

    let wal = config.clone().open(checkpointer.clone()).unwrap();
    let mut writer = wal.begin_entry().unwrap();
    let record = writer.write_chunk(message).unwrap();
    let written_entry_id = writer.commit().unwrap();
    println!("hello world written to {record:?} in {written_entry_id:?}");
    drop(wal);

    let invocations = checkpointer.invocations.lock();
    assert!(invocations.is_empty());
    drop(invocations);

    let wal = config.open(checkpointer.clone()).unwrap();

    let invocations = checkpointer.invocations.lock();
    println!("Invocations: {invocations:?}");
    assert_eq!(invocations.len(), 2);
    match &invocations[0] {
        CheckpointCall::ShouldRecoverSegment { version_info } => {
            assert!(version_info.is_empty());
        }
        other => unreachable!("unexpected invocation: {other:?}"),
    }
    match &invocations[1] {
        CheckpointCall::Recover { entry_id, data } => {
            assert_eq!(written_entry_id, *entry_id);
            assert_eq!(data.len(), 1);
            assert_eq!(data[0], message);
        }
        other => unreachable!("unexpected invocation: {other:?}"),
    }
    drop(invocations);

    let mut reader = wal.read_at(record.position).unwrap();
    let mut buffer = Vec::new();
    reader.read_to_end(&mut buffer).unwrap();
    assert_eq!(buffer, message);
    assert!(reader.crc_is_valid().expect("error validating crc"));
    drop(reader);

    let mut writer = wal.begin_entry().unwrap();
    let _ = writer.write_chunk(message).unwrap();
    let written_entry_id = writer.commit().unwrap();

    wal.checkpoint_active()
        .expect("Could not checkpoint active log");
    wal.shutdown().unwrap();

    let invocations = checkpointer.invocations.lock();
    println!("Invocations: {invocations:?}");
    assert_eq!(invocations.len(), 3);
    match &invocations[2] {
        CheckpointCall::Checkpoint { data } => {
            let item = data.get(&written_entry_id).expect(&format!(
                "Could not find checkpointed entry: {:?}",
                written_entry_id
            ));
            assert_eq!(item.len(), 1);
            assert_eq!(item[0], message);
        }
        other => unreachable!("unexpected invocation: {other:?}"),
    }
    drop(invocations);
}

#[test]
fn basic_std() {
    let dir = tempdir().unwrap();
    basic(StdFileManager::default(), &dir);
}

#[test]
fn basic_memory() {
    basic(MemoryFileManager::default(), "/");
}

#[derive(Debug, Default, Clone)]
struct VerifyingCheckpointer {
    entries: Arc<Mutex<BTreeMap<EntryId, Vec<Vec<u8>>>>>,
}

impl<M> LogManager<M> for VerifyingCheckpointer
where
    M: file_manager::FileManager,
{
    fn recover(&mut self, entry: &mut Entry<'_, M::File>) -> std::io::Result<()> {
        dbg!(entry.id);
        if let Some(chunks) = entry.read_all_chunks()? {
            let mut entries = self.entries.lock();
            entries.insert(dbg!(entry.id), chunks);
        }

        Ok(())
    }

    fn checkpoint_to(
        &mut self,
        last_checkpointed_id: EntryId,
        reader: &mut SegmentReader<M::File>,
        _wal: &WriteAheadLog<M>,
    ) -> std::io::Result<()> {
        println!("Checkpointed to {last_checkpointed_id:?}");
        let mut entries = self.entries.lock();
        while let Some(mut entry) = reader.read_entry().unwrap() {
            let expected_data = entries.remove(&entry.id).expect("unknown entry id");
            let stored_data = entry
                .read_all_chunks()
                .unwrap()
                .expect("encountered aborted entry");
            assert_eq!(expected_data, stored_data);
        }
        entries.retain(|entry_id, _| *entry_id > last_checkpointed_id);
        Ok(())
    }
}

fn multithreaded<M: FileManager, P: AsRef<Path>>(manager: M, path: P) {
    let mut threads = Vec::new();

    let checkpointer = VerifyingCheckpointer::default();
    let original_entries = checkpointer.entries.clone();
    let wal = Configuration::default_with_manager(path.as_ref(), manager.clone())
        .open(checkpointer)
        .unwrap();

    for _ in 0..5 {
        let wal = wal.clone();
        let written_entries = original_entries.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = fastrand::Rng::new();
            for _ in 1..10 {
                let mut messages = Vec::with_capacity(rng.usize(1..=8));
                let mut writer = wal.begin_entry().unwrap();
                for _ in 0..messages.capacity() {
                    let message = repeat_with(|| 42)
                        .take(rng.usize(..65_536))
                        .collect::<Vec<_>>();
                    // let message = vec![42; 256];
                    writer.write_chunk(&message).unwrap();
                    messages.push(message);
                }
                // Lock entries before pushing the commit to ensure that a
                // checkpoint operation can't happen before we insert this
                // entry.
                let mut entries = written_entries.lock();
                entries.insert(writer.id(), messages);
                drop(entries);
                writer.commit().unwrap();
            }
        }));
    }

    for thread in threads {
        thread.join().unwrap();
    }

    wal.shutdown().unwrap();

    println!("Reopening log");
    let checkpointer = VerifyingCheckpointer::default();
    let recovered_entries = checkpointer.entries.clone();
    let _wal = Configuration::default_with_manager(path.as_ref(), manager)
        .open(checkpointer)
        .unwrap();
    let recovered_entries = recovered_entries.lock();
    let original_entries = original_entries.lock();
    // Check keys first because it's easier to verify a list of ids than it is
    // to look at debug output of a bunch of bytes.
    assert_eq!(
        original_entries.keys().collect::<Vec<_>>(),
        recovered_entries.keys().collect::<Vec<_>>()
    );
    assert_eq!(&*original_entries, &*recovered_entries);
}

#[test]
fn multithreaded_std() {
    let dir = tempdir().unwrap();
    multithreaded(StdFileManager::default(), &dir);
}

#[test]
fn multithreaded_memory() {
    multithreaded(MemoryFileManager::default(), "/");
}

fn aborted_entry<M: FileManager, P: AsRef<Path>>(manager: M, path: P) {
    let checkpointer = LoggingCheckpointer::default();

    let message = b"hello world";

    let wal = Configuration::default_with_manager(path.as_ref(), manager.clone())
        .open(checkpointer.clone())
        .unwrap();
    let mut writer = wal.begin_entry().unwrap();
    let record = writer.write_chunk(message).unwrap();
    let written_entry_id = writer
        .commit_and(|file| file.write_all(&[NEW_ENTRY]))
        .unwrap();
    println!("hello world written to {record:?} in {written_entry_id:?}");
    drop(wal);

    let invocations = checkpointer.invocations.lock();
    assert!(invocations.is_empty());
    drop(invocations);

    Configuration::default_with_manager(path.as_ref(), manager)
        .open(checkpointer.clone())
        .unwrap();

    let invocations = checkpointer.invocations.lock();
    assert_eq!(invocations.len(), 2);
    match &invocations[0] {
        CheckpointCall::ShouldRecoverSegment { version_info } => {
            assert!(version_info.is_empty());
        }
        other => unreachable!("unexpected invocation: {other:?}"),
    }
    match &invocations[1] {
        CheckpointCall::Recover { entry_id, data } => {
            assert_eq!(written_entry_id, *entry_id);
            assert_eq!(data.len(), 1);
            assert_eq!(data[0], message);
        }
        other => unreachable!("unexpected invocation: {other:?}"),
    }
    drop(invocations);
}

#[test]
fn aborted_entry_std() {
    let dir = tempdir().unwrap();
    aborted_entry(StdFileManager::default(), &dir);
}

#[test]
fn aborted_entry_memory() {
    aborted_entry(MemoryFileManager::default(), "/");
}

fn always_checkpointing<M: FileManager, P: AsRef<Path>>(manager: M, path: P) {
    let checkpointer = LoggingCheckpointer::default();
    let config =
        Configuration::default_with_manager(path.as_ref(), manager).checkpoint_after_bytes(33);

    let mut written_chunks = Vec::new();
    for i in 0_usize..100 {
        println!("About to insert {i}");
        let wal = config.clone().open(checkpointer.clone()).unwrap();
        let mut writer = wal.begin_entry().unwrap();
        println!("Writing {i}");
        let record = writer.write_chunk(&i.to_be_bytes()).unwrap();
        let written_entry_id = writer.commit().unwrap();
        println!("{i} written to {record:?} in {written_entry_id:?}");
        written_chunks.push((written_entry_id, record));
        wal.shutdown().unwrap();
    }

    // Because we write and close the database so quickly, it's possible for the
    // final write to not have been checkpointed by the background thread. So,
    // we'll reopen the WAL one more time and sleep for a moment to allow it to
    // finish.
    let _wal = config.open(checkpointer.clone()).unwrap();
    std::thread::sleep(Duration::from_millis(100));

    let invocations = checkpointer.invocations.lock();
    println!("Invocations: {invocations:?}");

    for (index, (entry_id, _)) in written_chunks.into_iter().enumerate() {
        println!("Checking {index}");
        let chunk_data = invocations
            .iter()
            .find_map(|call| {
                if let CheckpointCall::Checkpoint { data, .. } = call {
                    data.get(&entry_id)
                } else {
                    None
                }
            })
            .expect("entry not checkpointed");

        assert_eq!(chunk_data[0], index.to_be_bytes());
    }
}

#[test]
fn always_checkpointing_std() {
    let dir = tempdir().unwrap();
    always_checkpointing(StdFileManager::default(), &dir);
}

#[test]
fn always_checkpointing_memory() {
    always_checkpointing(MemoryFileManager::default(), "/");
}

#[test]
fn recover_after_first_rollback() {
    let dir = tempdir().unwrap();
    let checkpointer = LoggingCheckpointer::default();
    let log = WriteAheadLog::recover(&dir, checkpointer.clone()).unwrap();

    // this entry is rolled back
    log.begin_entry().unwrap();

    let mut entry = log.begin_entry().unwrap();
    let expected_id = entry.id();
    entry.write_chunk(b"test").unwrap();
    entry.commit().unwrap();

    log.shutdown().unwrap();

    WriteAheadLog::recover(&dir, checkpointer.clone()).unwrap();

    let invocations = checkpointer.invocations.lock();
    println!("Invocations: {invocations:?}");
    assert_eq!(invocations.len(), 2);
    assert!(matches!(
        invocations[0],
        CheckpointCall::ShouldRecoverSegment { .. }
    ));
    let CheckpointCall::Recover { entry_id, data } = &invocations[1] else {
        unreachable!()
    };
    assert_eq!(*entry_id, expected_id);
    assert_eq!(data.len(), 1);
    assert_eq!(data[0], b"test");
}

// ---------------------------------------------------------------------------
// Regression coverage for position reads racing background segment
// checkpointing and recycling.
// ---------------------------------------------------------------------------

/// A checkpointer that blocks inside `checkpoint_to` after draining the
/// segment, giving a test precise control over when the checkpoint thread is
/// allowed to proceed to closing/draining/recycling the segment.
#[derive(Debug, Clone)]
struct BlockingCheckpointer {
    entered: Arc<(Mutex<usize>, Condvar)>,
    block_on_round: usize,
    release: Arc<AtomicUsize>,
}

impl BlockingCheckpointer {
    fn new(block_on_round: usize) -> (Self, Arc<(Mutex<usize>, Condvar)>, Arc<AtomicUsize>) {
        let entered = Arc::new((Mutex::new(0), Condvar::new()));
        let release = Arc::new(AtomicUsize::new(0));
        (
            Self {
                entered: entered.clone(),
                block_on_round,
                release: release.clone(),
            },
            entered,
            release,
        )
    }
}

fn wait_for_checkpoint_round(entered: &Arc<(Mutex<usize>, Condvar)>, round: usize) {
    let (lock, condvar) = &**entered;
    let mut count = lock.lock();
    while *count < round {
        condvar.wait(&mut count);
    }
}

impl<M> LogManager<M> for BlockingCheckpointer
where
    M: file_manager::FileManager,
{
    fn recover(&mut self, _entry: &mut Entry<'_, M::File>) -> std::io::Result<()> {
        Ok(())
    }

    fn checkpoint_to(
        &mut self,
        _last_checkpointed_id: EntryId,
        entries: &mut SegmentReader<M::File>,
        _wal: &WriteAheadLog<M>,
    ) -> std::io::Result<()> {
        // Drain the segment so checkpoint accounting matches a real run.
        while let Some(mut entry) = entries.read_entry()? {
            while let ReadChunkResult::Chunk(chunk) = entry.read_chunk()? {
                chunk.skip_remaining_bytes()?;
            }
        }

        let round = {
            let (lock, condvar) = &*self.entered;
            let mut entered = lock.lock();
            *entered += 1;
            condvar.notify_all();
            *entered
        };

        if round == self.block_on_round {
            while self.release.load(Ordering::SeqCst) < round {
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        Ok(())
    }
}

/// Polls `read_at` until the position is refused with a `NotFound` error.
fn wait_for_position_unreadable<M: FileManager>(wal: &WriteAheadLog<M>, position: LogPosition) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match wal.read_at(position) {
            Ok(reader) => {
                // The gate is still open; release this probe lease and retry.
                drop(reader);
            }
            Err(err) => {
                assert_eq!(
                    err.kind(),
                    ErrorKind::NotFound,
                    "expected a clear NotFound for a reclaimed position, got {err:?}"
                );
                return;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "position {position:?} remained readable after checkpoint recycling"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A reader that has opened a saved position and stays open across a
/// checkpoint must keep observing the original entry's bytes (with a valid
/// CRC) until it exits. Once it exits, the segment is recycled and the old
/// position must fail with a clear error. Writes and reads continue to make
/// progress throughout.
fn pinned_reader_survives_segment_recycle<M, P>(manager: M, path: P)
where
    M: FileManager + 'static,
    P: AsRef<Path>,
{
    let (checkpointer, entered, release) = BlockingCheckpointer::new(1);
    let wal = Configuration::default_with_manager(path, manager)
        .preallocate_bytes(4096)
        // Every non-empty entry crosses this threshold, so each commit rotates
        // the active segment and queues a checkpoint.
        .checkpoint_after_bytes(1)
        .open(checkpointer)
        .unwrap();

    let payload = b"original entry data for the pinned reader";
    let mut writer = wal.begin_entry().unwrap();
    let record = writer.write_chunk(payload).unwrap();
    let position = record.position;
    writer.commit().unwrap();
    wait_for_checkpoint_round(&entered, 1);

    // Open the reader while the checkpoint thread is paused inside
    // `checkpoint_to`, and consume only the first bytes so the reader stays
    // alive and pins the segment generation.
    let mut reader = wal.read_at(position).unwrap();
    let mut first = [0u8; 8];
    reader.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"original");

    // Release the blocked checkpoint. It closes the segment to new readers
    // and then blocks draining the lease held by `reader`.
    release.store(1, Ordering::SeqCst);

    // New reads of the same position must be refused immediately with a clear
    // error once the checkpoint closes the segment.
    wait_for_position_unreadable(&wal, position);

    // The pinned reader must still return exactly the original entry's
    // remaining bytes and a valid CRC -- never data from a recycled record.
    let mut rest = Vec::new();
    reader.read_to_end(&mut rest).unwrap();
    assert_eq!(rest, payload[8..]);
    assert!(reader.crc_is_valid().unwrap());
    drop(reader);

    // After the reader exits, reclamation proceeds and the original position
    // stays unreadable.
    wait_for_position_unreadable(&wal, position);

    // Writes and immediate reads keep progressing while checkpoints run. A
    // read that loses the race with recycling may be NotFound; any read that
    // succeeds must return the exact bytes written.
    for i in 0..16u32 {
        let mut writer = wal.begin_entry().unwrap();
        let chunk = format!("post-checkpoint write {i:04}").into_bytes();
        let record = writer.write_chunk(&chunk).unwrap();
        writer.commit().unwrap();

        match wal.read_at(record.position) {
            Ok(mut reader) => {
                let mut buffer = Vec::new();
                reader.read_to_end(&mut buffer).unwrap();
                assert!(reader.crc_is_valid().unwrap());
                assert_eq!(buffer, chunk);
            }
            Err(err) => assert_eq!(err.kind(), ErrorKind::NotFound),
        }
    }

    wal.shutdown().unwrap();
}

#[test]
fn pinned_reader_survives_segment_recycle_std() {
    let dir = tempdir().unwrap();
    pinned_reader_survives_segment_recycle(StdFileManager::default(), dir.path());
}

#[test]
fn pinned_reader_survives_segment_recycle_memory() {
    pinned_reader_survives_segment_recycle(MemoryFileManager::default(), "/");
}

/// Sustained concurrent writers, readers, and background checkpoints must not
/// deadlock and must not leak reader leases. Every successful position read
/// must return the exact bytes originally written; reads of positions whose
/// segment generation has been reclaimed must fail with `NotFound`.
fn concurrent_readers_writers_checkpoints<M, P>(manager: M, path: P)
where
    M: FileManager,
    P: AsRef<Path> + Send + 'static,
{
    const WRITER_THREADS: usize = 3;
    const READER_THREADS: usize = 3;
    const ITERATIONS: usize = 120;

    let checkpointer = LoggingCheckpointer::default();
    let wal = Configuration::default_with_manager(path, manager)
        .preallocate_bytes(4096)
        .checkpoint_after_bytes(128)
        .buffer_bytes(1024)
        .open(checkpointer)
        .unwrap();

    let published: Arc<Mutex<Vec<(LogPosition, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));
    let mut threads = Vec::new();

    for _ in 0..WRITER_THREADS {
        let wal = wal.clone();
        let published = published.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = fastrand::Rng::new();
            for _ in 0..ITERATIONS {
                let len = rng.usize(1..=200);
                let payload: Vec<u8> = repeat_with(|| rng.u8(..)).take(len).collect();
                let mut writer = wal.begin_entry().unwrap();
                let record = writer.write_chunk(&payload).unwrap();
                writer.commit().unwrap();
                published.lock().push((record.position, payload));
            }
        }));
    }

    for _ in 0..READER_THREADS {
        let wal = wal.clone();
        let published = published.clone();
        threads.push(std::thread::spawn(move || {
            let mut rng = fastrand::Rng::new();
            for _ in 0..ITERATIONS {
                let sample = {
                    let positions = published.lock();
                    if positions.is_empty() {
                        drop(positions);
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    positions[rng.usize(..positions.len())].clone()
                };
                match wal.read_at(sample.0) {
                    Ok(mut reader) => {
                        let mut buffer = Vec::new();
                        reader.read_to_end(&mut buffer).unwrap();
                        assert!(reader.crc_is_valid().unwrap());
                        assert_eq!(
                            buffer, sample.1,
                            "a validated read returned bytes that did not belong to the \
                             requested position"
                        );
                    }
                    Err(err) => {
                        assert_eq!(
                            err.kind(),
                            ErrorKind::NotFound,
                            "unexpected error kind while reading a published position: {err:?}"
                        );
                    }
                }
            }
        }));
    }

    for thread in threads {
        thread.join().unwrap();
    }

    // All reader threads have exited: no segment may retain a live lease.
    let files = wal.data.files.lock();
    for (file_id, file) in files.all.iter() {
        assert_eq!(
            file.reader_count_for_test(),
            0,
            "segment wal-{file_id} accumulated an unreleased reader lease"
        );
    }
    drop(files);

    // Drains the checkpoint queue and joins the checkpoint thread; this would
    // hang if the protocol deadlocked.
    wal.shutdown().unwrap();
}

#[test]
fn concurrent_readers_writers_checkpoints_std() {
    let dir = tempdir().unwrap();
    concurrent_readers_writers_checkpoints(StdFileManager::default(), dir.path().to_path_buf());
}

#[test]
fn concurrent_readers_writers_checkpoints_memory() {
    concurrent_readers_writers_checkpoints(MemoryFileManager::default(), "/");
}
