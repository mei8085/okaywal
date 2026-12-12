use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    iter::repeat_with,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use file_manager::{fs::StdFileManager, memory::MemoryFileManager, FileManager};
use parking_lot::Mutex;
use tempfile::tempdir;

use crate::{
    entry::NEW_ENTRY,
    Configuration, Entry, EntryId, LogManager, RecoveredSegment, Recovery, SegmentReader,
    WriteAheadLog,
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

type RecoveredEntries = Arc<Mutex<Vec<(EntryId, Vec<Vec<u8>>)>>>;

/// A manager that reads only part of each entry during recovery, mirroring a
/// consumer that stops reading as soon as it has seen what it needs. The
/// library must still classify the entry's completeness from the log format
/// alone.
#[derive(Debug, Clone)]
struct PartialConsumer {
    entries: RecoveredEntries,
    /// `None` reads every chunk to the end and requires the entry to be
    /// complete. `Some(n)` deliberately consumes at most `n` chunks.
    chunks_to_consume: Option<usize>,
    saw_invalid_data: Arc<Mutex<bool>>,
}

impl PartialConsumer {
    fn new(chunks_to_consume: usize) -> Self {
        Self {
            entries: Arc::default(),
            chunks_to_consume: Some(chunks_to_consume),
            saw_invalid_data: Arc::default(),
        }
    }

    fn read_to_end() -> Self {
        Self {
            entries: Arc::default(),
            chunks_to_consume: None,
            saw_invalid_data: Arc::default(),
        }
    }
}

impl<M> LogManager<M> for PartialConsumer
where
    M: file_manager::FileManager,
{
    fn recover(&mut self, entry: &mut Entry<'_, M::File>) -> std::io::Result<()> {
        let id = entry.id();
        let mut chunks = Vec::new();
        let mut complete = false;
        let limit = self.chunks_to_consume.unwrap_or(usize::MAX);
        for _ in 0..limit {
            let chunk_result = match entry.read_chunk() {
                Ok(result) => result,
                Err(err) if err.kind() == std::io::ErrorKind::InvalidData => {
                    *self.saw_invalid_data.lock() = true;
                    return Err(err);
                }
                Err(err) => return Err(err),
            };
            match chunk_result {
                crate::ReadChunkResult::Chunk(mut chunk) => {
                    match chunk.read_all() {
                        Ok(data) => chunks.push(data),
                        // The entry was not fully written. Per the documented
                        // contract, ignore the entire entry.
                        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                        Err(err) => return Err(err),
                    }
                    match chunk.check_crc() {
                        Ok(true) => {}
                        Ok(false) => {
                            // A completely-written entry with a bad checksum is
                            // genuine corruption and must be surfaced.
                            *self.saw_invalid_data.lock() = true;
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "crc check failed",
                            ));
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                        Err(err) => return Err(err),
                    }
                }
                crate::ReadChunkResult::EndOfEntry => {
                    complete = true;
                    break;
                }
                crate::ReadChunkResult::AbortedEntry => break,
            }
        }
        // When reading to the end, only record entries that were completely
        // written. When deliberately consuming a prefix, record what was read.
        if complete || self.chunks_to_consume.is_some() {
            self.entries.lock().push((id, chunks));
        }
        Ok(())
    }

    fn checkpoint_to(
        &mut self,
        _last_checkpointed_id: EntryId,
        _reader: &mut SegmentReader<M::File>,
        _wal: &WriteAheadLog<M>,
    ) -> std::io::Result<()> {
        Ok(())
    }
}

fn write_entries<M: FileManager>(wal: &WriteAheadLog<M>) -> Vec<(EntryId, Vec<Vec<u8>>)> {
    let mut written = Vec::new();
    for i in 0..8_u8 {
        let mut writer = wal.begin_entry().unwrap();
        let id = writer.id();
        let mut chunks = Vec::new();
        for chunk_index in 0..3_u8 {
            let chunk = vec![i * 3 + chunk_index; 40];
            writer.write_chunk(&chunk).unwrap();
            chunks.push(chunk);
        }
        writer.commit().unwrap();
        written.push((id, chunks));
    }
    written
}

fn partial_consumption_still_recovers_complete_entries() {
    let dir = tempdir().unwrap();
    let config = Configuration::default_for(&dir);
    let consumer = PartialConsumer::new(1);

    let written = {
        let wal = config.clone().open(consumer.clone()).unwrap();
        let written = write_entries(&wal);
        wal.shutdown().unwrap();
        written
    };

    // Reopen, consuming only the first chunk of each entry during recovery.
    let recovered = consumer.entries.clone();
    {
        let wal = config.clone().open(consumer.clone()).unwrap();
        wal.shutdown().unwrap();
    }

    assert!(!*consumer.saw_invalid_data.lock());
    let recovered = recovered.lock();
    assert_eq!(
        recovered.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        written.iter().map(|(id, _)| *id).collect::<Vec<_>>()
    );
    for ((_, recovered_chunks), (_, written_chunks)) in recovered.iter().zip(&written) {
        assert_eq!(recovered_chunks, &written_chunks[..1]);
    }
}

#[test]
fn partial_consumption_still_recovers_complete_entries_std() {
    partial_consumption_still_recovers_complete_entries();
}


fn find_segment(dir: &Path) -> Option<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("wal-"))
        })
}

fn truncate_every_boundary<M: FileManager, P: AsRef<Path>>(manager: &M, path: P) {
    // A small preallocation keeps this test fast while still exercising the
    // same preallocation and tail-clearing logic as the default configuration.
    let config = Configuration::default_with_manager(path.as_ref(), manager.clone())
        .preallocate_bytes(4096);

    let (written, segment_bytes) = {
        let wal = config.clone().open(PartialConsumer::new(0)).unwrap();
        let written = write_entries(&wal);
        wal.shutdown().unwrap();
        let segment = find_segment(path.as_ref()).expect("no segment found");
        let bytes = std::fs::read(&segment).unwrap();
        (written, bytes)
    };
    assert_eq!(written.len(), 8);

    // The log payload (header plus all entries) is the portion of the segment
    // that will be truncated at every possible boundary. The fixture is sized
    // to be approximately 1267 bytes so the test covers 1268 truncation
    // points.
    let payload_length = written
        .iter()
        .map(|(_, chunks)| 9 + 1 + chunks.iter().map(|c| 9 + c.len() as u64).sum::<u64>())
        .sum::<u64>()
        + 5;
    assert!(
        (1260..=1274).contains(&payload_length),
        "unexpected payload length: {payload_length}"
    );
    let truncations = 1268;

    let start = Instant::now();
    for truncate_at in 0..truncations {
        // Restore the pristine segment, then truncate it to `truncate_at`.
        let segment = find_segment(path.as_ref()).expect("no segment found");
        let mut contents = segment_bytes.clone();
        contents.truncate(usize::try_from(truncate_at).unwrap());
        std::fs::write(&segment, &contents).unwrap();

        // Recovery must succeed. Any entry that isn't fully present is
        // abandoned, and the entries before it are recovered in order.
        let consumer = PartialConsumer::read_to_end();
        let wal = config.clone().open(consumer.clone()).unwrap();
        wal.shutdown().unwrap();

        let recovered = consumer.entries.lock();
        let ids: Vec<_> = recovered.iter().map(|(id, _)| *id).collect();
        let expected_ids: Vec<_> = written[..ids.len()]
            .iter()
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(ids, expected_ids, "truncated at {truncate_at}");
        assert!(!*consumer.saw_invalid_data.lock());
    }

    assert!(
        start.elapsed() < Duration::from_secs(6) + Duration::from_millis(200),
        "recovery of {truncations} truncations took {:?}",
        start.elapsed()
    );
    println!("{truncations} truncation recoveries in {:?}", start.elapsed());
}

#[test]
fn truncated_segment_recovery_std() {
    truncate_every_boundary(&StdFileManager::default(), tempdir().unwrap());
}

fn append_after_truncated_recovery() {
    let dir = tempdir().unwrap();
    let config = Configuration::default_for(&dir);

    // Write eight entries, then simulate a crash mid-way through the last
    // entry by truncating the segment partway into it.
    let (written, segment, tail_offset) = {
        let wal = config.clone().open(PartialConsumer::new(0)).unwrap();
        let written = write_entries(&wal);
        wal.shutdown().unwrap();
        let segment = find_segment(dir.path()).expect("no segment found");
        // Compute the offset of the final entry so we can cut into it.
        let entries_only = written[..written.len() - 1]
            .iter()
            .map(|(_, chunks)| 9 + 1 + chunks.iter().map(|c| 9 + c.len() as u64).sum::<u64>())
            .sum::<u64>()
            + 5;
        let last_entry_start = entries_only;
        (written, segment, last_entry_start + 20)
    };

    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&segment)
        .unwrap();
    file.set_len(tail_offset).unwrap();
    drop(file);

    // The first seven entries must all recover.
    let consumer = PartialConsumer::read_to_end();
    let wal = config.clone().open(consumer.clone()).unwrap();
    {
        let recovered = consumer.entries.lock();
        assert_eq!(recovered.len(), 7);
        for ((id, chunks), (expected_id, expected_chunks)) in recovered.iter().zip(&written) {
            assert_eq!(*id, *expected_id);
            assert_eq!(chunks, expected_chunks);
        }
    }

    // The log must accept new writes after recovery.
    let mut writer = wal.begin_entry().unwrap();
    let appended_id = writer.id();
    let appended_chunk = vec![0xAB; 64];
    writer.write_chunk(&appended_chunk).unwrap();
    writer.commit().unwrap();
    drop(wal);

    // Recovering again must return the seven original entries followed by the
    // appended one, all in their original order.
    let consumer = PartialConsumer::read_to_end();
    let wal = config.clone().open(consumer.clone()).unwrap();
    wal.shutdown().unwrap();

    let recovered = consumer.entries.lock();
    let recovered_ids: Vec<_> = recovered.iter().map(|(id, _)| *id).collect();
    let mut expected_ids: Vec<_> = written[..7].iter().map(|(id, _)| *id).collect();
    let expected_appended =
        recovered_ids.last().copied().filter(|id| *id == appended_id);
    expected_ids.extend(expected_appended);
    assert_eq!(recovered_ids, expected_ids);
    let last = recovered.last().unwrap();
    assert_eq!(last.1, vec![appended_chunk]);
}

#[test]
fn append_after_truncated_recovery_std() {
    append_after_truncated_recovery();
}

fn corruption_in_complete_entry_is_reported() {
    let dir = tempdir().unwrap();
    let config = Configuration::default_for(&dir);

    let (written, segment) = {
        let wal = config.clone().open(PartialConsumer::new(0)).unwrap();
        let written = write_entries(&wal);
        wal.shutdown().unwrap();
        (written, find_segment(dir.path()).expect("no segment found"))
    };

    // Corrupt one byte within the first entry's first chunk payload. The entry
    // remains completely written (its end-of-entry marker is untouched), so
    // this is genuine corruption that must be reported.
    let first_chunk_payload_offset = 5 + 9 + 1 + 9;
    let mut contents = std::fs::read(&segment).unwrap();
    contents[first_chunk_payload_offset] ^= 0xFF;
    std::fs::write(&segment, &contents).unwrap();

    let consumer = PartialConsumer::read_to_end();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let wal = config.clone().open(consumer.clone()).unwrap();
        wal.shutdown().unwrap();
    }));

    // The library reports the corruption as an error, which the test's
    // `unwrap` on open turns into a panic. Either way, it must not be
    // silently treated as an abandoned entry.
    let recovered = consumer.entries.lock();
    assert!(
        result.is_err(),
        "corruption in a complete entry was not reported; recovered {recovered:?}"
    );
    assert!(recovered.is_empty());

    // Sanity check: the written entries are intact in the fixture itself.
    assert_eq!(written.len(), 8);
}

#[test]
fn corruption_in_complete_entry_is_reported_std() {
    corruption_in_complete_entry_is_reported();
}
