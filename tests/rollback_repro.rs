use std::{
    collections::BTreeMap,
    io::Read,
    path::Path,
    sync::{Arc, Mutex},
};

use file_manager::{fs::StdFileManager, memory::MemoryFileManager, FileManager};
use okaywal::{
    Configuration, Entry, EntryId, LogManager, RecoveredSegment, Recovery, SegmentReader,
    WriteAheadLog,
};

#[derive(Debug, Default, Clone)]
struct Collect {
    // Every entry id observed during recovery, including entries whose chunks
    // turn out to be aborted. A correct WAL must only present entries that were
    // actually committed.
    recovered_ids: Arc<Mutex<Vec<EntryId>>>,
    entries: Arc<Mutex<BTreeMap<EntryId, Vec<Vec<u8>>>>>,
}

impl<M> LogManager<M> for Collect
where
    M: FileManager,
{
    fn should_recover_segment(&mut self, _segment: &RecoveredSegment) -> std::io::Result<Recovery> {
        Ok(Recovery::Recover)
    }

    fn recover(&mut self, entry: &mut Entry<'_, M::File>) -> std::io::Result<()> {
        self.recovered_ids.lock().unwrap().push(entry.id());
        if let Some(chunks) = entry.read_all_chunks()? {
            self.entries.lock().unwrap().insert(entry.id(), chunks);
        }
        Ok(())
    }

    fn checkpoint_to(
        &mut self,
        _last_checkpointed_id: EntryId,
        _entries: &mut SegmentReader<M::File>,
        _wal: &WriteAheadLog<M>,
    ) -> std::io::Result<()> {
        Ok(())
    }
}

// Runs a scenario in which a large uncommitted entry (whose bytes are forced
// out to disk by the tiny write buffer) is rolled back, followed by more
// committed entries. `rollback_payload` is the data written into the rolled
// back entry. Everything committed before and after the rollback must survive
// reopening the log, and nothing from the rolled-back entry may appear.
fn run_scenario(manager: StdFileManager, path: &Path, rollback_payload: &[u8]) {
    let config = Configuration::default_with_manager(path, manager)
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(1 << 30);

    let checkpointer = Collect::default();
    let wal = config.clone().open(checkpointer.clone()).unwrap();

    // 1. Commit a few entries first.
    let mut committed = Vec::new();
    for i in 0u32..3 {
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![i as u8; 128];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        committed.push((id, record, data));
    }

    // 2. Begin an entry, force its uncommitted bytes to be flushed, then roll
    //    it back.
    let rolled_back_id = {
        let mut entry = wal.begin_entry().unwrap();
        let id = entry.id();
        entry.write_chunk(rollback_payload).unwrap();
        entry.rollback().unwrap();
        id
    };

    // 3. Commit more entries after the rollback. These only overwrite the
    //    first part of the stale tail; without truncation the rest remains on
    //    disk to corrupt recovery.
    for i in 10u32..14 {
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![i as u8; 128];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        committed.push((id, record, data));
    }

    // Runtime: every committed entry must be readable at its recorded
    // position with identical contents.
    for (id, record, data) in &committed {
        let mut reader = wal.read_at(record.position).unwrap();
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).unwrap();
        assert!(reader.crc_is_valid().unwrap());
        assert_eq!(&buf, data, "runtime mismatch at {id:?}");
    }

    // Entry ids must be strictly increasing; the rolled-back id is skipped.
    let ids: Vec<EntryId> = committed.iter().map(|(id, _, _)| *id).collect();
    assert!(ids.windows(2).all(|w| w[0] < w[1]));
    assert!(!ids.contains(&rolled_back_id));

    wal.shutdown().unwrap();

    // 4. Reopen and verify recovery.
    let checkpointer2 = Collect::default();
    let wal = config.clone().open(checkpointer2.clone()).unwrap();
    let recovered_ids = checkpointer2.recovered_ids.lock().unwrap();
    assert_eq!(
        *recovered_ids, ids,
        "recovery presented entries that were never committed"
    );
    let recovered = checkpointer2.entries.lock().unwrap();
    for (id, _, data) in &committed {
        assert_eq!(&recovered[id][0], data, "recovered data mismatch {id:?}");
    }
    drop(recovered);
    drop(recovered_ids);

    // 5. A new entry after recovery must not reuse any previously allocated
    //    id, including the rolled-back entry's id.
    let mut entry = wal.begin_entry().unwrap();
    let new_id = entry.id();
    assert!(
        new_id > *ids.last().unwrap(),
        "entry id {new_id:?} reused after recovery"
    );
    assert_ne!(new_id, rolled_back_id);
    let data = vec![99u8; 64];
    entry.write_chunk(&data).unwrap();
    entry.commit().unwrap();
    wal.shutdown().unwrap();

    // 6. Reopen once more to verify the post-recovery entry persists too.
    let checkpointer3 = Collect::default();
    let _wal = config.open(checkpointer3.clone()).unwrap();
    let recovered3 = checkpointer3.entries.lock().unwrap();
    assert_eq!(recovered3[&new_id][0], data);
    assert_eq!(recovered3.len(), committed.len() + 1);
}

#[test]
fn rollback_with_fake_entry_headers_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    // Every byte looks like a NEW_ENTRY marker with a valid little-endian
    // entry id. Without truncation recovery walks thousands of phantom entries
    // out of the stale tail and adopts a garbage last-entry id, which causes
    // subsequent entry ids to collide with ids already handed out.
    run_scenario(StdFileManager::default(), dir.path(), &vec![1u8; 8192]);
}

#[test]
fn entry_ids_are_not_reused_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let config = Configuration::default_with_manager(dir.path(), StdFileManager::default())
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(1 << 30);

    let checkpointer = Collect::default();
    let wal = config.clone().open(checkpointer.clone()).unwrap();

    // Commit an entry, then roll back a marker-laden entry whose bytes are
    // flushed to disk, then commit again.
    let mut allocated = Vec::new();
    {
        let mut entry = wal.begin_entry().unwrap();
        allocated.push(entry.id());
        entry.write_chunk(b"first").unwrap();
        entry.commit().unwrap();
    }
    {
        let mut entry = wal.begin_entry().unwrap();
        allocated.push(entry.id());
        entry.write_chunk(&vec![1u8; 4096]).unwrap();
        entry.rollback().unwrap();
    }
    {
        let mut entry = wal.begin_entry().unwrap();
        allocated.push(entry.id());
        entry.write_chunk(b"third").unwrap();
        entry.commit().unwrap();
    }

    wal.shutdown().unwrap();

    // Reopen. Every id handed out in the next session must be strictly greater
    // than every id allocated in the previous session, including rolled-back
    // ones. With the stale tail on disk, recovery adopted a phantom id as the
    // high-water mark and the allocator could hand out an id that had already
    // been confirmed.
    let checkpointer2 = Collect::default();
    let wal = config.open(checkpointer2).unwrap();
    for _ in 0..5 {
        let id = wal.begin_entry().unwrap().id();
        assert!(
            allocated.iter().all(|old| id > *old),
            "reused or regressed entry id: {id:?} (previous: {allocated:?})"
        );
        allocated.push(id);
    }

    // All ids ever allocated must be unique.
    let mut unique = allocated.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        allocated.len(),
        "duplicate entry ids allocated"
    );
    wal.shutdown().unwrap();
}

#[test]
fn rollback_with_random_payloads_survives_reopen() {
    // Random data can contain both NEW_ENTRY markers and invalid markers.
    let mut rng = fastrand::Rng::new();
    for iteration in 0u64..20 {
        rng.seed(iteration.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let dir = tempfile::tempdir().unwrap();
        // Mix in marker bytes so every iteration exercises phantom headers.
        let payload: Vec<u8> = (0..8192)
            .map(|_| if rng.bool() { 1 } else { rng.u8(..) })
            .collect();
        run_scenario(StdFileManager::default(), dir.path(), &payload);
    }
}

// Exercises repeated rollback/commit cycles across reopens, ensuring the
// physical truncation keeps the file consistent and ids are never reused.
#[test]
fn repeated_rollbacks_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let config = Configuration::default_with_manager(dir.path(), StdFileManager::default())
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(1 << 30);

    let mut expected: BTreeMap<EntryId, Vec<u8>> = BTreeMap::new();
    let mut rolled_back = Vec::new();

    for round in 0..5 {
        let checkpointer = Collect::default();
        let wal = config.clone().open(checkpointer.clone()).unwrap();

        // Roll back an entry with marker-like content.
        let mut entry = wal.begin_entry().unwrap();
        rolled_back.push(entry.id());
        entry.write_chunk(&vec![1u8; 4096]).unwrap();
        entry.rollback().unwrap();

        // Commit an entry.
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![u8::try_from(round).unwrap(); 256];
        entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        expected.insert(id, data);

        wal.shutdown().unwrap();

        let checkpointer = Collect::default();
        let _wal = config.clone().open(checkpointer.clone()).unwrap();
        let recovered = checkpointer.entries.lock().unwrap();
        assert_eq!(
            recovered.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>(),
            "round {round}: recovered entry ids mismatch"
        );
        for (id, data) in &expected {
            assert_eq!(&recovered[id][0], data, "round {round}: data mismatch");
        }
        for id in &rolled_back {
            assert!(
                !recovered.contains_key(id),
                "rolled-back id {id:?} recovered"
            );
        }
    }
}

// Drives enough writes to force segment rotation while interleaving rollbacks
// whose data is flushed to disk. After reopening, entry id allocation must
// continue strictly past every id ever handed out, even though the highest id
// may belong to an entry that was rolled back and only survives in a segment
// file's label.
#[test]
fn no_id_reuse_after_rotation_and_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let config = Configuration::default_with_manager(dir.path(), StdFileManager::default())
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(300);

    let wal = config.clone().open(Collect::default()).unwrap();
    let mut allocated = Vec::new();
    for round in 0u32..8 {
        let mut entry = wal.begin_entry().unwrap();
        allocated.push(entry.id());
        entry.write_chunk(&[round as u8; 64]).unwrap();
        entry.commit().unwrap();

        if round % 2 == 1 {
            let mut entry = wal.begin_entry().unwrap();
            allocated.push(entry.id());
            entry.write_chunk(&vec![1u8; 256]).unwrap();
            entry.rollback().unwrap();
        }
    }
    let max_before = allocated.iter().map(|entry_id| entry_id.0).max().unwrap();
    wal.shutdown().unwrap();

    let wal = config.open(Collect::default()).unwrap();
    for _ in 0..5 {
        let id = wal.begin_entry().unwrap().id();
        assert!(
            id.0 > max_before,
            "entry id {id:?} reused after rotation (previous max {max_before})"
        );
        allocated.push(id);
    }

    let mut unique: Vec<u64> = allocated.iter().map(|entry_id| entry_id.0).collect();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), allocated.len(), "duplicate entry ids");
    wal.shutdown().unwrap();
}

// The same core correctness property must hold against the in-memory file
// manager, whose truncation semantics differ from the std filesystem.
#[test]
fn rollback_survives_reopen_with_memory_manager() {
    let config = Configuration::default_with_manager("/", MemoryFileManager::default())
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(1 << 30);

    let checkpointer = Collect::default();
    let wal = config.clone().open(checkpointer.clone()).unwrap();

    let mut committed = Vec::new();
    for i in 0u32..3 {
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![i as u8; 128];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        committed.push((id, record, data));
    }

    let rolled_back_id = {
        let mut entry = wal.begin_entry().unwrap();
        let id = entry.id();
        entry.write_chunk(&vec![1u8; 8192]).unwrap();
        entry.rollback().unwrap();
        id
    };

    for i in 10u32..14 {
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![i as u8; 128];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        committed.push((id, record, data));
    }

    for (id, record, data) in &committed {
        let mut reader = wal.read_at(record.position).unwrap();
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).unwrap();
        assert!(reader.crc_is_valid().unwrap());
        assert_eq!(&buf, data, "runtime mismatch at {id:?}");
    }

    wal.shutdown().unwrap();

    let checkpointer2 = Collect::default();
    let wal = config.open(checkpointer2.clone()).unwrap();
    let expected_ids: Vec<EntryId> = committed.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(
        *checkpointer2.recovered_ids.lock().unwrap(),
        expected_ids,
        "phantom rolled-back entries recovered with memory manager"
    );
    let next = wal.begin_entry().unwrap().id();
    assert!(next.0 > expected_ids.last().unwrap().0);
    assert_ne!(next, rolled_back_id);
    wal.shutdown().unwrap();
}

// Aggressively forces segment recycling (checkpointing) while interleaving
// flushed rollbacks. Recycled segments keep their preallocated space but must
// never expose stale bytes from a prior incarnation, and rolled-back entries
// must never resurface across repeated reopens.
#[test]
fn rollback_survives_aggressive_recycling() {
    let dir = tempfile::tempdir().unwrap();
    let config = Configuration::default_with_manager(dir.path(), StdFileManager::default())
        .checkpoint_after_bytes(4096)
        .buffer_bytes(1024);

    let mut all_committed: BTreeMap<EntryId, Vec<u8>> = BTreeMap::new();
    let mut next_val: u8 = 1;

    for cycle in 0..6 {
        let wal = config.clone().open(Collect::default()).unwrap();
        let mut session = Vec::new();
        for _ in 0..20 {
            if next_val % 3 == 0 {
                let mut entry = wal.begin_entry().unwrap();
                entry.write_chunk(&vec![1u8; 3000]).unwrap();
                entry.rollback().unwrap();
            }
            let mut entry = wal.begin_entry().unwrap();
            let data = vec![next_val; 100];
            entry.write_chunk(&data).unwrap();
            let id = entry.commit().unwrap();
            all_committed.insert(id, data.clone());
            session.push((id, data));
            next_val = next_val.wrapping_add(1).max(1);
        }
        wal.shutdown().unwrap();

        let checkpointer = Collect::default();
        let _wal = config.clone().open(checkpointer.clone()).unwrap();
        let recovered = checkpointer.entries.lock().unwrap();

        // Every recovered id must correspond to a genuinely committed entry;
        // a rolled-back or stale-recycled id must never appear.
        for id in recovered.keys() {
            assert!(
                all_committed.contains_key(id),
                "cycle {cycle}: phantom entry {id:?} recovered"
            );
        }
        // Any committed entry that is still resident in the WAL must match.
        for (id, data) in &session {
            if let Some(stored) = recovered.get(id) {
                assert_eq!(&stored[0], data, "cycle {cycle}: data mismatch {id:?}");
            }
        }
    }
}

// Directly verifies the headline guarantee: after a rollback and further
// commits, every committed entry is readable at its recorded position with
// identical content both while the log is running and after it is reopened.
#[test]
fn positions_and_contents_match_at_runtime_and_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let config = Configuration::default_with_manager(dir.path(), StdFileManager::default())
        .buffer_bytes(1024)
        .preallocate_bytes(1 << 20)
        .checkpoint_after_bytes(1 << 30);

    let wal = config.clone().open(Collect::default()).unwrap();

    let mut saved = Vec::new();
    for i in 0u32..4 {
        let mut entry = wal.begin_entry().unwrap();
        let value = u8::try_from(i.wrapping_mul(37).wrapping_add(1) & 0xff).unwrap();
        let data = vec![value; 200];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        saved.push((id, record.position, record.length, data));
    }

    // A large rolled-back entry whose bytes are forced to disk.
    {
        let mut entry = wal.begin_entry().unwrap();
        entry.write_chunk(&vec![1u8; 8192]).unwrap();
        entry.rollback().unwrap();
    }

    for i in 100u32..104 {
        let mut entry = wal.begin_entry().unwrap();
        let data = vec![u8::try_from(i & 0xff).unwrap(); 200];
        let record = entry.write_chunk(&data).unwrap();
        let id = entry.commit().unwrap();
        saved.push((id, record.position, record.length, data));
    }

    // Runtime reads must match.
    for (id, position, length, data) in &saved {
        let mut reader = wal.read_at(*position).unwrap();
        assert_eq!(reader.chunk_length(), *length);
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).unwrap();
        assert!(reader.crc_is_valid().unwrap());
        assert_eq!(&buf, data, "runtime content mismatch {id:?}");
    }

    wal.shutdown().unwrap();

    // Reopen and read the exact same positions again.
    let wal = config.open(Collect::default()).unwrap();
    for (id, position, length, data) in &saved {
        let mut reader = wal.read_at(*position).unwrap();
        assert_eq!(reader.chunk_length(), *length);
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).unwrap();
        assert!(reader.crc_is_valid().unwrap());
        assert_eq!(&buf, data, "recovered content mismatch {id:?}");
    }
    wal.shutdown().unwrap();
}
