use std::{
    io::{self, BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write},
    sync::Arc,
    time::Instant,
};

use file_manager::{fs::StdFile, FileManager, OpenOptions, PathId};
use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::{
    buffered::Buffered,
    entry::{EntryId, CHUNK, END_OF_ENTRY, NEW_ENTRY},
    to_io_result::ToIoResult,
    Configuration, LogPosition,
};

#[derive(Debug)]
pub struct LogFile<F>
where
    F: file_manager::File,
{
    data: Arc<LogFileData<F>>,
}

impl<F> LogFile<F>
where
    F: file_manager::File,
{
    pub fn write(
        id: u64,
        path: PathId,
        validated_length: u64,
        last_entry_id: Option<EntryId>,
        config: &Configuration<F::Manager>,
    ) -> io::Result<Self> {
        let writer = LogFileWriter::new(id, path, validated_length, last_entry_id, config)?;
        let created_at = if last_entry_id.is_some() {
            None
        } else {
            Some(Instant::now())
        };
        Ok(Self {
            data: Arc::new(LogFileData {
                writer: Mutex::new(writer),
                sync: Condvar::new(),
                created_at,
            }),
        })
    }

    pub fn created_at(&self) -> Option<Instant> {
        self.data.created_at
    }

    pub fn lock(&self) -> MutexGuard<'_, LogFileWriter<F>> {
        self.data.writer.lock()
    }

    pub fn rename(&self, new_id: u64, new_name: &str) -> io::Result<()> {
        let mut writer = self.data.writer.lock();
        writer.id = new_id;
        writer.rename(new_name)
    }

    pub fn synchronize(&self, target_synced_bytes: u64) -> io::Result<()> {
        // Flush the buffer to disk.
        let data = self.lock();
        self.synchronize_locked(data, target_synced_bytes)
            .map(|_| ())
    }

    pub fn synchronize_locked<'a>(
        &'a self,
        mut data: MutexGuard<'a, LogFileWriter<F>>,
        target_synced_bytes: u64,
    ) -> io::Result<MutexGuard<'a, LogFileWriter<F>>> {
        loop {
            if data.synchronized_through >= target_synced_bytes {
                // While we were waiting for the lock, another thread synced our
                // data for us.
                break;
            } else if data.is_syncing {
                // Another thread is currently synchronizing this file.
                self.data.sync.wait(&mut data);
            } else {
                // Become the sync thread for this file.
                data.is_syncing = true;

                // Check if we need to flush the buffer before calling fsync.
                // It's possible that the currently buffered data doesn't need
                // to be flushed.
                if data.buffer_position() < target_synced_bytes {
                    data.file.flush()?;
                }
                let synchronized_length = data.buffer_position();

                // Get a duplicate handle we can use to call sync_data with while the
                // mutex isn't locked.
                let file_to_sync = data.file.inner().try_clone()?;
                drop(data);

                file_to_sync.sync_data()?;

                data = self.lock();
                data.is_syncing = false;
                data.synchronized_through = synchronized_length;
                self.data.sync.notify_all();
                break;
            }
        }

        Ok(data)
    }
}
impl<F> Clone for LogFile<F>
where
    F: file_manager::File,
{
    fn clone(&self) -> Self {
        Self {
            data: self.data.clone(),
        }
    }
}

#[derive(Debug)]
struct LogFileData<F>
where
    F: file_manager::File,
{
    writer: Mutex<LogFileWriter<F>>,
    created_at: Option<Instant>,
    sync: Condvar,
}

#[derive(Debug)]
pub struct LogFileWriter<F>
where
    F: file_manager::File,
{
    id: u64,
    path: PathId,
    file: Buffered<F>,
    last_entry_id: Option<EntryId>,
    version_info: Arc<Vec<u8>>,
    synchronized_through: u64,
    is_syncing: bool,
    manager: F::Manager,
}

impl<F> LogFileWriter<F>
where
    F: file_manager::File,
{
    fn new(
        id: u64,
        path: PathId,
        validated_length: u64,
        last_entry_id: Option<EntryId>,
        config: &Configuration<F::Manager>,
    ) -> io::Result<Self> {
        println!("New {}", path.display());
        let mut file = config.file_manager.open(
            &path,
            OpenOptions::new().create(true).write(true).read(true),
        )?;

        // Truncate or extend the file to the next multiple of the preallocation
        // length.
        let preallocate_bytes = u64::from(config.preallocate_bytes);
        let padded_length = ((validated_length + preallocate_bytes - 1) / preallocate_bytes).max(1)
            * preallocate_bytes;
        let length = file.seek(SeekFrom::End(0))?;

        // Ensure the preallocated space exists. Extending a file with `set_len`
        // fills the new region with zeroes implicitly.
        if length < padded_length {
            file.set_len(padded_length)?;
        }

        // Anything after the last validated byte is not part of the log: it is
        // either an entry that was only partially written when the file was
        // interrupted, or stale data left over from a previous use of this
        // segment. Neither may be mistaken for a recoverable entry. Ensure the
        // first byte after the validated region is not a record tag so that
        // recovery stops there.
        if validated_length > 0 {
            // The file has at least been extended to its original length, so
            // a byte at `validated_length` always exists (extending the file
            // by one byte if it ended exactly at the validated length).
            file.seek(SeekFrom::Start(validated_length))?;
            file.write_all(&[0])?;
        }

        // Position the writer to write after the last validated byte.
        file.seek(SeekFrom::Start(validated_length))?;
        let mut file = Buffered::with_capacity(file, config.buffer_bytes)?;

        if validated_length == 0 {
            Self::write_header(&mut file, &config.version_info)?;
            file.flush()?;
        }

        Ok(Self {
            id,
            path,
            file,
            last_entry_id,
            version_info: config.version_info.clone(),
            synchronized_through: validated_length,
            is_syncing: false,
            manager: config.file_manager.clone(),
        })
    }

    fn write_header(file: &mut Buffered<F>, version_info: &[u8]) -> io::Result<()> {
        file.write_all(b"okw\0")?;
        let version_size = u8::try_from(version_info.len()).to_io()?;
        file.write_all(&[version_size])?;
        file.write_all(version_info)?;
        Ok(())
    }

    pub fn path(&self) -> &PathId {
        &self.path
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn position(&self) -> u64 {
        self.file.position()
    }

    pub fn buffer_position(&self) -> u64 {
        self.file.buffer_position()
    }

    pub fn is_synchronized(&self) -> bool {
        self.file.position() == self.synchronized_through
    }

    pub fn revert_to(&mut self, length: u64) -> io::Result<()> {
        // Reverting doesn't need to change the bits on disk, as long as we
        // gracefully fail when an invalid byte is encountered at the start of
        // an entry.
        self.file.seek(SeekFrom::Start(length))?;
        if self.synchronized_through > length {
            self.synchronized_through = length;
        }
        if length == 0 {
            Self::write_header(&mut self.file, &self.version_info)?;
            self.last_entry_id = None;
        }

        Ok(())
    }

    pub fn rename(&mut self, new_name: &str) -> io::Result<()> {
        let new_path = PathId::from(
            self.path
                .parent()
                .expect("parent path not found")
                .join(new_name),
        );
        self.manager.rename(&self.path, new_path.clone())?;
        self.path = new_path;

        Ok(())
    }

    pub fn last_entry_id(&self) -> Option<EntryId> {
        self.last_entry_id
    }

    pub fn set_last_entry_id(&mut self, last_entry_id: Option<EntryId>) {
        self.last_entry_id = last_entry_id;
    }
}

impl<F> Write for LogFileWriter<F>
where
    F: file_manager::File,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let bytes_written = self.file.write(buf)?;

        Ok(bytes_written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// Reads a log segment, which contains one or more log entries.
#[derive(Debug)]
pub struct SegmentReader<F = StdFile>
where
    F: file_manager::File,
{
    pub(crate) file_id: u64,
    pub(crate) file: BufReader<F>,
    pub(crate) header: RecoveredSegment,
    pub(crate) current_entry_id: Option<EntryId>,
    pub(crate) first_entry_id: Option<EntryId>,
    /// The id of the last entry that was read completely (terminated by an end
    /// of entry marker).
    pub(crate) last_entry_id: Option<EntryId>,
    /// The position after the last byte of the last completely-written entry.
    /// Any data after this position belongs to either storage preallocation or
    /// an entry that was only partially written before the file's end.
    pub(crate) valid_until: u64,
    /// Whether the entry currently being read ended with an end of entry
    /// marker. This tracks the entry's completeness independently of how much
    /// of its contents the [`LogManager`](crate::LogManager) consumed.
    current_entry_complete: bool,
    /// Set once the reader has reached the end of the recoverable portion of
    /// the segment.
    finished: bool,
}

impl<F> SegmentReader<F>
where
    F: file_manager::File,
{
    pub(crate) fn new<M>(path: &PathId, file_id: u64, manager: &M) -> io::Result<Self>
    where
        M: FileManager<File = F>,
    {
        let mut file = manager.open(path, OpenOptions::new().read(true))?;
        file.rewind()?;
        let mut file = BufReader::new(file);
        let mut buffer = Vec::with_capacity(256 + 5);
        buffer.resize(5, 0);
        match file.read_exact(&mut buffer) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                // The file was truncated before its header was fully written.
                // Nothing in this segment is recoverable.
                return Ok(Self::empty(file_id, file));
            }
            Err(err) => return Err(err),
        }

        if &buffer[0..3] != b"okw" {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "segment file did not contain magic code",
            ));
        }

        if buffer[3] != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "segment file was written with a newer version",
            ));
        }

        let version_info_length = buffer[4];
        buffer.resize(usize::from(version_info_length), 0);
        match file.read_exact(&mut buffer) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                // The version information was only partially written, so this
                // segment was never completely created.
                return Ok(Self::empty(file_id, file));
            }
            Err(err) => return Err(err),
        }

        let header = RecoveredSegment {
            version_info: buffer,
        };

        Ok(Self {
            file_id,
            file,
            header,
            current_entry_id: None,
            first_entry_id: None,
            last_entry_id: None,
            valid_until: u64::from(version_info_length) + 5,
            current_entry_complete: false,
            finished: false,
        })
    }

    fn empty(file_id: u64, file: BufReader<F>) -> Self {
        Self {
            file_id,
            file,
            header: RecoveredSegment {
                version_info: Vec::new(),
            },
            current_entry_id: None,
            first_entry_id: None,
            last_entry_id: None,
            // A validated length of 0 causes the caller to rewrite this
            // segment's header and discard any partial data.
            valid_until: 0,
            current_entry_complete: false,
            finished: true,
        }
    }

    fn read_next_entry(&mut self) -> io::Result<bool> {
        if self.finished {
            return Ok(false);
        }

        let mut header_bytes = [0; 9];
        match self.file.read_exact(&mut header_bytes) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                // The file ended before a complete entry header could be read.
                self.finished = true;
                return Ok(false);
            }
            Err(err) => return Err(err),
        }

        if let NEW_ENTRY = header_bytes[0] {
            let read_id = EntryId(u64::from_le_bytes(header_bytes[1..].try_into().unwrap()));
            if read_id.0 >= self.file_id {
                self.current_entry_id = Some(read_id);
                self.current_entry_complete = false;
                if self.first_entry_id.is_none() {
                    self.first_entry_id = self.current_entry_id;
                }

                return Ok(true);
            }
        }

        // Whatever follows the last entry is not another entry, so the
        // recoverable portion of this segment ends here.
        self.finished = true;
        self.current_entry_id = None;
        Ok(false)
    }

    /// Reads an entry from the log. If no more entries are found, None is
    /// returned.
    ///
    /// An entry that was being written when the log was interrupted is
    /// reported as abandoned: reading stops at the first indication that the
    /// entry isn't fully written, and the entry is not returned to the caller.
    /// Entries that were completely written before the abandoned one are
    /// returned normally.
    pub fn read_entry(&mut self) -> io::Result<Option<Entry<'_, F>>> {
        if let Some(id) = self.current_entry_id {
            // Skip the remainder of the current entry, whether or not the
            // caller read it to its end. Its completeness is determined by
            // whether an end of entry marker was encountered, regardless of
            // how much of its contents were consumed by the caller.
            let mut complete = self.current_entry_complete;
            {
                let mut entry = Entry { id, reader: self };
                loop {
                    match entry.read_chunk()? {
                        ReadChunkResult::Chunk(chunk) => {
                            // Skip the chunk's contents. Discard any error: the
                            // next read_chunk call will determine whether the
                            // entry was aborted.
                            drop(chunk.skip_remaining_bytes());
                        }
                        ReadChunkResult::EndOfEntry => {
                            complete = true;
                            break;
                        }
                        ReadChunkResult::AbortedEntry => break,
                    }
                }
            }
            self.current_entry_id = None;
            self.current_entry_complete = false;

            if !complete {
                // This entry was never fully written, so neither it nor
                // anything after it can be recovered.
                self.finished = true;
                return Ok(None);
            }
        }

        if !self.read_next_entry()? {
            // No more entries.
            return Ok(None);
        }

        Ok(Some(Entry {
            id: self
                .current_entry_id
                .expect("read_next_entry populated this"),
            reader: self,
        }))
    }
}

/// A stored entry inside of a [`WriteAheadLog`](crate::WriteAheadLog).
///
/// Each entry is composed of a series of chunks of data that were previously
/// written using [`EntryWriter::write_chunk`](crate::EntryWriter::write_chunk).
#[derive(Debug)]
pub struct Entry<'a, F = StdFile>
where
    F: file_manager::File,
{
    pub(crate) id: EntryId,
    pub(crate) reader: &'a mut SegmentReader<F>,
}

impl<'entry, F> Entry<'entry, F>
where
    F: file_manager::File,
{
    /// The unique id of this entry.
    #[must_use]
    pub const fn id(&self) -> EntryId {
        self.id
    }

    /// The segment that this entry was recovered from.
    #[must_use]
    pub fn segment(&self) -> &RecoveredSegment {
        &self.reader.header
    }

    /// Reads the next chunk of data written in this entry. If another chunk of
    /// data is found in this entry, [`ReadChunkResult::Chunk`] will be
    /// returned. If no other chunks are found, [`ReadChunkResult::EndOfEntry`]
    /// will be returned.
    ///
    /// # Aborted Log Entries
    ///
    /// In the event of recovering from a crash or power outage, it is possible
    /// to receive [`ReadChunkResult::AbortedEntry`]. It is also possible when
    /// reading from a returned [`EntryChunk`] to encounter an unexpected
    /// end-of-file error. When these situations arise, the entire entry that
    /// was being read should be ignored.
    ///
    /// The format chosen for this log format makes some tradeoffs, and one of
    /// the tradeoffs is not knowing the full length of an entry when it is
    /// being written. This allows for very large log entries to be written
    /// without requiring memory for the entire entry.
    pub fn read_chunk<'chunk>(&'chunk mut self) -> io::Result<ReadChunkResult<'chunk, 'entry, F>> {
        if self.reader.current_entry_complete {
            // The end of this entry was already observed, either by this
            // caller or by an earlier call. Don't advance past it.
            return Ok(ReadChunkResult::EndOfEntry);
        }

        // Determine the record tag. The stored length is the preallocated
        // length of the segment (or the file's length if it has grown beyond
        // the preallocation), so trailing zeroes indicate that the file's
        // payload ended, which by definition means the entry was abandoned.
        let tag = match self.reader.file.fill_buf()?.first().copied() {
            Some(tag) => tag,
            None => return Ok(ReadChunkResult::AbortedEntry),
        };
        if tag == 0 {
            return Ok(ReadChunkResult::AbortedEntry);
        }

        match tag {
            CHUNK => {
                let mut header_bytes = [0; 5];
                let offset = self.reader.file.stream_position()?;
                match self.reader.file.read_exact(&mut header_bytes) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                        // The file ended in the middle of a chunk header.
                        return Ok(ReadChunkResult::AbortedEntry);
                    }
                    Err(err) => return Err(err),
                }
                Ok(ReadChunkResult::Chunk(EntryChunk {
                    position: LogPosition {
                        file_id: self.reader.file_id,
                        offset,
                    },
                    entry: self,
                    calculated_crc: 0,
                    stored_crc32: None,
                    finished: false,
                    bytes_remaining: u32::from_le_bytes(
                        header_bytes[1..5].try_into().expect("u32 is 4 bytes"),
                    ),
                }))
            }
            END_OF_ENTRY => {
                self.reader.file.consume(1);
                // Reaching the end of entry marker is the sole determinant of
                // completeness: the entry is fully written no matter how many
                // of its chunks were consumed by the caller.
                self.reader.current_entry_complete = true;
                self.reader.last_entry_id = Some(self.id);
                self.reader.valid_until = self.reader.file.stream_position()?;
                Ok(ReadChunkResult::EndOfEntry)
            }
            _ => Ok(ReadChunkResult::AbortedEntry),
        }
    }

    /// Reads all chunks for this entry.
    ///
    /// If the entry was completely written, the list of chunks of data is
    /// returned. If the entry wasn't completely written, `None` is returned.
    /// If the entry was completely written but a chunk's contents fail
    /// validation, an [`ErrorKind::InvalidData`] error is returned.
    pub fn read_all_chunks(&mut self) -> io::Result<Option<Vec<Vec<u8>>>> {
        let mut chunks = Vec::new();
        let mut crc_failed = false;
        loop {
            let mut chunk = match self.read_chunk()? {
                ReadChunkResult::Chunk(chunk) => chunk,
                ReadChunkResult::EndOfEntry => break,
                ReadChunkResult::AbortedEntry => {
                    // The entry was not completely written. Any checksum
                    // mismatches observed so far are a consequence of reading
                    // data past the end of what was written, not corruption.
                    return Ok(None);
                }
            };
            match chunk.read_all() {
                Ok(data) => chunks.push(data),
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                    // The file ended before all of this chunk's bytes were
                    // written.
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
            if chunk.bytes_remaining > 0 {
                // The chunk ended early, so the entry is incomplete.
                return Ok(None);
            }
            match chunk.check_crc() {
                Ok(true) => {}
                Ok(false) => {
                    // The entry may still turn out to be incomplete, in which
                    // case this mismatch is expected. Keep reading to find out.
                    crc_failed = true;
                }
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                    // The file ended before the stored crc was written.
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }

        if crc_failed {
            // A completely-written entry contained a chunk whose checksum
            // didn't match: this is genuine corruption.
            return Err(io::Error::new(ErrorKind::InvalidData, "crc check failed"));
        }
        Ok(Some(chunks))
    }
}

/// The result of reading a chunk from a log segment.
#[derive(Debug)]
pub enum ReadChunkResult<'chunk, 'entry, F>
where
    F: file_manager::File,
{
    /// A chunk was found.
    Chunk(EntryChunk<'chunk, 'entry, F>),
    /// The end of the entry has been reached.
    EndOfEntry,
    /// An aborted entry was detected. This should only be encountered if log
    /// entries were being written when the computer or application crashed.
    ///
    /// When this is returned, the entire entry should be ignored.
    AbortedEntry,
}

/// A chunk of data previously written using
/// [`EntryWriter::write_chunk`](crate::EntryWriter::write_chunk).
///
/// # Panics
///
/// Once dropped, this type will ensure that the entry reader is advanced to the
/// end of this chunk if needed by calling
/// [`EntryChunk::skip_remaining_bytes()`]. If an error occurs during this call,
/// a panic will occur.
///
/// To prevent all possibilities of panics, all bytes should be exhausted before
/// dropping this type by:
///
/// - Using [`Read`] until a 0 is returned.
/// - Using [`EntryChunk::read_all()`] to read all remaining bytes at once.
/// - Skipping all remaining bytes using [`EntryChunk::skip_remaining_bytes()`]
#[derive(Debug)]
pub struct EntryChunk<'chunk, 'entry, F>
where
    F: file_manager::File,
{
    entry: &'chunk mut Entry<'entry, F>,
    position: LogPosition,
    bytes_remaining: u32,
    calculated_crc: u32,
    stored_crc32: Option<u32>,
    /// Whether the reader has already been advanced past this chunk's stored
    /// crc (either by reading it or by skipping it). When false, dropping this
    /// type advances past the remaining bytes and the crc.
    finished: bool,
}

impl<'chunk, 'entry, F> EntryChunk<'chunk, 'entry, F>
where
    F: file_manager::File,
{
    /// Returns the position that this chunk is located at.
    #[must_use]
    pub fn log_position(&self) -> LogPosition {
        self.position
    }

    /// Returns the number of bytes remaining to read from this chunk.
    #[must_use]
    pub const fn bytes_remaining(&self) -> u32 {
        self.bytes_remaining
    }

    /// Returns true if the CRC has been validated, or false if the computed CRC
    /// is different than the stored CRC. Returns an error if the chunk has not
    /// been fully read yet.
    pub fn check_crc(&mut self) -> io::Result<bool> {
        if self.bytes_remaining == 0 {
            if self.stored_crc32.is_none() {
                let mut stored_crc32 = [0; 4];
                // Bypass our internal read, otherwise our CRC would include the
                // CRC read itself.
                match self.entry.reader.file.read_exact(&mut stored_crc32) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::UnexpectedEof => {
                        // The file ended before the stored crc was written.
                        self.finished = true;
                        return Err(err);
                    }
                    Err(err) => return Err(err),
                }
                self.stored_crc32 = Some(u32::from_le_bytes(stored_crc32));
            }
            self.finished = true;

            Ok(self.stored_crc32.expect("already initialized") == self.calculated_crc)
        } else {
            Err(io::Error::new(
                io::ErrorKind::Other,
                "crc cannot be checked before reading all chunk bytes",
            ))
        }
    }

    /// Reads all of the remaining data from this chunk.
    pub fn read_all(&mut self) -> io::Result<Vec<u8>> {
        let mut data = Vec::with_capacity(usize::try_from(self.bytes_remaining).to_io()?);
        self.read_to_end(&mut data)?;
        Ok(data)
    }
    /// Advances past the end of this chunk without reading the remaining bytes.
    pub fn skip_remaining_bytes(mut self) -> io::Result<()> {
        self.skip_remaining_bytes_internal()
    }

    /// Advances past the end of this chunk without reading the remaining bytes.
    fn skip_remaining_bytes_internal(&mut self) -> io::Result<()> {
        if !self.finished {
            // Skip past the remaining bytes plus the crc. Use a relative seek
            // so buffered data is accounted for correctly. The crc is skipped
            // exactly once, whether it was already read or not.
            self.entry
                .reader
                .file
                .seek_relative(i64::from(self.bytes_remaining) + 4)?;
            self.bytes_remaining = 0;
            self.finished = true;
        }
        Ok(())
    }
}

impl<'chunk, 'entry, F> Read for EntryChunk<'chunk, 'entry, F>
where
    F: file_manager::File,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let bytes_remaining = usize::try_from(self.bytes_remaining).to_io()?;
        let bytes_to_read = bytes_remaining.min(buf.len());

        if bytes_to_read > 0 {
            let bytes_read = self.entry.reader.file.read(&mut buf[..bytes_to_read])?;
            if bytes_read == 0 {
                // The file ended before all of this chunk's bytes were
                // written, which indicates an incomplete entry.
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "chunk data ended unexpectedly",
                ));
            }
            self.bytes_remaining -= u32::try_from(bytes_read).to_io()?;
            self.calculated_crc = crc32c::crc32c_append(self.calculated_crc, &buf[..bytes_read]);
            Ok(bytes_read)
        } else {
            Ok(0)
        }
    }
}

impl<'chunk, 'entry, F> Drop for EntryChunk<'chunk, 'entry, F>
where
    F: file_manager::File,
{
    fn drop(&mut self) {
        self.skip_remaining_bytes_internal()
            .expect("error while skipping remaining bytes");
    }
}

/// Information about an individual segment of a
/// [`WriteAheadLog`](crate::WriteAheadLog) that is being recovered.
#[derive(Debug)]
pub struct RecoveredSegment {
    /// The value of [`Configuration::version_info`] at the time this segment
    /// was created.
    pub version_info: Vec<u8>,
}
