// HFT-optimized parallel file watcher
// Each event source runs on its own thread for maximum throughput

use crate::types::node_data::EventSource;
use log::{error, info};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
    thread,
    time::{Duration, Instant},
};

/// Message sent from file watcher threads to the main processor
#[derive(Debug)]
pub(crate) enum FileEvent {
    OrderStatus(String),
    OrderDiff(String),
    Fill(String),
    /// Startup-backfill lines: data that was already on disk when the watcher
    /// started, above the node's persisted height. These are cached for
    /// snapshot replay but NEVER applied to a live book - they are older than
    /// the live stream, and applying e.g. a stale size update out of order
    /// would corrupt the book.
    BackfillOrderStatus(String),
    BackfillOrderDiff(String),
    /// The watcher had to discard buffered data (oversized partial line). The
    /// book may have missed events and must be re-synced from a snapshot.
    Desync(EventSource),
    /// The node finished applying this block (its `node_fast_block_times`
    /// line): every book diff line of the block has been written.
    BlockEnd(u64),
}

/// Cheap block-height extraction without a full JSON parse: streaming lines
/// embed `"block_number":N` in their fixed header (after the two timestamps,
/// well before the events array). Returns None when the field can't be found -
/// callers treat that conservatively (keep the line / stop walking).
fn extract_block_number(line: &str) -> Option<u64> {
    let idx = line.find("\"block_number\":")?;
    let rest = line[idx + "\"block_number\":".len()..].trim_start();
    let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    if end == 0 {
        return None;
    }
    rest[..end].parse().ok()
}

/// Byte offset of the first complete line whose block height is above
/// `min_height`, by bisection over the (height-ordered) file. Lines without a
/// parsable height count as above the floor (read rather than skipped).
fn first_line_above(file: &mut File, min_height: u64) -> std::io::Result<u64> {
    use std::io::BufRead;
    let len = file.metadata()?.len();
    // (line start, its height) of the first complete line starting at or after `off`
    let mut probe = |off: u64| -> std::io::Result<(u64, Option<u64>)> {
        file.seek(SeekFrom::Start(off))?;
        let mut r = std::io::BufReader::with_capacity(1 << 16, &mut *file);
        let mut start = off;
        let mut skipped = Vec::new();
        if off > 0 {
            start += r.read_until(b'\n', &mut skipped)? as u64;
        }
        let mut head = Vec::with_capacity(512);
        r.by_ref().take(512).read_until(b'\n', &mut head)?;
        let h = std::str::from_utf8(&head).ok().and_then(|t| {
            let i = t.find("\"block_number\":")?;
            let rest = &t[i + 15..];
            let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
            rest[..end].parse().ok()
        });
        Ok((start, h))
    };
    let (first, h0) = probe(0)?;
    if h0.is_none_or(|h| h > min_height) {
        return Ok(first);
    }
    // invariant: the line at/after `lo` is at or below the floor; `hi` is past it
    let (mut lo, mut hi) = (0_u64, len);
    while hi - lo > 1 << 16 {
        let mid = lo + (hi - lo) / 2;
        let (_, h) = probe(mid)?;
        if h.is_none_or(|h| h > min_height) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    // the line containing/after `lo` is at or below the floor: walk forward
    // (backfill_and_track filters by height again, so landing early is safe)
    Ok(probe(lo)?.0)
}

/// Block height of the first line in `path`, read from the head of the file.
/// 8 KB is far beyond where `block_number` sits in the line header.
fn first_block_number(path: &std::path::Path) -> Option<u64> {
    let mut file = File::open(path).ok()?;
    let mut buf = [0_u8; 8192];
    let n = file.read(&mut buf).ok()?;
    extract_block_number(&String::from_utf8_lossy(&buf[..n]))
}

/// Hard cap on a single un-terminated JSON line. The streaming files write
/// newline-delimited JSON; this bound is a safety net against a corrupt/partial
/// flush from the node that would otherwise let `partial_line` grow without
/// limit and OOM the host.
const MAX_PARTIAL_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Upper bound on bytes read per `on_modify` call. After a consumer stall the
/// on-disk backlog can be hundreds of MB; the old read-to-EOF materialized all
/// of it in memory in one shot (plus a full copy when prepending the partial
/// tail) at the worst possible moment. One chunk per call keeps resident
/// memory bounded - the tail loop (and `rotate_to`'s drain loop) comes
/// straight back for the remainder.
const READ_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Wall-clock milliseconds since the unix epoch, for the watcher health
/// timestamps. (The previous `Instant::now().elapsed()` measured elapsed time
/// since *now* - always ~0 - making the health values meaningless.)
pub(super) fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// File reader state for a single source
struct FileReader {
    current_path: Option<PathBuf>,
    // Open handle to current_path, reused across reads. Re-opening per modify
    // event (plus per poll-timeout fallback) cost an open+stat syscall pair
    // thousands of times per second per watcher thread.
    file: Option<File>,
    file_position: u64,
    // Unterminated tail of the last read, awaiting its newline. Raw bytes, not
    // String: a bounded read can split a multi-byte character at the chunk
    // boundary, which must not fail the whole read.
    partial_line: Vec<u8>,
    base_dir: PathBuf, // Base streaming directory to scan for new files
    // Set when buffered data had to be discarded (oversized partial line);
    // drained by take_desynced so the watcher can notify the listener.
    desynced: bool,
    // Open failures repeat at poll rate (~1 kHz) while the condition lasts, so
    // log only the first failure per tracked path (2026-07-12: a wedged reader
    // wrote ~300 error lines/sec until restarted).
    open_error_logged: bool,
}

impl FileReader {
    fn new(base_dir: PathBuf) -> Self {
        Self {
            current_path: None,
            file: None,
            file_position: 0,
            partial_line: Vec::new(),
            base_dir,
            desynced: false,
            open_error_logged: false,
        }
    }

    /// True once if data was discarded since the last call.
    fn take_desynced(&mut self) -> bool {
        std::mem::take(&mut self.desynced)
    }

    /// Every streaming file, newest first: day directories (YYYYMMDD -
    /// lexicographic order is chronological) descending, files within a day by
    /// mtime descending. Only the two most recent days are considered - the
    /// backfill never needs to reach further back than the snapshot source's
    /// staleness, which is minutes.
    fn all_files_newest_first(&self) -> Vec<PathBuf> {
        let hourly_dir = self.base_dir.join("hourly");
        let mut day_dirs: Vec<PathBuf> = std::fs::read_dir(&hourly_dir)
            .map(|entries| entries.flatten().map(|e| e.path()).filter(|p| p.is_dir()).collect())
            .unwrap_or_default();
        day_dirs.sort();
        let mut files = Vec::new();
        for day_dir in day_dirs.iter().rev().take(2) {
            let mut day_files: Vec<(std::time::SystemTime, PathBuf)> = std::fs::read_dir(day_dir)
                .map(|entries| {
                    entries
                        .flatten()
                        .map(|e| e.path())
                        .filter(|p| p.is_file())
                        .filter_map(|p| {
                            let mtime = p.metadata().and_then(|m| m.modified()).ok()?;
                            Some((mtime, p))
                        })
                        .collect()
                })
                .unwrap_or_default();
            day_files.sort();
            files.extend(day_files.into_iter().rev().map(|(_, path)| path));
        }
        files
    }

    /// One-shot startup backfill. Streams (oldest-first) every complete line
    /// already on disk whose block height exceeds `min_height`, then positions
    /// live tracking exactly at the backfill cut so no line is skipped or read
    /// twice. Returns false if `emit` reported a closed channel.
    ///
    /// This closes the startup drift window: the old behavior seeked straight
    /// to EOF, so lines written between the node's last persisted state (what
    /// the initial snapshot is computed from) and watcher start were never read
    /// at all. The snapshot height is always >= the node's persisted height at
    /// boot, so filtering by `min_height` (that persisted height) over-covers;
    /// the replay in init_from_snapshot then filters exactly by snapshot height.
    fn backfill_and_track(&mut self, min_height: u64, emit: &mut dyn FnMut(String) -> bool) -> bool {
        /// More candidate files than this means the snapshot source lags hours
        /// behind the stream - bail out and let the desync re-sync loop surface
        /// the node-level problem instead of reading unbounded history.
        const MAX_BACKFILL_FILES: usize = 4;

        let files = self.all_files_newest_first();
        let Some(newest) = files.first().cloned() else {
            return true; // no files yet; the tail loop picks up the first one that appears
        };

        // Walk newest -> oldest collecting candidate files. A file whose FIRST
        // line is already above the floor is entirely relevant AND the next
        // older file may end above the floor too - keep walking. A file that
        // starts at or below the floor is the last possible contributor.
        let mut included = Vec::new();
        for path in &files {
            if included.len() >= MAX_BACKFILL_FILES {
                error!(
                    "Backfill would span more than {MAX_BACKFILL_FILES} files (snapshot source extremely stale); \
                     flagging desync so the book re-syncs once ready"
                );
                self.desynced = true;
                break;
            }
            included.push(path.clone());
            match first_block_number(path) {
                Some(height) if height > min_height => {} // whole file above the floor
                _ => break, // starts at/below the floor (or unreadable head): last candidate
            }
        }
        included.reverse(); // stream oldest first to preserve event order

        // Record the live-tracking cut BEFORE reading the newest file, so lines
        // appended while the backfill runs are picked up by live tracking
        // rather than read twice.
        let recorded_len = std::fs::metadata(&newest).map(|m| m.len()).unwrap_or(0);
        let mut cut_pos = recorded_len;

        for path in &included {
            let is_newest = *path == newest;
            match File::open(path) {
                Ok(mut file) => {
                    // Lines are height-ordered: bisect to the first line above
                    // the floor instead of scanning the hour from its start
                    // (tens of GB of statuses at the end of a busy hour).
                    let start = first_line_above(&mut file, min_height).unwrap_or(0);
                    if file.seek(SeekFrom::Start(start)).is_err() {
                        error!("Backfill seek failed on {}", path.display());
                        continue;
                    }
                    let mut buf_reader = std::io::BufReader::with_capacity(1 << 20, file);
                    let mut pos: u64 = start;
                    loop {
                        let mut line = String::new();
                        match std::io::BufRead::read_line(&mut buf_reader, &mut line) {
                            Ok(0) => break, // EOF
                            Ok(n) => {
                                let line_end = pos + n as u64;
                                // A line crossing the recorded cut belongs to live tracking.
                                if is_newest && line_end > recorded_len {
                                    break;
                                }
                                // A partial tail (no newline yet) is also left for live tracking.
                                if !line.ends_with('\n') {
                                    break;
                                }
                                pos = line_end;
                                let trimmed = line.trim_end();
                                if !trimmed.is_empty()
                                    && trimmed.starts_with('{')
                                    && trimmed.ends_with('}')
                                    && extract_block_number(trimmed).is_none_or(|h| h > min_height)
                                    && !emit(trimmed.to_string())
                                {
                                    return false;
                                }
                            }
                            Err(err) => {
                                error!("Backfill read error on {}: {err}", path.display());
                                break;
                            }
                        }
                    }
                    if is_newest {
                        cut_pos = pos;
                    }
                }
                Err(err) => {
                    error!("Backfill failed to open {}: {err}", path.display());
                }
            }
        }

        // Live tracking continues exactly where the backfill stopped.
        self.current_path = Some(newest);
        self.file = None;
        self.file_position = cut_pos;
        self.partial_line.clear();
        self.open_error_logged = false;
        true
    }

    /// Find the latest file in the streaming directory tree
    /// Scans hourly/YYYYMMDD/HH structure and returns the most recently modified file
    fn find_latest_file(&self) -> Option<PathBuf> {
        let hourly_dir = self.base_dir.join("hourly");
        if !hourly_dir.exists() {
            return None;
        }

        // Find the latest day directory
        let mut latest_day: Option<PathBuf> = None;
        if let Ok(entries) = std::fs::read_dir(&hourly_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if latest_day.is_none() || path > latest_day.clone().unwrap() {
                        latest_day = Some(path);
                    }
                }
            }
        }

        let day_dir = latest_day?;

        // Find the latest hour file in this day
        let mut latest_file: Option<PathBuf> = None;
        let mut latest_mtime: Option<std::time::SystemTime> = None;

        if let Ok(entries) = std::fs::read_dir(&day_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() {
                    if let Ok(metadata) = path.metadata() {
                        if let Ok(mtime) = metadata.modified() {
                            if latest_mtime.is_none() || mtime > latest_mtime.unwrap() {
                                latest_mtime = Some(mtime);
                                latest_file = Some(path);
                            }
                        }
                    }
                }
            }
        }

        latest_file
    }

    /// Check if there's a newer file than what we're currently tracking
    fn check_for_newer_file(&mut self) -> Option<PathBuf> {
        if let Some(latest) = self.find_latest_file() {
            if let Some(ref current) = self.current_path {
                if latest != *current {
                    match (latest.metadata(), current.metadata()) {
                        // Check if the new file has data (modification time is newer)
                        (Ok(latest_meta), Ok(current_meta)) => {
                            if let (Ok(latest_mtime), Ok(current_mtime)) =
                                (latest_meta.modified(), current_meta.modified())
                            {
                                if latest_mtime > current_mtime {
                                    return Some(latest);
                                }
                            }
                        }
                        // The tracked file no longer exists (deleted, or it was a
                        // transient path that vanished — observed when a node
                        // upgrade briefly created a stray entry in the streaming
                        // dir): the mtime comparison can never succeed again, so
                        // without this arm the reader is wedged on the ghost path
                        // forever — every event logs an open error and no live
                        // data flows. Fail over to the newest existing file.
                        (Ok(_), Err(_)) => return Some(latest),
                        _ => {}
                    }
                }
            } else {
                // No current file, use the latest
                return Some(latest);
            }
        }
        None
    }

    /// The complete lines of the next chunk, for tests that do not care how
    /// many bytes were consumed.
    #[cfg(test)]
    fn on_modify(&mut self) -> Vec<String> {
        self.read_chunk().1
    }

    /// Read the next chunk (at most READ_CHUNK_BYTES) appended to the tracked
    /// file. Returns the number of bytes consumed and the complete lines in
    /// them. 0 bytes = at the end of the file (or nothing tracked / readable):
    /// the caller's signal to wait, or to move on to a newer file. A chunk can
    /// consume bytes without yielding a line (an unterminated tail, a line
    /// longer than the chunk, discarded garbage), so "no lines" is NOT that
    /// signal.
    fn read_chunk(&mut self) -> (u64, Vec<String>) {
        static MODIFY_COUNT: AtomicU64 = AtomicU64::new(0);
        let count = MODIFY_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let mut bytes = 0_u64;
        let mut lines = Vec::new();
        if let Some(ref path) = self.current_path {
            // Open once and reuse the handle; a fresh fstat on the cached handle
            // still observes appended data (the node only ever appends).
            if self.file.is_none() {
                match File::open(path) {
                    Ok(file) => {
                        self.file = Some(file);
                        self.open_error_logged = false;
                    }
                    Err(err) => {
                        if !self.open_error_logged {
                            error!("Failed to open {}: {err}", path.display());
                            self.open_error_logged = true;
                        }
                        return (bytes, lines);
                    }
                }
            }
            let mut read_failed = false;
            if let Some(file) = self.file.as_mut() {
                // Get fresh file size from the handle
                if let Ok(metadata) = file.metadata() {
                    let file_size = metadata.len();

                    // Only read if there's new data
                    if file_size > self.file_position {
                        // Log every read attempt
                        if count % 10_000 == 0 {
                            log::debug!(
                                "on_modify #{}: reading {} bytes (pos {} -> {})",
                                count,
                                file_size - self.file_position,
                                self.file_position,
                                file_size
                            );
                        }

                        if file.seek(SeekFrom::Start(self.file_position)).is_ok() {
                            // Bounded read (see READ_CHUNK_BYTES): one chunk per
                            // call so a catch-up backlog never pins itself in
                            // memory whole; the caller loops right back for more.
                            let mut buf = Vec::new();
                            match Read::by_ref(file).take(READ_CHUNK_BYTES).read_to_end(&mut buf) {
                                Ok(bytes_read) => {
                                    if bytes_read > 0 {
                                        // Update position
                                        self.file_position += bytes_read as u64;
                                        bytes = bytes_read as u64;

                                        // Prepend any partial line from last read
                                        let mut full_buf = std::mem::take(&mut self.partial_line);
                                        full_buf.extend_from_slice(&buf);

                                        if count % 10_000 == 0 {
                                            // The line count walks the whole buffer - only
                                            // pay for it when this debug line actually fires.
                                            log::debug!(
                                                "on_modify #{}: read {} bytes, {} segments, ends_newline={}",
                                                count,
                                                bytes_read,
                                                full_buf.split(|&b| b == b'\n').count(),
                                                buf.last() == Some(&b'\n')
                                            );
                                        }

                                        // Only the unterminated tail may go to `partial_line`.
                                        // A newline-TERMINATED line that fails the JSON shape
                                        // check (or is not valid UTF-8) is complete-but-corrupt:
                                        // buffering it (the old behavior) prepended the garbage
                                        // to the next read and corrupted the following valid
                                        // line too. Discard it and flag the data loss so the
                                        // book re-syncs.
                                        for segment in full_buf.split_inclusive(|&b| b == b'\n') {
                                            if segment.last() == Some(&b'\n') {
                                                let Ok(text) = std::str::from_utf8(segment) else {
                                                    error!(
                                                        "discarding non-UTF-8 terminated line ({} bytes); flagging desync",
                                                        segment.len()
                                                    );
                                                    self.desynced = true;
                                                    continue;
                                                };
                                                let line = text.trim_end();
                                                if line.is_empty() {
                                                    continue;
                                                }
                                                if line.starts_with('{') && line.ends_with('}') {
                                                    lines.push(line.to_string());
                                                } else {
                                                    error!(
                                                        "discarding malformed terminated line ({} bytes); flagging desync",
                                                        line.len()
                                                    );
                                                    self.desynced = true;
                                                }
                                            } else {
                                                // Unterminated tail - buffer until the newline arrives.
                                                self.partial_line = segment.to_vec();
                                            }
                                        }

                                        // Bound the partial-line buffer. If the upstream goes wedged
                                        // mid-JSON (corrupt flush, mmap weirdness, multi-MB single line),
                                        // we'd otherwise grow `partial_line` until we OOM. Drop, flag the
                                        // data loss so the book re-syncs, and resync on the next newline.
                                        if self.partial_line.len() > MAX_PARTIAL_LINE_BYTES {
                                            error!(
                                                "partial_line exceeded {} bytes ({} bytes buffered); discarding and resyncing",
                                                MAX_PARTIAL_LINE_BYTES,
                                                self.partial_line.len()
                                            );
                                            self.partial_line.clear();
                                            self.desynced = true;
                                        }

                                        // Log result
                                        if count % 10_000 == 0 {
                                            log::debug!("on_modify #{}: returning {} lines", count, lines.len());
                                        }
                                    }
                                }
                                Err(err) => {
                                    error!("Read error: {}", err);
                                    read_failed = true;
                                }
                            }
                        }
                    }
                }
            }
            // Drop a handle that failed to read so the next call re-opens fresh.
            if read_failed {
                self.file = None;
            }
        }
        (bytes, lines)
    }

    /// Move on to a newer file: drain the tracked one to its end, then track
    /// `path` from its start. The node finishes a file before it creates the
    /// next, so once the newer file exists a read that consumes nothing is the
    /// old file's true end; the drain goes by BYTES consumed, since a chunk
    /// may hold no complete line with more data behind it.
    ///
    /// The tail goes to `emit` one bounded chunk at a time, and `emit` parks
    /// on the bounded line channel: a reader that is GBs behind at the top of
    /// the hour stays bounded in memory. Returns false if `emit` reported a
    /// closed channel.
    ///
    /// A read that consumes nothing is also what an open/read error looks
    /// like, so the end is confirmed against the file's size: with bytes
    /// still unread the read is retried, and if it keeps failing the lost
    /// tail is flagged as a desync (the book re-syncs) instead of being
    /// dropped silently. The same goes for an unterminated last line.
    fn rotate_to(&mut self, path: &PathBuf, emit: &mut dyn FnMut(Vec<String>) -> bool) -> bool {
        const MAX_FAILED_READS: u32 = 3;
        let mut failed_reads = 0;
        loop {
            let (bytes, lines) = self.read_chunk();
            if !lines.is_empty() && !emit(lines) {
                return false;
            }
            if bytes > 0 {
                failed_reads = 0;
                continue;
            }
            let unread = self.unread_bytes();
            if unread == 0 {
                break; // the true end of the old file
            }
            failed_reads += 1;
            if failed_reads >= MAX_FAILED_READS {
                error!(
                    "{unread} bytes of {:?} could not be read before switching to {}; flagging desync",
                    self.current_path,
                    path.display()
                );
                self.desynced = true;
                break;
            }
        }
        if !self.partial_line.is_empty() {
            error!(
                "{:?} ends in an unterminated line ({} bytes); flagging desync",
                self.current_path,
                self.partial_line.len()
            );
            self.desynced = true;
        }

        // Start tracking new file from beginning
        self.current_path = Some(path.clone());
        self.file = None;
        self.file_position = 0;
        self.partial_line.clear();
        self.open_error_logged = false;
        true
    }

    /// Bytes of the tracked file beyond the read position (0 when nothing is
    /// tracked or the file is gone).
    fn unread_bytes(&self) -> u64 {
        self.current_path
            .as_ref()
            .and_then(|path| std::fs::metadata(path).ok())
            .map_or(0, |meta| meta.len().saturating_sub(self.file_position))
    }

    /// Track an existing file from its current end (its content so far is
    /// covered by the snapshot)
    fn start_tracking(&mut self, path: &PathBuf) {
        // Get current file size to start from end
        if let Ok(metadata) = std::fs::metadata(path) {
            self.file_position = metadata.len();
        } else {
            self.file_position = 0;
        }
        self.current_path = Some(path.clone());
        self.file = None;
        self.partial_line.clear();
        self.open_error_logged = false;
    }
}

/// How long a watcher sleeps at the end of its file before it looks again.
/// This is the stream's worst-case added latency (half of it on average);
/// see the measurement in the commit message for the CPU side.
const TAIL_POLL_INTERVAL: Duration = Duration::from_millis(1);

/// How often a watcher at the end of its file looks for a newer one (the
/// hourly / daily rotation): a directory listing, so not on every poll. It
/// bounds how late the first lines of a new hour are picked up.
const ROTATION_CHECK_INTERVAL: Duration = Duration::from_millis(20);

/// Send a batch of lines read by `source`'s watcher into its bounded channel
/// (parks while the consumer is behind: the file is the queue). Returns false
/// when the channel is closed.
fn send_lines(
    source: EventSource,
    tx: &tokio::sync::mpsc::Sender<FileEvent>,
    last_event: &AtomicU64,
    lines: Vec<String>,
) -> bool {
    for line in lines {
        let event = match source {
            EventSource::OrderStatuses => FileEvent::OrderStatus(line),
            EventSource::OrderDiffs => FileEvent::OrderDiff(line),
            EventSource::Fills => FileEvent::Fill(line),
        };
        if tx.blocking_send(event).is_err() {
            return false;
        }
        // Update health timestamp
        last_event.store(now_unix_ms(), AtomicOrdering::Relaxed);
    }
    true
}

/// Spawn the watcher thread of one event source: a plain `tail -F`.
///
/// Read the tracked file to its end, one bounded chunk at a time, sending
/// the lines into the bounded channel; at the end, switch to a newer file if
/// the node has started one, else sleep TAIL_POLL_INTERVAL and look again.
/// The only state is the file position, so memory is bounded whatever the
/// consumer does.
///
/// There are deliberately no filesystem notifications. The node write()s
/// every line separately, i.e. one inotify event per line (35,700/s measured
/// at 22 MB/s of statuses); the previous loop queued each of them, with its
/// heap-allocated path, in an unbounded channel and took one per pass. With
/// the watcher parked on the line channel (a consumer that cannot keep up
/// with a statuses flood) the queue grew by one event per line written:
/// +650 MB/min, 22 GB within half an hour (2026-12-07, 2026-12-09).
pub(super) fn spawn_file_watcher(
    source: EventSource,
    dir: PathBuf,
    tx: tokio::sync::mpsc::Sender<FileEvent>,
    last_event: Arc<AtomicU64>,
    backfill_min_height: u64,
) -> thread::JoinHandle<()> {
    let source_name = match source {
        EventSource::OrderStatuses => "OrderStatuses",
        EventSource::Fills => "Fills",
        EventSource::OrderDiffs => "OrderDiffs",
    };

    // Named, so `top -H` shows which stream a busy thread belongs to.
    let thread_name = match source {
        EventSource::OrderStatuses => "tail-statuses",
        EventSource::Fills => "tail-fills",
        EventSource::OrderDiffs => "tail-diffs",
    };
    let builder = thread::Builder::new().name(thread_name.to_string());
    let spawned = builder.spawn(move || {
        info!("{} watcher thread started for {:?}", source_name, dir);

        let mut reader = FileReader::new(dir.clone());

        if backfill_min_height > 0 && !matches!(source, EventSource::Fills) {
            // One-shot startup backfill: stream lines already on disk above the
            // height floor (everything at/below it is covered by the initial
            // snapshot), wrapped in Backfill* variants so the listener caches them
            // for snapshot replay without applying them to a live book. Ordering
            // per source is preserved because backfill lines enter the channel
            // before any live line, and live tracking continues exactly at the
            // backfill cut.
            let mut sent = 0_usize;
            let channel_open = reader.backfill_and_track(backfill_min_height, &mut |line| {
                let evt = match source {
                    EventSource::OrderStatuses => FileEvent::BackfillOrderStatus(line),
                    EventSource::OrderDiffs => FileEvent::BackfillOrderDiff(line),
                    EventSource::Fills => unreachable!("fills are excluded from backfill"),
                };
                sent += 1;
                tx.blocking_send(evt).is_ok()
            });
            if !channel_open {
                error!("{source_name} channel closed during backfill, exiting");
                return;
            }
            info!("{source_name} backfill complete: {sent} lines above height {backfill_min_height}");
        } else if let Some(latest) = reader.find_latest_file() {
            // No backfill (fills never mutate the book and are not replayed):
            // live from the current end of the newest file.
            info!("{} tracking: {:?}", source_name, latest.file_name());
            reader.start_tracking(&latest);
        }

        let mut last_rotation_check = Instant::now();
        loop {
            let (bytes, lines) = reader.read_chunk();
            if !send_lines(source, &tx, &last_event, lines) {
                error!("{} channel closed, exiting", source_name);
                return;
            }
            // If the reader had to discard buffered data, tell the listener so it
            // can re-sync the book from a fresh snapshot.
            if reader.take_desynced() && tx.blocking_send(FileEvent::Desync(source)).is_err() {
                error!("{source_name} channel closed, exiting");
                return;
            }
            if bytes > 0 {
                continue; // more may be waiting: straight back for the next chunk
            }

            // At the end of the tracked file (or nothing tracked yet).
            if last_rotation_check.elapsed() >= ROTATION_CHECK_INTERVAL {
                last_rotation_check = Instant::now();
                if let Some(newer) = reader.check_for_newer_file() {
                    info!("{} new file: {:?}", source_name, newer.file_name());
                    if !reader.rotate_to(&newer, &mut |lines| send_lines(source, &tx, &last_event, lines)) {
                        error!("{} channel closed, exiting", source_name);
                        return;
                    }
                    continue;
                }
            }
            thread::sleep(TAIL_POLL_INTERVAL);
        }
    });
    spawned.expect("failed to spawn a watcher thread")
}

/// Number of watcher streams merged (statuses, diffs, fills).
const N_STREAMS: usize = 3;

/// The watcher streams, each in its OWN bounded channel (the file is the
/// queue: bounded memory, and one stream's backlog never takes another's
/// slots), handed to the consumer as they arrive with the DIFFS FIRST: every
/// ready diff line is taken before anything else, and other lines go out one
/// at a time, so a diff line waits for at most one status/fill line's
/// parse+apply. No cross-stream ordering or wait exists: the book follows the
/// diff stream alone (statuses only attach L4 metadata, fills only feed
/// trades), so a lagging, rotating or restarting stream never delays or
/// re-stamps another.
pub(crate) struct MergedEvents {
    rxs: [tokio::sync::mpsc::Receiver<FileEvent>; N_STREAMS],
    closed: [bool; N_STREAMS],
    /// Next non-diff stream to serve (statuses and fills alternate).
    next_other: usize,
}

const STATUSES: usize = 0;
const DIFFS: usize = 1;
const FILLS: usize = 2;

impl MergedEvents {
    pub(crate) fn new(rxs: [tokio::sync::mpsc::Receiver<FileEvent>; N_STREAMS]) -> Self {
        Self { rxs, closed: [false; N_STREAMS], next_other: STATUSES }
    }

    fn try_take(&mut self, i: usize) -> Option<FileEvent> {
        if self.closed[i] {
            return None;
        }
        match self.rxs[i].try_recv() {
            Ok(event) => Some(event),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => None,
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                self.closed[i] = true;
                None
            }
        }
    }

    /// Like `mpsc::Receiver::recv_many`: waits until something is available,
    /// then appends EITHER every ready diff line (up to `limit`) OR exactly
    /// one status/fill line. Returns 0 only when every watcher has exited and
    /// nothing is left. Cancel-safe: the only await is a `recv()` whose result
    /// is pushed at once.
    pub(crate) async fn recv_many(&mut self, buf: &mut Vec<FileEvent>, limit: usize) -> usize {
        loop {
            let mut n = 0;
            while n < limit {
                let Some(event) = self.try_take(DIFFS) else { break };
                buf.push(event);
                n += 1;
            }
            if n > 0 {
                return n;
            }
            for _ in 0..2 {
                let i = self.next_other;
                self.next_other = if i == STATUSES { FILLS } else { STATUSES };
                if let Some(event) = self.try_take(i) {
                    buf.push(event);
                    return 1;
                }
            }
            if self.closed.iter().all(|c| *c) {
                return 0;
            }
            let [r0, r1, r2] = &mut self.rxs;
            let (c0, c1, c2) = (self.closed[0], self.closed[1], self.closed[2]);
            let (i, got) = tokio::select! {
                biased;
                v = r1.recv(), if !c1 => (DIFFS, v),
                v = r0.recv(), if !c0 => (STATUSES, v),
                v = r2.recv(), if !c2 => (FILLS, v),
            };
            match got {
                Some(event) => {
                    buf.push(event);
                    return 1;
                }
                None => self.closed[i] = true,
            }
        }
    }
}

/// The height in a `node_fast_block_times` line (`{"hardfork_version":..,"height":N,..}`).
fn extract_height(line: &[u8]) -> Option<u64> {
    const KEY: &[u8] = b"\"height\":";
    let idx = line.windows(KEY.len()).position(|w| w == KEY)?;
    let digits = &line[idx + KEY.len()..];
    let end = digits.iter().position(|c| !c.is_ascii_digit()).unwrap_or(digits.len());
    std::str::from_utf8(&digits[..end]).ok()?.parse().ok()
}

/// Tails `<data_dir>/node_fast_block_times/<YYYYMMDD>`, which the node writes
/// (no flag needed) with one line per block right after applying it, i.e.
/// after the block's last book diff line. The height of the newest complete
/// line is sent as [`FileEvent::BlockEnd`], so the listener flushes the
/// block's l2Book at once instead of waiting for the next block's first
/// diff. Best-effort: without the directory nothing is sent and the listener
/// falls back to the next-block and timeout signals.
struct BlockTimesReader {
    dir: PathBuf,
    path: Option<PathBuf>,
    file: Option<File>,
    partial: Vec<u8>,
}

impl BlockTimesReader {
    fn new(dir: PathBuf) -> Self {
        Self { dir, path: None, file: None, partial: Vec::new() }
    }

    /// Follow the newest daily file (YYYYMMDD names sort chronologically):
    /// from EOF on the first open (history is no signal), from the start on a
    /// rotation (the node has just created it).
    fn follow_newest(&mut self) {
        let newest = std::fs::read_dir(&self.dir)
            .ok()
            .and_then(|entries| entries.flatten().map(|e| e.path()).filter(|p| p.is_file()).max());
        let Some(newest) = newest else { return };
        if self.path.as_ref() == Some(&newest) {
            return;
        }
        let Ok(mut file) = File::open(&newest) else { return };
        if self.path.is_none() && file.seek(SeekFrom::End(0)).is_err() {
            return;
        }
        info!("block times: following {newest:?}");
        self.path = Some(newest);
        self.file = Some(file);
        self.partial.clear();
    }

    /// Height of the newest complete line appended since the last call.
    fn read_new(&mut self) -> Option<u64> {
        let file = self.file.as_mut()?;
        // Bounded like the stream readers: this thread can sit parked on the
        // diff channel while the file grows.
        if Read::by_ref(file).take(READ_CHUNK_BYTES).read_to_end(&mut self.partial).ok()? == 0 {
            return None;
        }
        let last_nl = self.partial.iter().rposition(|&c| c == b'\n')?;
        let height = self.partial[..last_nl].split(|&c| c == b'\n').filter_map(extract_height).max();
        self.partial.drain(..=last_nl);
        height
    }
}

pub(super) fn spawn_block_times_watcher(
    dir: PathBuf,
    tx: tokio::sync::mpsc::Sender<FileEvent>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        info!("block times watcher started for {dir:?}");
        let mut reader = BlockTimesReader::new(dir);
        for poll in 0_u64.. {
            if let Some(height) = reader.read_new() {
                if tx.blocking_send(FileEvent::BlockEnd(height)).is_err() {
                    return;
                }
            }
            // A newer daily file is looked for about once a second, after the
            // current one has been read to its end. Signals missed around the
            // switch (or while the file is unreadable) only delay a block to the
            // listener's next-block/timeout fallback.
            if poll % 1000 == 0 {
                reader.follow_newest();
            }
            thread::sleep(Duration::from_millis(1));
        }
    })
}

/// Start all 3 file watcher threads, returns the merged receiver.
/// Uses *_streaming directories (for --stream-with-block-info mode)
/// `backfill_min_height` is the startup backfill floor (the node's persisted
/// height at boot); 0 disables the backfill.
///
/// The watcher threads send straight into tokio mpscs via `blocking_send` -
/// the old crossbeam channel + spawn_blocking bridge added a thread and a
/// queue hop per event for nothing.
pub(crate) fn start_parallel_file_watchers(
    data_dir: PathBuf,
    backfill_min_height: u64,
) -> (MergedEvents, Vec<thread::JoinHandle<()>>, Arc<AtomicU64>, Arc<AtomicU64>, Arc<AtomicU64>) {
    // BOUNDED so a slow downstream actually back-pressures the file readers
    // (blocking_send parks until a slot frees up). Under processing stalls an
    // unbounded queue would accumulate multi-KB JSON strings indefinitely - a
    // primary OOM vector; the events sit on disk, no need to mirror them in
    // memory. One channel PER SOURCE (see MergedEvents for why).
    const PER_SOURCE_CAPACITY: usize = 10_000;
    let (status_tx, status_rx) = tokio::sync::mpsc::channel(PER_SOURCE_CAPACITY);
    let (diff_tx, diff_rx) = tokio::sync::mpsc::channel(PER_SOURCE_CAPACITY);
    let (fill_tx, fill_rx) = tokio::sync::mpsc::channel(PER_SOURCE_CAPACITY);
    let mut handles = Vec::new();

    // Health monitoring
    let last_order_status = Arc::new(AtomicU64::new(0));
    let last_fills = Arc::new(AtomicU64::new(0));
    let last_order_diffs = Arc::new(AtomicU64::new(0));

    // HFT mode uses streaming directories (for --stream-with-block-info)
    // Spawn watcher for OrderStatuses
    let order_statuses_dir = EventSource::OrderStatuses.event_source_dir_streaming(&data_dir);
    info!("OrderStatuses dir: {:?}", order_statuses_dir);
    handles.push(spawn_file_watcher(
        EventSource::OrderStatuses,
        order_statuses_dir,
        status_tx,
        last_order_status.clone(),
        backfill_min_height,
    ));

    // Spawn watcher for Fills (no backfill: fills never mutate the book)
    let fills_dir = EventSource::Fills.event_source_dir_streaming(&data_dir);
    info!("Fills dir: {:?}", fills_dir);
    handles.push(spawn_file_watcher(EventSource::Fills, fills_dir, fill_tx, last_fills.clone(), 0));

    // Spawn watcher for OrderDiffs
    let order_diffs_dir = EventSource::OrderDiffs.event_source_dir_streaming(&data_dir);
    info!("OrderDiffs dir: {:?}", order_diffs_dir);
    // End-of-block signals for the per-block l2Book flush. They share the
    // diff stream's channel, so a block end is consumed in arrival order with
    // the diff lines it closes.
    let block_times_dir = data_dir.join("node_fast_block_times");
    info!("Block times dir: {:?}", block_times_dir);
    handles.push(spawn_block_times_watcher(block_times_dir, diff_tx.clone()));
    handles.push(spawn_file_watcher(
        EventSource::OrderDiffs,
        order_diffs_dir,
        diff_tx,
        last_order_diffs.clone(),
        backfill_min_height,
    ));

    // Index order = tie-break order at equal heights: statuses, diffs, fills.
    (MergedEvents::new([status_rx, diff_rx, fill_rx]), handles, last_order_status, last_fills, last_order_diffs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;


    fn status_line(h: u64) -> FileEvent {
        FileEvent::OrderStatus(format!("{{\"block_number\":{h}}}"))
    }
    fn diff_line(h: u64) -> FileEvent {
        FileEvent::OrderDiff(format!("{{\"block_number\":{h}}}"))
    }
    fn tag(e: &FileEvent) -> (char, u64) {
        match e {
            FileEvent::OrderStatus(l) => ('s', extract_block_number(l).unwrap_or(0)),
            FileEvent::OrderDiff(l) => ('d', extract_block_number(l).unwrap_or(0)),
            _ => ('?', 0),
        }
    }

    /// Every ready diff goes first; a statuses backlog is served one line at
    /// a time, re-checking the diffs in between, each stream in its own order.
    #[tokio::test]
    async fn test_merge_diffs_first_then_one_other_line() {
        let (stx, srx) = tokio::sync::mpsc::channel(64);
        let (dtx, drx) = tokio::sync::mpsc::channel(64);
        let (_ftx, frx) = tokio::sync::mpsc::channel(64);
        for h in 1..=10 {
            stx.send(status_line(h)).await.unwrap();
        }
        for h in 20..=22 {
            dtx.send(diff_line(h)).await.unwrap();
        }
        let mut m = MergedEvents::new([srx, drx, frx]);
        let mut buf = Vec::new();
        assert_eq!(m.recv_many(&mut buf, 64).await, 3);
        assert_eq!(buf.drain(..).map(|e| tag(&e)).collect::<Vec<_>>(), vec![('d', 20), ('d', 21), ('d', 22)]);
        assert_eq!(m.recv_many(&mut buf, 64).await, 1);
        assert_eq!(tag(&buf[0]), ('s', 1));
        dtx.send(diff_line(23)).await.unwrap();
        buf.clear();
        assert_eq!(m.recv_many(&mut buf, 64).await, 1);
        assert_eq!(tag(&buf[0]), ('d', 23), "a new diff overtakes the statuses backlog");
        buf.clear();
        assert_eq!(m.recv_many(&mut buf, 64).await, 1);
        assert_eq!(tag(&buf[0]), ('s', 2));
    }

    /// An empty stream is never waited for.
    #[tokio::test(start_paused = true)]
    async fn test_merge_does_not_wait_for_an_idle_stream() {
        let (_stx, srx) = tokio::sync::mpsc::channel(8);
        let (dtx, drx) = tokio::sync::mpsc::channel(8);
        let (_ftx, frx) = tokio::sync::mpsc::channel(8);
        dtx.send(diff_line(7)).await.unwrap();
        let mut m = MergedEvents::new([srx, drx, frx]);
        let mut buf = Vec::new();
        let t0 = tokio::time::Instant::now();
        assert_eq!(m.recv_many(&mut buf, 64).await, 1);
        assert_eq!(t0.elapsed(), std::time::Duration::ZERO);
        assert_eq!(tag(&buf[0]), ('d', 7));
    }

    /// recv_many returns 0 only once every sender is gone and nothing is left.
    #[tokio::test]
    async fn test_merge_ends_when_all_watchers_exit() {
        let (stx, srx) = tokio::sync::mpsc::channel(8);
        let (dtx, drx) = tokio::sync::mpsc::channel(8);
        let (ftx, frx) = tokio::sync::mpsc::channel(8);
        stx.send(status_line(1)).await.unwrap();
        drop((stx, dtx, ftx));
        let mut m = MergedEvents::new([srx, drx, frx]);
        let mut buf = Vec::new();
        assert_eq!(m.recv_many(&mut buf, 64).await, 1);
        assert_eq!(m.recv_many(&mut buf, 64).await, 0);
    }

    #[test]
    fn test_extract_height() {
        let line = br#"{"hardfork_version":114,"height":1231502373,"evm_block_num":52008798,"apply_duration":0.0001}"#;
        assert_eq!(extract_height(line), Some(1_231_502_373));
        assert_eq!(extract_height(br#"{"height":}"#), None);
        assert_eq!(extract_height(b"garbage"), None);
    }

    #[test]
    fn test_block_times_reader_tails_newest_file_and_rotates() {
        let dir = test_dir("block_times");
        let day1 = dir.join("20261122");
        append(&day1, "{\"height\":1}\n");
        let mut r = BlockTimesReader::new(dir.clone());
        r.follow_newest();
        assert_eq!(r.read_new(), None, "history before the first open is no signal");
        append(&day1, "{\"height\":2}\n{\"height\":3}\n{\"hei");
        assert_eq!(r.read_new(), Some(3), "newest complete line");
        append(&day1, "ght\":4}\n");
        assert_eq!(r.read_new(), Some(4), "a partial line completes on the next read");
        let day2 = dir.join("20261123");
        append(&day2, "{\"height\":5}\n");
        r.follow_newest();
        assert_eq!(r.read_new(), Some(5), "a rotated-in file is read from its start");
    }

    fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("obs_watcher_test_{}_{name}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn append(path: &PathBuf, data: &str) {
        let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
        file.write_all(data.as_bytes()).unwrap();
    }

    #[test]
    fn test_on_modify_reads_appended_lines_and_buffers_partials() {
        let dir = test_dir("appended");
        let path = dir.join("0");
        append(&path, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&path); // position = EOF (0 bytes so far)

        append(&path, "{\"a\":1}\n{\"b\":2}\n{\"c\":");
        let lines = reader.on_modify();
        assert_eq!(lines, vec!["{\"a\":1}".to_string(), "{\"b\":2}".to_string()]);

        // The unterminated tail was buffered, and the SAME cached handle picks up
        // the continuation on the next read (persistent-fd reuse path).
        append(&path, "3}\n");
        let lines = reader.on_modify();
        assert_eq!(lines, vec!["{\"c\":3}".to_string()]);
        assert!(!reader.take_desynced());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_start_tracking_existing_content_starts_at_eof() {
        let dir = test_dir("eof");
        let path = dir.join("0");
        append(&path, "{\"old\":1}\n");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&path);
        assert!(reader.on_modify().is_empty(), "pre-existing content is skipped (covered by the snapshot)");
        append(&path, "{\"new\":2}\n");
        assert_eq!(reader.on_modify(), vec!["{\"new\":2}".to_string()]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_rotate_reads_old_tail_then_switches() {
        let dir = test_dir("rotate");
        let old = dir.join("0");
        let new = dir.join("1");
        append(&old, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&old);

        append(&old, "{\"tail\":1}\n");
        append(&new, "{\"first\":2}\n");
        let mut old_lines = Vec::new();
        assert!(reader.rotate_to(&new, &mut |lines| {
            old_lines.extend(lines);
            true
        }));
        assert_eq!(old_lines, vec!["{\"tail\":1}".to_string()], "old file's tail is drained before switching");
        // After the switch the new file is read from position 0.
        assert_eq!(reader.on_modify(), vec!["{\"first\":2}".to_string()]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_rotate_drains_a_backlog_in_bounded_chunks() {
        // A reader far behind at the hourly rotation (statuses backlog during a
        // flood) must hand the old file's tail over one bounded chunk at a
        // time - the old on_create collected the whole tail in one Vec.
        let dir = test_dir("rotate_backlog");
        let old = dir.join("0");
        let new = dir.join("1");
        append(&old, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&old);

        let line = format!("{{\"pad\":\"{}\"}}\n", "x".repeat(1000));
        let n_lines = 3 * READ_CHUNK_BYTES as usize / line.len();
        append(&old, &line.repeat(n_lines));
        append(&new, "{\"first\":2}\n");

        let (mut batches, mut lines_seen, mut largest) = (0_usize, 0_usize, 0_usize);
        assert!(reader.rotate_to(&new, &mut |lines| {
            batches += 1;
            lines_seen += lines.len();
            largest = largest.max(lines.iter().map(|l| l.len() + 1).sum());
            true
        }));
        assert_eq!(lines_seen, n_lines, "every line of the old file's tail is delivered");
        assert!(batches >= 3, "the tail arrives in chunks, got {batches} batch(es)");
        assert!(largest <= READ_CHUNK_BYTES as usize + line.len(), "a batch is at most one chunk (+ a carried partial)");
        assert_eq!(reader.on_modify(), vec!["{\"first\":2}".to_string()]);

        // A closed channel stops the drain at once and is reported.
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&new);
        append(&new, "{\"more\":3}\n");
        assert!(!reader.rotate_to(&old, &mut |_| false));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_rotate_drains_past_a_chunk_without_a_complete_line() {
        // The drain used to stop at the first chunk that yielded no line - a
        // line longer than a chunk, or a chunk of discarded garbage - and
        // abandoned whatever followed it in the old file.
        let dir = test_dir("rotate_long_line");
        let old = dir.join("0");
        let new = dir.join("1");
        append(&old, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&old);

        let long = "x".repeat(READ_CHUNK_BYTES as usize + 1024);
        append(&old, &format!("{{\"long\":\"{long}\"}}\n{{\"after\":1}}\n"));
        append(&new, "{\"first\":2}\n");

        let mut got = Vec::new();
        assert!(reader.rotate_to(&new, &mut |lines| {
            got.extend(lines);
            true
        }));
        assert_eq!(got.len(), 2, "the long line and the one after it are both delivered");
        assert_eq!(got[1], "{\"after\":1}");
        assert_eq!(reader.on_modify(), vec!["{\"first\":2}".to_string()]);
        assert!(!reader.take_desynced());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_rotate_flags_an_unreadable_tail_and_an_unterminated_line() {
        let dir = test_dir("rotate_loss");
        let (old, new) = (dir.join("0"), dir.join("1"));
        append(&old, "");
        append(&new, "{\"first\":2}\n");

        // An unterminated last line in the old file is lost data.
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&old);
        append(&old, "{\"ok\":1}\n{\"cut\":");
        let mut got = Vec::new();
        assert!(reader.rotate_to(&new, &mut |lines| {
            got.extend(lines);
            true
        }));
        assert_eq!(got, vec!["{\"ok\":1}".to_string()]);
        assert!(reader.take_desynced(), "an unterminated last line is flagged");
        assert_eq!(reader.on_modify(), vec!["{\"first\":2}".to_string()]);

        // A tail that cannot be read (here: the tracked path became a
        // directory, so the open/read fails while its size says "more") must
        // not pass for the end of the file.
        let odd = dir.join("2");
        std::fs::create_dir_all(&odd).unwrap();
        let mut reader = FileReader::new(dir.clone());
        reader.current_path = Some(odd);
        reader.file_position = 0;
        let mut calls = 0;
        assert!(reader.rotate_to(&new, &mut |_| {
            calls += 1;
            true
        }));
        assert_eq!(calls, 0);
        assert!(reader.take_desynced(), "an unreadable tail is flagged, not dropped silently");
        assert_eq!(reader.current_path.as_ref(), Some(&new), "and the reader still moves on");

        // A clean rotation flags nothing.
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&old);
        assert!(reader.rotate_to(&new, &mut |_| true));
        assert!(!reader.take_desynced());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Receive lines until `n` arrived or 10 s passed.
    fn recv_lines(rx: &mut tokio::sync::mpsc::Receiver<FileEvent>, n: usize) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut got = Vec::new();
        while got.len() < n && Instant::now() < deadline {
            match rx.try_recv() {
                Ok(FileEvent::OrderStatus(l) | FileEvent::OrderDiff(l) | FileEvent::Fill(l)) => got.push(l),
                Ok(other) => panic!("unexpected event {other:?}"),
                Err(_) => thread::sleep(Duration::from_millis(2)),
            }
        }
        got
    }

    #[test]
    fn test_watcher_tails_and_rotates_each_line_exactly_once() {
        // The whole thread, on real files: live from the end of the newest
        // file, every appended line once and in order, across a rotation whose
        // new file already has content when it is noticed, and with a consumer
        // that is slower than the writer (a 4-slot channel: the watcher parks).
        let dir = test_dir("tail_loop");
        let day = dir.join("hourly").join("20260101");
        std::fs::create_dir_all(&day).unwrap();
        append(&day.join("0"), "{\"old\":0}\n");

        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let last = Arc::new(AtomicU64::new(0));
        let _handle = spawn_file_watcher(EventSource::Fills, dir.clone(), tx, last.clone(), 0);
        thread::sleep(Duration::from_millis(100)); // let it start tracking at the end of "0"

        let mut expect = Vec::new();
        for i in 0..50 {
            let line = format!("{{\"a\":{i}}}");
            append(&day.join("0"), &format!("{line}\n"));
            expect.push(line);
        }
        thread::sleep(Duration::from_millis(30)); // mtime ticks are coarse: make "1" strictly newer
        for i in 0..50 {
            let line = format!("{{\"b\":{i}}}");
            append(&day.join("1"), &format!("{line}\n"));
            expect.push(line);
        }
        assert_eq!(recv_lines(&mut rx, expect.len()), expect);
        assert!(last.load(AtomicOrdering::Relaxed) > 0, "the health timestamp follows the sends");

        // Nothing is re-sent after the rotation, and the new file keeps flowing.
        append(&day.join("1"), "{\"c\":0}\n");
        assert_eq!(recv_lines(&mut rx, 1), vec!["{\"c\":0}".to_string()]);
        thread::sleep(Duration::from_millis(100));
        assert!(rx.try_recv().is_err(), "no duplicates");
        drop(rx); // the watcher exits on its next send
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_malformed_terminated_line_is_discarded_not_buffered() {
        // Regression: a newline-TERMINATED line failing the JSON shape check
        // used to be stored into `partial_line` as if it were a partial tail,
        // then got prepended to the next read - corrupting the next valid line
        // too. It must be discarded (flagging desync) and later lines kept.
        let dir = test_dir("malformed_mid");
        let path = dir.join("0");
        append(&path, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&path);

        append(&path, "{\"a\":1}\ngarbage\n{\"b\":2}\n");
        let lines = reader.on_modify();
        assert_eq!(lines, vec!["{\"a\":1}".to_string(), "{\"b\":2}".to_string()]);
        assert!(reader.take_desynced(), "a discarded complete line is data loss");

        // The garbage must NOT contaminate the next read.
        append(&path, "{\"c\":3}\n");
        assert_eq!(reader.on_modify(), vec!["{\"c\":3}".to_string()]);
        assert!(!reader.take_desynced());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_catchup_backlog_drained_in_bounded_chunks() {
        // A backlog larger than READ_CHUNK_BYTES must be drained one chunk per
        // on_modify call (never materialized whole), with the line split at
        // the chunk boundary surviving via partial_line. The second line is
        // multi-byte on purpose: the boundary lands mid-character, which the
        // byte-based buffering must tolerate (a String read would fail).
        let dir = test_dir("chunked_catchup");
        let path = dir.join("0");
        append(&path, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&path);

        let ascii = "x".repeat(6 * 1024 * 1024); // even length: boundary is odd within the é-run
        let multibyte = "é".repeat(2 * 1024 * 1024);
        append(&path, &format!("{{\"a\":\"{ascii}\"}}\n{{\"b\":\"{multibyte}\"}}\n"));

        let first = reader.on_modify();
        assert_eq!(first.len(), 1, "first chunk yields only the first complete line");
        assert!(first[0].starts_with("{\"a\""));
        let second = reader.on_modify();
        assert_eq!(second.len(), 1, "the split line completes on the next chunk");
        assert!(second[0].starts_with("{\"b\"") && second[0].contains('é'));
        assert!(reader.on_modify().is_empty(), "backlog fully drained");
        assert!(!reader.take_desynced(), "a chunked catch-up is not data loss");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_partial_line_overflow_sets_desynced() {
        let dir = test_dir("overflow");
        let path = dir.join("0");
        append(&path, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&path);

        // A single unterminated line larger than the cap must be discarded and
        // flagged as data loss (the listener re-syncs the book on this signal).
        // It arrives across several bounded READ_CHUNK_BYTES reads; the cap
        // trips once the buffered partial exceeds MAX_PARTIAL_LINE_BYTES.
        let huge = "{".repeat(MAX_PARTIAL_LINE_BYTES + 2);
        append(&path, &huge);
        let mut desynced = false;
        for _ in 0..8 {
            assert!(reader.on_modify().is_empty(), "an unterminated line never yields lines");
            if reader.take_desynced() {
                desynced = true;
                break;
            }
        }
        assert!(desynced, "discarding buffered data must flag a desync");
        assert!(!reader.take_desynced(), "the flag is drained by take_desynced");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_check_for_newer_file_fails_over_when_tracked_file_vanishes() {
        let dir = test_dir("ghost");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let live = day.join("0");
        append(&live, "{\"a\":1}\n");

        // Track a transient path that then disappears (e.g. a stray entry a
        // node upgrade briefly created in the streaming dir).
        let ghost = dir.join("20240101");
        append(&ghost, "");
        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&ghost);
        std::fs::remove_file(&ghost).unwrap();

        // Without the vanished-file arm this returns None forever (mtime
        // comparison needs both files to exist) and the reader never leaves
        // the ghost path.
        assert_eq!(reader.check_for_newer_file(), Some(live));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_check_for_newer_file_keeps_current_when_it_is_the_newest() {
        let dir = test_dir("keep_current");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let live = day.join("0");
        append(&live, "{\"a\":1}\n");

        let mut reader = FileReader::new(dir.clone());
        reader.start_tracking(&live);
        assert_eq!(reader.check_for_newer_file(), None, "still the newest existing file");
        std::fs::remove_dir_all(&dir).ok();
    }

    // ==================== Startup backfill ====================

    fn bn_line(height: u64) -> String {
        format!("{{\"block_number\":{height},\"events\":[]}}")
    }

    #[test]
    fn test_extract_block_number() {
        assert_eq!(extract_block_number(r#"{"local_time":"t","block_time":"t","block_number":123,"events":[]}"#), Some(123));
        assert_eq!(extract_block_number(r#"{"block_number": 7}"#), Some(7), "whitespace after the colon is fine");
        assert_eq!(extract_block_number(r#"{"height":9}"#), None);
        assert_eq!(extract_block_number(r#"{"block_number":"x"}"#), None);
        assert_eq!(extract_block_number(""), None);
    }

    #[test]
    fn test_backfill_emits_lines_above_floor_and_cuts_for_live_tracking() {
        let dir = test_dir("backfill_floor");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("0");
        append(&path, &format!("{}\n{}\n{}\n", bn_line(5), bn_line(10), bn_line(15)));

        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(10, &mut |line| {
            emitted.push(line);
            true
        }));
        // Only the line above the floor; <=10 is covered by the snapshot.
        assert_eq!(emitted, vec![bn_line(15)]);
        assert!(!reader.take_desynced());

        // Live tracking continues exactly at the cut: a fresh append is the next
        // and only thing on_modify returns (no skip, no double-read).
        append(&path, &format!("{}\n", bn_line(20)));
        assert_eq!(reader.on_modify(), vec![bn_line(20)]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_bisects_a_large_file_to_the_floor() {
        // 200k lines (~6 MB): the bisection must land on the floor exactly,
        // whatever padding the lines carry, and read nothing below it.
        let dir = test_dir("backfill_bisect");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("0");
        let mut body = String::new();
        for h in 1..=200_000_u64 {
            let pad = "x".repeat((h % 37) as usize);
            body.push_str(&format!("{{\"block_number\":{h},\"pad\":\"{pad}\"}}\n"));
        }
        append(&path, &body);
        for floor in [0_u64, 1, 99_999, 199_999, 200_000] {
            let mut file = File::open(&path).unwrap();
            let off = first_line_above(&mut file, floor).unwrap();
            let rest = &body[off as usize..];
            let first = extract_block_number(rest.lines().next().unwrap_or("")).unwrap_or(u64::MAX);
            assert!(first <= floor + 1, "floor {floor}: started at {first}");
            assert!(off == 0 || floor + 1 - first <= 200_000, "sanity");
            let mut reader = FileReader::new(dir.clone());
            let mut n = 0_u64;
            assert!(reader.backfill_and_track(floor, &mut |line| {
                assert!(extract_block_number(&line).unwrap() > floor);
                n += 1;
                true
            }));
            assert_eq!(n, 200_000 - floor.min(200_000), "floor {floor}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_walks_back_into_older_file_until_floor() {
        let dir = test_dir("backfill_walk");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        // Older file straddles the floor; newer file is entirely above it.
        let older = day.join("0");
        append(&older, &format!("{}\n{}\n", bn_line(8), bn_line(15)));
        thread::sleep(Duration::from_millis(20)); // distinct mtimes
        let newer = day.join("1");
        append(&newer, &format!("{}\n{}\n", bn_line(20), bn_line(30)));

        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(10, &mut |line| {
            emitted.push(line);
            true
        }));
        // Oldest-first ordering, floor-filtered across both files.
        assert_eq!(emitted, vec![bn_line(15), bn_line(20), bn_line(30)]);
        assert!(!reader.take_desynced());

        // Live tracking is on the NEWER file, positioned at its end.
        append(&newer, &format!("{}\n", bn_line(31)));
        assert_eq!(reader.on_modify(), vec![bn_line(31)]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_leaves_partial_tail_for_live_tracking() {
        let dir = test_dir("backfill_partial");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("0");
        // Complete line above the floor + an unterminated tail.
        append(&path, &format!("{}\n{{\"block_number\":2", bn_line(15)));

        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(10, &mut |line| {
            emitted.push(line);
            true
        }));
        assert_eq!(emitted, vec![bn_line(15)], "the partial tail must not be emitted");

        // Completing the tail makes live tracking deliver the whole line intact.
        append(&path, "0,\"events\":[]}\n");
        assert_eq!(reader.on_modify(), vec![bn_line(20)]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_keeps_lines_with_unparseable_height() {
        // Height extraction is an optimization; a line it can't read must be
        // kept (the exact filter happens at replay, after a full parse).
        let dir = test_dir("backfill_unparseable");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        let path = day.join("0");
        append(&path, "{\"no_height\":true}\n");

        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(10, &mut |line| {
            emitted.push(line);
            true
        }));
        assert_eq!(emitted, vec!["{\"no_height\":true}".to_string()]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_caps_file_walk_and_flags_desync() {
        let dir = test_dir("backfill_cap");
        let day = dir.join("hourly").join("20240101");
        std::fs::create_dir_all(&day).unwrap();
        // Five files, every one entirely above the floor: the walk must stop at
        // the cap and flag a desync (snapshot source pathologically stale).
        for (i, h) in [10u64, 20, 30, 40, 50].iter().enumerate() {
            append(&day.join(i.to_string()), &format!("{}\n", bn_line(*h)));
            thread::sleep(Duration::from_millis(15));
        }

        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(1, &mut |line| {
            emitted.push(line);
            true
        }));
        // The four newest files are streamed (oldest of them first).
        assert_eq!(emitted, vec![bn_line(20), bn_line(30), bn_line(40), bn_line(50)]);
        assert!(reader.take_desynced(), "an out-of-cap walk means lost data and must trigger a re-sync");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn test_backfill_with_no_files_is_a_noop() {
        let dir = test_dir("backfill_empty");
        std::fs::create_dir_all(dir.join("hourly")).unwrap();
        let mut reader = FileReader::new(dir.clone());
        let mut emitted = Vec::new();
        assert!(reader.backfill_and_track(10, &mut |line| {
            emitted.push(line);
            true
        }));
        assert!(emitted.is_empty());
        assert!(reader.current_path.is_none(), "the tail loop picks up the first file that appears");
        std::fs::remove_dir_all(&dir).ok();
    }
}
