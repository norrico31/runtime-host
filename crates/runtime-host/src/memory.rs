use std::{
    fs, io, ptr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use wasmtime::{LinearMemory, MemoryCreator, Result as WasmtimeResult};

pub(crate) const WASM_PAGE_SIZE: usize = 64 * 1024;

const LINUX_PAGE_SIZE: usize = 4 * 1024;

#[derive(Debug, Clone)]
pub struct ReclaimedRange {
    pub offset: usize,
    pub length: usize,
    pub page_count: usize,
}

#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    pub current_bytes: usize,
    pub capacity_bytes: usize,
    pub reclaimed_bytes: usize,
}

#[derive(Debug)]
pub struct ReclaimFailure {
    pub error: String,
    pub reclaimed_ranges: Vec<ReclaimedRange>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageState {
    Reserved,
    Allocated,
    Reclaimable,
    Reclaimed,
}

pub struct MemoryRecord {
    base: AtomicUsize,
    current_bytes: AtomicUsize,
    minimum_bytes: usize,
    capacity_bytes: usize,
    mapping_len: usize,
    reclaimed_bytes: AtomicUsize,
    pages: Mutex<Vec<PageState>>,
}

impl MemoryRecord {
    fn new(
        base: *mut u8,
        current_bytes: usize,
        minimum_bytes: usize,
        capacity_bytes: usize,
        mapping_len: usize,
    ) -> Self {
        let page_count = capacity_bytes / LINUX_PAGE_SIZE;
        let committed_pages = current_bytes / LINUX_PAGE_SIZE;

        let mut pages = vec![PageState::Reserved; page_count];

        for page in pages.iter_mut().take(committed_pages) {
            *page = PageState::Allocated;
        }

        Self {
            base: AtomicUsize::new(base as usize),
            current_bytes: AtomicUsize::new(current_bytes),
            minimum_bytes,
            capacity_bytes,
            mapping_len,
            reclaimed_bytes: AtomicUsize::new(0),
            pages: Mutex::new(pages),
        }
    }

    pub fn snapshot(&self) -> MemorySnapshot {
        MemorySnapshot {
            current_bytes: self.current_bytes.load(Ordering::Acquire),
            capacity_bytes: self.capacity_bytes,
            reclaimed_bytes: self.reclaimed_bytes.load(Ordering::Acquire),
        }
    }

    pub fn base_address(&self) -> usize {
        self.base.load(Ordering::Acquire)
    }

    pub fn current_bytes(&self) -> usize {
        self.current_bytes.load(Ordering::Acquire)
    }

    pub fn reclaimable_tail_shrink_target(&self) -> Option<usize> {
        let current_bytes = self.current_bytes();

        if current_bytes <= self.minimum_bytes || current_bytes % WASM_PAGE_SIZE != 0 {
            return None;
        }

        let pages = self.pages.lock().unwrap();
        let current_page_count = current_bytes / LINUX_PAGE_SIZE;

        if current_page_count > pages.len() {
            return None;
        }

        let mut tail_start_page = current_page_count;

        while tail_start_page > 0 {
            if matches!(
                pages[tail_start_page - 1],
                PageState::Reclaimable | PageState::Reclaimed
            ) {
                tail_start_page -= 1;
            } else {
                break;
            }
        }

        if tail_start_page == current_page_count {
            return None;
        }

        let safe_tail_start_bytes = tail_start_page * LINUX_PAGE_SIZE;

        // Shrinking must start at or after the first safe page.
        let aligned_target_bytes = safe_tail_start_bytes.div_ceil(WASM_PAGE_SIZE) * WASM_PAGE_SIZE;

        let minimum_bytes = self.minimum_bytes.div_ceil(WASM_PAGE_SIZE) * WASM_PAGE_SIZE;

        let target_bytes = aligned_target_bytes.max(minimum_bytes);

        if target_bytes >= current_bytes {
            return None;
        }

        let first_page = target_bytes / LINUX_PAGE_SIZE;

        let tail_is_safe = pages[first_page..current_page_count]
            .iter()
            .all(|state| matches!(state, PageState::Reclaimable | PageState::Reclaimed));

        if !tail_is_safe {
            return None;
        }

        Some(target_bytes)
    }

    fn validate_range(&self, offset: usize, length: usize) -> Result<(usize, usize), String> {
        if length == 0 {
            return Err("memory range must not be empty".into());
        }

        if offset % LINUX_PAGE_SIZE != 0 || length % LINUX_PAGE_SIZE != 0 {
            return Err("offset and length must be 4 KiB aligned".into());
        }

        let end = offset
            .checked_add(length)
            .ok_or_else(|| "memory range overflow".to_string())?;

        let current = self.current_bytes.load(Ordering::Acquire);

        if end > current {
            return Err("memory range exceeds committed memory".into());
        }

        Ok((offset / LINUX_PAGE_SIZE, end / LINUX_PAGE_SIZE))
    }

    /// Marks a page range as guest-allocator-owned free memory.
    ///
    /// The caller must ensure the guest will not access this range
    /// until it is marked allocated again.
    pub fn mark_reclaimable(&self, offset: usize, length: usize) -> Result<(), String> {
        let (start, end) = self.validate_range(offset, length)?;
        let mut pages = self.pages.lock().unwrap();

        for page in start..end {
            if pages[page] != PageState::Allocated {
                return Err(format!("page {} is not currently allocated", page));
            }
        }

        for page in start..end {
            pages[page] = PageState::Reclaimable;
        }

        Ok(())
    }

    /// Marks a previously released page range as allocated again.
    ///
    /// Returns true only when every page was physically reclaimed.
    pub fn mark_allocated(&self, offset: usize, length: usize) -> Result<bool, String> {
        let (start, end) = self.validate_range(offset, length)?;
        let mut pages = self.pages.lock().unwrap();

        let first_state = pages[start];

        if !matches!(first_state, PageState::Reclaimed | PageState::Reclaimable) {
            return Err("memory range is not available for allocation".into());
        }

        for page in start..end {
            if pages[page] != first_state {
                return Err("memory range contains mixed page states".into());
            }
        }

        let all_reclaimed = first_state == PageState::Reclaimed;

        for page in start..end {
            pages[page] = PageState::Allocated;
        }

        Ok(all_reclaimed)
    }

    /// Discards only pages explicitly marked reclaimable.
    ///
    /// SAFETY:
    /// The caller must guarantee that:
    /// - The guest is not executing.
    /// - No host or guest code is accessing these pages.
    /// - The guest allocator has confirmed that the pages are free.
    /// - The range will not be accessed until it is allocated again.
    pub unsafe fn reclaim_reclaimable_pages(&self) -> Result<Vec<ReclaimedRange>, ReclaimFailure> {
        unsafe {
            self.reclaim_reclaimable_pages_with(|address, length| {
                let result = libc::madvise(address.cast(), length, libc::MADV_DONTNEED);

                if result != 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            })
        }
    }

    /// Internal implementation with an injectable discard operation.
    /// The injected operation is used by deterministic failure-path tests.
    unsafe fn reclaim_reclaimable_pages_with<F>(
        &self,
        mut discard: F,
    ) -> Result<Vec<ReclaimedRange>, ReclaimFailure>
    where
        F: FnMut(*mut u8, usize) -> io::Result<()>,
    {
        let base = self.base.load(Ordering::Acquire);

        if base == 0 {
            return Err(ReclaimFailure {
                error: "memory mapping has been released".into(),
                reclaimed_ranges: Vec::new(),
            });
        }

        let mut pages = self.pages.lock().map_err(|_| ReclaimFailure {
            error: "memory page-state mutex poisoned".into(),
            reclaimed_ranges: Vec::new(),
        })?;

        let mut reclaimed_ranges = Vec::new();
        let mut reclaimed_bytes = 0usize;
        let mut index = 0usize;

        while index < pages.len() {
            if pages[index] != PageState::Reclaimable {
                index += 1;
                continue;
            }

            let start = index;

            while index < pages.len() && pages[index] == PageState::Reclaimable {
                index += 1;
            }

            let end = index;
            let offset = start * LINUX_PAGE_SIZE;
            let length = (end - start) * LINUX_PAGE_SIZE;
            let address = unsafe { (base as *mut u8).add(offset) };

            if let Err(err) = discard(address, length) {
                if reclaimed_bytes > 0 {
                    self.reclaimed_bytes
                        .fetch_add(reclaimed_bytes, Ordering::AcqRel);
                }

                return Err(ReclaimFailure {
                    error: format!("madvise(MADV_DONTNEED) failed: {err}"),
                    reclaimed_ranges,
                });
            }

            for page in start..end {
                pages[page] = PageState::Reclaimed;
            }

            reclaimed_bytes += length;

            reclaimed_ranges.push(ReclaimedRange {
                offset,
                length,
                page_count: end - start,
            });
        }

        self.reclaimed_bytes
            .fetch_add(reclaimed_bytes, Ordering::AcqRel);

        Ok(reclaimed_ranges)
    }

    pub fn resident_bytes(&self) -> io::Result<usize> {
        let base = self.base.load(Ordering::Acquire);
        let current = self.current_bytes.load(Ordering::Acquire);

        if base == 0 || current == 0 {
            return Ok(0);
        }

        if current % LINUX_PAGE_SIZE != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "linear memory size is not Linux-page aligned",
            ));
        }

        let page_count = current / LINUX_PAGE_SIZE;
        let mut residency = vec![0u8; page_count];

        let result = unsafe {
            libc::mincore(
                base as *mut libc::c_void,
                current,
                residency.as_mut_ptr() as *mut libc::c_uchar,
            )
        };

        if result != 0 {
            return Err(io::Error::last_os_error());
        }

        let resident_pages = residency.iter().filter(|page| (**page & 1) != 0).count();

        Ok(resident_pages * LINUX_PAGE_SIZE)
    }

    pub fn minimum_bytes(&self) -> usize {
        self.minimum_bytes
    }
}

pub struct MemoryRegistry {
    memories: Mutex<Vec<Weak<MemoryRecord>>>,
}

impl MemoryRegistry {
    pub fn new() -> Self {
        Self {
            memories: Mutex::new(Vec::new()),
        }
    }

    fn register(&self, memory: &Arc<MemoryRecord>) {
        let mut memories = self.memories.lock().unwrap();

        memories.retain(|entry| entry.strong_count() > 0);
        memories.push(Arc::downgrade(memory));
    }

    pub fn snapshots(&self) -> Vec<MemorySnapshot> {
        let mut memories = self.memories.lock().unwrap();

        let snapshots = memories
            .iter()
            .filter_map(Weak::upgrade)
            .map(|memory| memory.snapshot())
            .collect();

        memories.retain(|entry| entry.strong_count() > 0);

        snapshots
    }

    pub fn records(&self) -> Vec<Arc<MemoryRecord>> {
        let mut memories = self.memories.lock().unwrap();

        let records = memories.iter().filter_map(Weak::upgrade).collect();

        memories.retain(|entry| entry.strong_count() > 0);

        records
    }
}

pub struct RuntimeMemoryCreator {
    registry: Arc<MemoryRegistry>,
}

impl RuntimeMemoryCreator {
    pub fn new(registry: Arc<MemoryRegistry>) -> Self {
        Self { registry }
    }
}

unsafe impl Send for RuntimeMemoryCreator {}
unsafe impl Sync for RuntimeMemoryCreator {}

unsafe impl MemoryCreator for RuntimeMemoryCreator {
    fn new_memory(
        &self,
        request: &wasmtime::MemoryRequest<'_>,
    ) -> Result<Box<dyn LinearMemory>, wasmtime::Error> {
        let minimum = request.minimum();
        let maximum = request.maximum();
        let reserved_size_in_bytes = request.reserved_size_in_bytes();
        let guard_size_in_bytes = request.guard_size_in_bytes();

        // A zero reservation means use the declared maximum, if any.
        let capacity = if reserved_size_in_bytes > 0 {
            reserved_size_in_bytes
        } else {
            maximum.unwrap_or(minimum)
        };

        if capacity < minimum {
            return Err(wasmtime::Error::msg(
                "memory reservation is smaller than minimum",
            ));
        }

        if capacity % LINUX_PAGE_SIZE != 0
            || minimum % LINUX_PAGE_SIZE != 0
            || guard_size_in_bytes % LINUX_PAGE_SIZE != 0
        {
            return Err(wasmtime::Error::msg("memory sizes must be 4 KiB aligned"));
        }

        let mapping_len = capacity
            .checked_add(guard_size_in_bytes)
            .ok_or_else(|| wasmtime::Error::msg("memory mapping size overflow"))?;

        if mapping_len == 0 {
            return Err(wasmtime::Error::msg("memory mapping size must be non-zero"));
        }

        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                mapping_len,
                libc::PROT_NONE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };

        if mapping == libc::MAP_FAILED {
            return Err(wasmtime::Error::msg(io::Error::last_os_error().to_string()));
        }

        let base = mapping.cast::<u8>();

        if minimum > 0 {
            let result =
                unsafe { libc::mprotect(base.cast(), minimum, libc::PROT_READ | libc::PROT_WRITE) };

            if result != 0 {
                let error = io::Error::last_os_error();

                unsafe {
                    libc::munmap(mapping, mapping_len);
                }

                return Err(wasmtime::Error::msg(error.to_string()));
            }
        }

        let record = Arc::new(MemoryRecord::new(
            base,
            minimum,
            minimum,
            capacity,
            mapping_len,
        ));

        self.registry.register(&record);

        Ok(Box::new(LinuxLinearMemory { record }))
    }
}

pub struct LinuxLinearMemory {
    record: Arc<MemoryRecord>,
}

unsafe impl Send for LinuxLinearMemory {}
unsafe impl Sync for LinuxLinearMemory {}

unsafe impl LinearMemory for LinuxLinearMemory {
    fn byte_size(&self) -> usize {
        self.record.current_bytes.load(Ordering::Acquire)
    }

    fn byte_capacity(&self) -> usize {
        self.record.capacity_bytes
    }

    fn grow_to(&mut self, new_size: usize) -> WasmtimeResult<()> {
        let current = self.byte_size();

        if new_size < current {
            return Err(wasmtime::Error::msg("grow_to cannot shrink linear memory"));
        }

        if new_size > self.record.capacity_bytes {
            return Err(wasmtime::Error::msg("linear memory reservation exceeded"));
        }

        if new_size == current {
            return Ok(());
        }

        if new_size % WASM_PAGE_SIZE != 0 {
            return Err(wasmtime::Error::msg(
                "new memory size must be 64 KiB aligned",
            ));
        }

        let base = self.record.base.load(Ordering::Acquire);

        if base == 0 {
            return Err(wasmtime::Error::msg("linear memory has been released"));
        }

        let address = unsafe { (base as *mut u8).add(current) };

        let length = new_size - current;

        let result =
            unsafe { libc::mprotect(address.cast(), length, libc::PROT_READ | libc::PROT_WRITE) };

        if result != 0 {
            return Err(io::Error::last_os_error().into());
        }

        let first_page = current / LINUX_PAGE_SIZE;
        let last_page = new_size / LINUX_PAGE_SIZE;

        {
            let mut pages = self.record.pages.lock().unwrap();

            for page in first_page..last_page {
                pages[page] = PageState::Allocated;
            }
        }

        self.record.current_bytes.store(new_size, Ordering::Release);

        Ok(())
    }

    unsafe fn shrink_to(&mut self, new_size: usize) -> WasmtimeResult<()> {
        let current = self.byte_size();

        if new_size > current {
            return Err(wasmtime::Error::msg(
                "new memory size exceeds current memory size",
            ));
        }

        if new_size < self.record.minimum_bytes {
            return Err(wasmtime::Error::msg(
                "new memory size is below the declared minimum",
            ));
        }

        if new_size % WASM_PAGE_SIZE != 0 {
            return Err(wasmtime::Error::msg(
                "new memory size must be 64 KiB aligned",
            ));
        }

        if new_size == current {
            return Ok(());
        }

        let base = self.record.base.load(Ordering::Acquire);

        if base == 0 {
            return Err(wasmtime::Error::msg("linear memory has been released"));
        }

        let length = current - new_size;
        let address = unsafe { (base as *mut u8).add(new_size) };

        // Keep page-state updates serialized with reclaim operations.
        let mut pages = self.record.pages.lock().unwrap();

        let first_page = new_size / LINUX_PAGE_SIZE;
        let last_page = current / LINUX_PAGE_SIZE;

        if pages[first_page..last_page]
            .iter()
            .any(|state| !matches!(state, PageState::Reclaimable | PageState::Reclaimed))
        {
            return Err(wasmtime::Error::msg(
                "cannot shrink memory: tail contains pages not confirmed free by guest allocator",
            ));
        }

        // Discard the physical anonymous pages before making the range
        // inaccessible. This ensures that future growth observes zeroes.
        let madvise_result = unsafe { libc::madvise(address.cast(), length, libc::MADV_DONTNEED) };

        if madvise_result != 0 {
            return Err(io::Error::last_os_error().into());
        }

        // Remove guest access to the logically shrunk tail.
        let mprotect_result = unsafe { libc::mprotect(address.cast(), length, libc::PROT_NONE) };

        if mprotect_result != 0 {
            // MADV_DONTNEED succeeded, so the pages have been discarded,
            // but remain accessible because mprotect failed.
            for page in first_page..last_page {
                pages[page] = PageState::Allocated;
            }

            self.record
                .reclaimed_bytes
                .fetch_add(length, Ordering::AcqRel);

            return Err(io::Error::last_os_error().into());
        }

        // The removed range is now inaccessible and reserved again.
        for page in first_page..last_page {
            pages[page] = PageState::Reserved;
        }

        self.record
            .reclaimed_bytes
            .fetch_add(length, Ordering::AcqRel);

        self.record.current_bytes.store(new_size, Ordering::Release);

        Ok(())
    }

    fn as_ptr(&self) -> *mut u8 {
        self.record.base.load(Ordering::Acquire) as *mut u8
    }
}

impl Drop for LinuxLinearMemory {
    fn drop(&mut self) {
        let base = self.record.base.swap(0, Ordering::AcqRel);

        if base != 0 {
            unsafe {
                libc::munmap(base as *mut libc::c_void, self.record.mapping_len);
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ProcessMemorySnapshot {
    pub rss_bytes: usize,
    pub pss_bytes: usize,
    pub private_clean_bytes: usize,
    pub private_dirty_bytes: usize,
    pub shared_clean_bytes: usize,
    pub shared_dirty_bytes: usize,
}

pub fn read_process_memory_snapshot() -> io::Result<ProcessMemorySnapshot> {
    let contents = fs::read_to_string("/proc/self/smaps_rollup")?;
    let mut snapshot = ProcessMemorySnapshot::default();

    for line in contents.lines() {
        let mut parts = line.split_whitespace();

        let Some(key) = parts.next() else {
            continue;
        };

        let Some(value) = parts.next() else {
            continue;
        };

        let Ok(kib) = value.parse::<usize>() else {
            continue;
        };

        let bytes = kib * 1024;

        match key {
            "Rss:" => snapshot.rss_bytes = bytes,
            "Pss:" => snapshot.pss_bytes = bytes,
            "Private_Clean:" => snapshot.private_clean_bytes = bytes,
            "Private_Dirty:" => snapshot.private_dirty_bytes = bytes,
            "Shared_Clean:" => snapshot.shared_clean_bytes = bytes,
            "Shared_Dirty:" => snapshot.shared_dirty_bytes = bytes,
            _ => {}
        }
    }

    Ok(snapshot)
}

#[cfg(test)]
mod reclaim_tests {
    use super::*;
    use std::mem;

    #[test]
    fn linux_madvise_reclaim_probe() {
        const ARENA_SIZE: usize = 64 * 1024 * 1024;
        const PAGE_SIZE: usize = 4096;

        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                ARENA_SIZE,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };

        assert_ne!(mapping, libc::MAP_FAILED);

        let base = mapping.cast::<u8>();

        // Populate every 4 KiB page.
        for offset in (0..ARENA_SIZE).step_by(PAGE_SIZE) {
            unsafe {
                base.add(offset).write_volatile(0xA5);
            }
        }

        let before =
            read_process_memory_snapshot().expect("failed to read smaps_rollup before reclaim");

        // Discard the populated anonymous pages.
        let result = unsafe { libc::madvise(mapping, ARENA_SIZE, libc::MADV_DONTNEED) };

        assert_eq!(result, 0, "madvise failed: {}", io::Error::last_os_error());

        let after =
            read_process_memory_snapshot().expect("failed to read smaps_rollup after reclaim");

        // Anonymous private pages must read back as zero.
        let mut zero_pages = 0usize;

        for offset in (0..ARENA_SIZE).step_by(PAGE_SIZE) {
            let value = unsafe { base.add(offset).read_volatile() };

            assert_eq!(value, 0, "page at offset {} was not zero-filled", offset);

            zero_pages += 1;
        }

        println!("\n===== LINUX MEMORY RECLAIM TEST =====");
        println!("Arena size:       {} MiB", ARENA_SIZE / 1024 / 1024);
        println!("Pages:            {}", zero_pages);
        println!("RSS before:       {} KiB", before.rss_bytes / 1024);
        println!("RSS after:        {} KiB", after.rss_bytes / 1024);
        println!(
            "RSS difference:   {} KiB",
            before.rss_bytes.saturating_sub(after.rss_bytes) / 1024
        );
        println!("PSS before:       {} KiB", before.pss_bytes / 1024);
        println!("PSS after:        {} KiB", after.pss_bytes / 1024);
        println!("Zero verification: PASSED");
        println!("====================================\n");

        unsafe {
            libc::munmap(mapping, ARENA_SIZE);
        }

        let _ = mem::size_of::<usize>();
    }
}

#[test]
fn memory_record_page_reclamation() {
    const SIZE: usize = 64 * 1024 * 1024;
    const PAGE: usize = 4096;

    let mapping = unsafe {
        libc::mmap(
            ptr::null_mut(),
            SIZE,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };

    assert_ne!(mapping, libc::MAP_FAILED);

    let base = mapping.cast::<u8>();

    for offset in (0..SIZE).step_by(PAGE) {
        unsafe {
            base.add(offset).write_volatile(0xA5);
        }
    }

    let record = MemoryRecord::new(base, SIZE, SIZE, SIZE, SIZE);

    let before = read_process_memory_snapshot().unwrap();

    record
        .mark_reclaimable(0, SIZE)
        .expect("failed to mark pages reclaimable");

    let reclaimed = unsafe { record.reclaim_reclaimable_pages() }.expect("page reclamation failed");

    let reclaimed_bytes: usize = reclaimed.iter().map(|range| range.length).sum();

    let after = read_process_memory_snapshot().unwrap();

    assert_eq!(reclaimed_bytes, SIZE);
    assert_eq!(record.snapshot().reclaimed_bytes, SIZE);

    for offset in (0..SIZE).step_by(PAGE) {
        assert_eq!(unsafe { base.add(offset).read_volatile() }, 0);
    }

    println!("\n===== MEMORY RECORD RECLAIM =====");
    println!("Reclaimed: {} MiB", reclaimed_bytes / 1024 / 1024);
    println!("RSS before: {} KiB", before.rss_bytes / 1024);
    println!("RSS after: {} KiB", after.rss_bytes / 1024);
    println!("PSS before: {} KiB", before.pss_bytes / 1024);
    println!("PSS after: {} KiB", after.pss_bytes / 1024);
    println!("Page access verification: PASSED");
    println!("=================================\n");

    unsafe {
        libc::munmap(mapping, SIZE);
    }
}

#[test]
fn memory_record_madvise_reduces_resident_pages() {
    use std::ptr;

    const SIZE: usize = 64 * 1024 * 1024;

    let mapping = unsafe {
        libc::mmap(
            ptr::null_mut(),
            SIZE,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };

    assert_ne!(mapping, libc::MAP_FAILED);

    let base = mapping.cast::<u8>();

    for offset in (0..SIZE).step_by(LINUX_PAGE_SIZE) {
        unsafe {
            base.add(offset).write_volatile(0xA5);
        }
    }

    let record = MemoryRecord::new(base, SIZE, SIZE, SIZE, SIZE);

    let before = record.resident_bytes().unwrap();

    assert!(
        before >= SIZE * 9 / 10,
        "expected most pages resident before reclaim: {before} bytes"
    );

    record.mark_reclaimable(0, SIZE).unwrap();

    let reclaimed = unsafe { record.reclaim_reclaimable_pages().unwrap() };

    let reclaimed_bytes: usize = reclaimed.iter().map(|range| range.length).sum();

    assert_eq!(reclaimed_bytes, SIZE);

    let after = record.resident_bytes().unwrap();

    assert!(
        after < before,
        "resident memory did not decrease: before={before}, after={after}"
    );

    assert!(
        after <= SIZE / 10,
        "too many pages remain resident after reclaim: {after} bytes"
    );

    unsafe {
        libc::munmap(mapping, SIZE);
    }
}

#[test]
fn memory_record_preserves_partial_reclaim_on_failure() {
    const PAGE: usize = 4096;
    const SIZE: usize = PAGE * 3;

    let mapping = unsafe {
        libc::mmap(
            ptr::null_mut(),
            SIZE,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };

    assert_ne!(mapping, libc::MAP_FAILED);

    let base = mapping.cast::<u8>();

    // Touch all three pages so they are backed by physical pages.
    for offset in (0..SIZE).step_by(PAGE) {
        unsafe {
            base.add(offset).write_volatile(0xA5);
        }
    }

    let record = MemoryRecord::new(base, SIZE, SIZE, SIZE, SIZE);

    // Two separate reclaimable ranges, separated by an allocated page.
    record.mark_reclaimable(0, PAGE).unwrap();
    record.mark_reclaimable(PAGE * 2, PAGE).unwrap();

    let mut discard_calls = 0usize;

    let result = unsafe {
        record.reclaim_reclaimable_pages_with(|address, length| {
            discard_calls += 1;

            if discard_calls == 2 {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }

            let result = libc::madvise(address.cast(), length, libc::MADV_DONTNEED);

            if result != 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        })
    };

    let failure = result.expect_err("second reclaim should fail");

    // Exactly two reclaim operations were attempted.
    assert_eq!(discard_calls, 2);

    // Only the first range was successfully reclaimed.
    assert_eq!(failure.reclaimed_ranges.len(), 1);
    assert_eq!(failure.reclaimed_ranges[0].offset, 0);
    assert_eq!(failure.reclaimed_ranges[0].length, PAGE);
    assert_eq!(failure.reclaimed_ranges[0].page_count, 1);

    // Successful partial progress must be reflected in accounting.
    assert_eq!(record.snapshot().reclaimed_bytes, PAGE);

    // Verify page-state transitions.
    {
        let pages = record.pages.lock().unwrap();

        assert_eq!(pages[0], PageState::Reclaimed);
        assert_eq!(pages[1], PageState::Allocated);
        assert_eq!(pages[2], PageState::Reclaimable);
    }

    // First page was discarded and reads as zero.
    assert_eq!(unsafe { base.read_volatile() }, 0);

    // Second range was never discarded.
    assert_eq!(unsafe { base.add(PAGE * 2).read_volatile() }, 0xA5);

    println!("Partial reclaim failure test: PASSED");
    println!("Successful reclaimed bytes: {PAGE}");
    println!("Failed range remains reclaimable: PASSED");

    unsafe {
        libc::munmap(mapping, SIZE);
    }
}
