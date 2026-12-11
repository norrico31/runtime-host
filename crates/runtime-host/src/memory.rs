
use std::{
    io,
    ptr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
};

use wasmtime::{
    LinearMemory,
    MemoryCreator,
    MemoryType,
    Result as WasmtimeResult,
};

const WASM_PAGE_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct MemorySnapshot {
    pub current_bytes: usize,
    pub capacity_bytes: usize,
    pub reclaimed_bytes: usize,
}

pub struct MemoryRecord {
    base: AtomicUsize,
    current_bytes: AtomicUsize,
    capacity_bytes: usize,
    mapping_len: usize,
    reclaimed_bytes: AtomicUsize,
}

impl MemoryRecord {
    fn new(
        base: *mut u8,
        current_bytes: usize,
        capacity_bytes: usize,
        mapping_len: usize,
    ) -> Self {
        Self {
            base: AtomicUsize::new(base as usize),
            current_bytes: AtomicUsize::new(current_bytes),
            capacity_bytes,
            mapping_len,
            reclaimed_bytes: AtomicUsize::new(0),
        }
    }

    pub fn snapshot(&self) -> MemorySnapshot {
        MemorySnapshot {
            current_bytes: self.current_bytes.load(Ordering::Acquire),
            capacity_bytes: self.capacity_bytes,
            reclaimed_bytes: self.reclaimed_bytes.load(Ordering::Acquire),
        }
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

        let records = memories
            .iter()
            .filter_map(Weak::upgrade)
            .collect();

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

// IMPORTANT: This is one trait implementation.
// Do not nest another `unsafe impl` inside it.
unsafe impl MemoryCreator for RuntimeMemoryCreator {
    fn new_memory(
        &self,
        _ty: MemoryType,
        minimum: usize,
        maximum: Option<usize>,
        reserved_size_in_bytes: Option<usize>,
        guard_size_in_bytes: usize,
    ) -> Result<Box<dyn LinearMemory>, String> {
        let capacity = reserved_size_in_bytes
            .or(maximum)
            .unwrap_or(minimum);

        if capacity < minimum {
            return Err(
                "memory reservation is smaller than minimum".to_string()
            );
        }

        let mapping_len = capacity
            .checked_add(guard_size_in_bytes)
            .ok_or_else(|| "memory mapping size overflow".to_string())?;

        if mapping_len == 0 {
            return Err("memory mapping size must be non-zero".to_string());
        }

        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                mapping_len,
                libc::PROT_NONE,
                libc::MAP_PRIVATE
                    | libc::MAP_ANONYMOUS
                    | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };

        if mapping == libc::MAP_FAILED {
            return Err(io::Error::last_os_error().to_string());
        }

        let base = mapping.cast::<u8>();

        if minimum > 0 {
            let result = unsafe {
                libc::mprotect(
                    base.cast(),
                    minimum,
                    libc::PROT_READ | libc::PROT_WRITE,
                )
            };

            if result != 0 {
                let error = io::Error::last_os_error();

                unsafe {
                    libc::munmap(mapping, mapping_len);
                }

                return Err(error.to_string());
            }
        }

        // Anonymous mmap starts zero-filled.
        let record = Arc::new(MemoryRecord::new(
            base,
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
            return Err(wasmtime::Error::msg(
                "linear memory shrinking is not supported",
            ));
        }

        if new_size > self.record.capacity_bytes {
            return Err(wasmtime::Error::msg(
                "linear memory reservation exceeded",
            ));
        }

        if new_size == current {
            return Ok(());
        }

        if new_size % WASM_PAGE_SIZE != 0 {
            return Err(wasmtime::Error::msg(
                "new memory size must be 64KiB aligned",
            ));
        }

        let base = self.record.base.load(Ordering::Acquire);

        if base == 0 {
            return Err(wasmtime::Error::msg(
                "linear memory has been released",
            ));
        }

        let address = unsafe {
            (base as *mut u8).add(current)
        };

        let length = new_size - current;

        let result = unsafe {
            libc::mprotect(
                address.cast(),
                length,
                libc::PROT_READ | libc::PROT_WRITE,
            )
        };

        if result != 0 {
            return Err(io::Error::last_os_error().into());
        }

        self.record
            .current_bytes
            .store(new_size, Ordering::Release);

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
                libc::munmap(
                    base as *mut libc::c_void,
                    self.record.mapping_len,
                );
            }
        }
    }
}

