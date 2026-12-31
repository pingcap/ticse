// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Counts what each thread allocates, for tests that hold a request to a
//! budget.

use std::{
    alloc::{GlobalAlloc, Layout},
    cell::Cell,
};

thread_local! {
    // Neither has a destructor or allocates, so the allocator may use them at
    // any time.
    static COUNT: Cell<u64> = const { Cell::new(0) };
    static BYTES: Cell<u64> = const { Cell::new(0) };
}

/// How often this thread has asked for memory, and for how many bytes. Growing
/// an allocation counts as one more, of the new size.
pub fn thread_allocated() -> (u64, u64) {
    (COUNT.get(), BYTES.get())
}

fn note(bytes: usize) {
    COUNT.set(COUNT.get() + 1);
    BYTES.set(BYTES.get() + bytes as u64);
}

/// Counts the calls to another allocator.
pub struct Counted<A>(pub A);

// SAFETY: every call goes to `A` unchanged.
unsafe impl<A: GlobalAlloc> GlobalAlloc for Counted<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { self.0.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { self.0.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        unsafe { self.0.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { self.0.dealloc(ptr, layout) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_threads_count_their_own() {
        let (count, bytes) = thread_allocated();
        let mut buf: Vec<u8> = Vec::with_capacity(100);
        std::thread::spawn(|| drop(Vec::<u8>::with_capacity(1 << 20)))
            .join()
            .unwrap();
        let (with_thread, _) = thread_allocated();
        assert!(with_thread > count);
        assert!(thread_allocated().1 - bytes < 1 << 20);

        let (count, bytes) = thread_allocated();
        buf.reserve_exact(200);
        assert_eq!(thread_allocated(), (count + 1, bytes + 200));
        drop(buf);
        assert_eq!(thread_allocated(), (count + 1, bytes + 200));
    }
}
