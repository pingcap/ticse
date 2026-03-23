// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::io;

use super::error::{ProfError, ProfResult};
use crate::AllocStats;

#[cfg(feature = "external-jemalloc")]
mod external_jemalloc {
    use std::{
        ffi::CString,
        mem::MaybeUninit,
        os::raw::{c_char, c_int, c_void},
    };

    use super::{ProfError, ProfResult};

    unsafe extern "C" {
        fn mallctl(
            name: *const c_char,
            oldp: *mut c_void,
            oldlenp: *mut usize,
            newp: *mut c_void,
            newlen: usize,
        ) -> c_int;
    }

    fn issue_mallctl_read<T: Copy>(command: &str) -> ProfResult<T> {
        let c_str = CString::new(command)?;
        let mut value = MaybeUninit::<T>::uninit();
        let mut len = std::mem::size_of::<T>();
        let rc = unsafe {
            mallctl(
                c_str.as_ptr(),
                value.as_mut_ptr() as *mut c_void,
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 {
            return Err(ProfError::JemallocError(format!(
                "mallctl({command}) failed with rc={rc}"
            )));
        }
        if len != std::mem::size_of::<T>() {
            return Err(ProfError::JemallocError(format!(
                "mallctl({command}) returned unexpected size {len}"
            )));
        }
        Ok(unsafe { value.assume_init() })
    }

    fn issue_mallctl_write<T>(command: &str, value: &mut T) -> ProfResult<()> {
        let c_str = CString::new(command)?;
        let rc = unsafe {
            mallctl(
                c_str.as_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                value as *mut _ as *mut c_void,
                std::mem::size_of::<T>(),
            )
        };
        if rc != 0 {
            return Err(ProfError::JemallocError(format!(
                "mallctl({command}) failed with rc={rc}"
            )));
        }
        Ok(())
    }

    pub fn dump_prof(path: &str) -> ProfResult<()> {
        let mut bytes = CString::new(path)?.into_bytes_with_nul();
        let mut ptr = bytes.as_mut_ptr() as *mut c_char;
        issue_mallctl_write("prof.dump", &mut ptr)
    }

    pub fn activate_prof() -> ProfResult<()> {
        let mut value = true;
        issue_mallctl_write("prof.active", &mut value)
    }

    pub fn deactivate_prof() -> ProfResult<()> {
        let mut value = false;
        issue_mallctl_write("prof.active", &mut value)
    }

    pub fn is_profiling_enabled() -> bool {
        issue_mallctl_read::<bool>("opt.prof").unwrap_or(false)
    }

    pub fn is_profiling_active() -> bool {
        issue_mallctl_read::<bool>("prof.active").unwrap_or(false)
    }
}

pub fn dump_stats() -> String {
    String::new()
}
pub fn dump_prof(path: &str) -> ProfResult<()> {
    #[cfg(feature = "external-jemalloc")]
    {
        external_jemalloc::dump_prof(path)
    }
    #[cfg(not(feature = "external-jemalloc"))]
    {
        Err(ProfError::MemProfilingNotEnabled)
    }
}

pub fn fetch_stats() -> io::Result<Option<AllocStats>> {
    Ok(None)
}

pub fn activate_prof() -> ProfResult<()> {
    #[cfg(feature = "external-jemalloc")]
    {
        external_jemalloc::activate_prof()
    }
    #[cfg(not(feature = "external-jemalloc"))]
    {
        Err(ProfError::MemProfilingNotEnabled)
    }
}

pub fn deactivate_prof() -> ProfResult<()> {
    #[cfg(feature = "external-jemalloc")]
    {
        external_jemalloc::deactivate_prof()
    }
    #[cfg(not(feature = "external-jemalloc"))]
    {
        Err(ProfError::MemProfilingNotEnabled)
    }
}

pub fn set_prof_sample(_rate: u64) -> ProfResult<()> {
    Err(ProfError::MemProfilingNotEnabled)
}

pub fn get_arena_count() -> u32 {
    0
}

pub fn set_thread_exclusive_arena(_enable: bool) {
    // Do nothing
}

pub fn is_profiling_enabled() -> bool {
    #[cfg(feature = "external-jemalloc")]
    {
        external_jemalloc::is_profiling_enabled()
    }
    #[cfg(not(feature = "external-jemalloc"))]
    {
        false
    }
}

pub fn is_profiling_active() -> bool {
    #[cfg(feature = "external-jemalloc")]
    {
        external_jemalloc::is_profiling_active()
    }
    #[cfg(not(feature = "external-jemalloc"))]
    {
        false
    }
}

/// # Safety
///
/// It is safe. The unsafe marker is just for matching the function signature.
/// (So clippy will get happy even jemalloc isn't enabled.)
pub unsafe fn add_thread_memory_accessor() {}

pub fn remove_thread_memory_accessor() {}

pub fn iterate_thread_allocation_stats(_f: impl FnMut(&str, u64, u64)) {}

pub fn iterate_arena_allocation_stats(_f: impl FnMut(&str, u64, u64, u64)) {}

pub fn thread_allocate_exclusive_arena() -> ProfResult<()> {
    Ok(())
}

pub fn thread_allocate_shared_exclusive_arena() -> ProfResult<()> {
    Ok(())
}
