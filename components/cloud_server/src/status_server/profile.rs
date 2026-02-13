// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    fs::File,
    io::{Read, Write},
    process::{Command, Stdio},
};

use tempfile::NamedTempFile;
#[cfg(not(test))]
use tikv_alloc::dump_prof;

#[cfg(test)]
use self::test_utils::dump_prof;

/// Trigger a heap profile and return the content.
pub fn dump_one_heap_profile() -> Result<NamedTempFile, String> {
    let f = NamedTempFile::new().map_err(|e| format!("create tmp file fail: {}", e))?;
    let path = f.path();
    dump_prof(path.to_string_lossy().as_ref()).map_err(|e| format!("dump_prof: {}", e))?;
    Ok(f)
}

pub fn read_file(path: &str) -> Result<Vec<u8>, String> {
    let mut f = File::open(path).map_err(|e| format!("open {} fail: {}", path, e))?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)
        .map_err(|e| format!("read {} fail: {}", path, e))?;
    Ok(buf)
}

pub fn jeprof_heap_profile(path: &str) -> Result<Vec<u8>, String> {
    jeprof_heap_profile_with_format(path, "--svg")
}

pub fn jeprof_heap_profile_raw(path: &str) -> Result<Vec<u8>, String> {
    jeprof_heap_profile_with_format(path, "--raw")
}

fn jeprof_heap_profile_with_format(path: &str, format: &str) -> Result<Vec<u8>, String> {
    info!("using jeprof to process {}", path);
    let bin = std::env::current_exe().map_err(|e| format!("get current exe path fail: {}", e))?;
    let mut jeprof = Command::new("perl")
        .args([
            "/dev/stdin",
            "--show_bytes",
            &bin.as_os_str().to_string_lossy(),
            path,
            format,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn jeprof fail: {}", e))?;
    jeprof
        .stdin
        .take()
        .unwrap()
        .write_all(include_bytes!("jeprof.in"))
        .unwrap();
    let output = jeprof
        .wait_with_output()
        .map_err(|e| format!("jeprof: {}", e))?;
    if !output.status.success() {
        let stderr = std::str::from_utf8(&output.stderr).unwrap_or("invalid utf8");
        return Err(format!("jeprof stderr: {:?}", stderr));
    }
    Ok(output.stdout)
}

// Re-define some heap profiling functions because heap-profiling is not enabled
// for tests.
#[cfg(test)]
mod test_utils {
    use std::sync::Mutex;

    use lazy_static::lazy_static;
    use tikv_alloc::error::ProfResult;

    lazy_static! {
        pub static ref TEST_PROFILE_MUTEX: Mutex<()> = Mutex::new(());
    }

    pub fn dump_prof(_: &str) -> ProfResult<()> {
        Ok(())
    }
}
