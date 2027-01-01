// Copyright 2026 PingCAP, Inc.

//! Loads ranges of local files for tasks that must not hold their thread
//! while the disk works. `file_retry` finds the missing range and repeats the
//! read once it is here, so no other code sees this module.

use std::{
    fs::File,
    io,
    os::unix::fs::FileExt,
    sync::{Arc, OnceLock},
    thread,
};

use crossbeam::channel::{Sender, unbounded};
use file_system::{IoType, set_io_type};
use futures::channel::oneshot;
use tikv_util::sys::thread::StdThreadBuildWrapper;

/// Enough to keep a disk's queue busy. The threads sleep unless reads miss the
/// page cache.
const LOADER_THREADS: usize = 16;

struct Load {
    file: Arc<File>,
    offset: u64,
    length: usize,
    done: oneshot::Sender<io::Result<Vec<u8>>>,
}

impl Load {
    fn run(self) {
        // The reader may have gone away while this waited for a thread.
        if self.done.is_canceled() {
            return;
        }
        let mut buf = vec![0; self.length];
        let res = self.file.read_exact_at(&mut buf, self.offset);
        let _ = self.done.send(res.map(|_| buf));
    }
}

fn loader() -> &'static Sender<Load> {
    static LOADER: OnceLock<Sender<Load>> = OnceLock::new();
    LOADER.get_or_init(|| {
        let (sender, receiver) = unbounded::<Load>();
        for i in 0..LOADER_THREADS {
            let receiver = receiver.clone();
            thread::Builder::new()
                .name(format!("file-loader-{i}"))
                .spawn_wrapper(move || {
                    set_io_type(IoType::ForegroundRead);
                    receiver.into_iter().for_each(Load::run);
                })
                .expect("spawn a file loader");
        }
        sender
    })
}

/// Reads exactly `length` bytes at `offset` on another thread.
pub(super) async fn load(file: Arc<File>, offset: u64, length: usize) -> io::Result<Vec<u8>> {
    let (done, loaded) = oneshot::channel();
    let load = Load {
        file,
        offset,
        length,
        done,
    };
    loader().send(load).expect("the file loaders never exit");
    loaded
        .await
        .unwrap_or_else(|_| Err(io::Error::other("a file loader panicked")))
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, Write};

    use super::*;

    #[test]
    fn test_load() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"0123456789").unwrap();
        let file = Arc::new(file);
        // Any executor can wait for a load.
        futures::executor::block_on(async {
            assert_eq!(load(file.clone(), 2, 3).await.unwrap(), b"234");
            let err = load(file.clone(), 8, 3).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
            // More loads than threads, all waiting together.
            let loads = (0..LOADER_THREADS * 4).map(|i| load(file.clone(), i as u64 % 10, 1));
            for (i, byte) in futures::future::join_all(loads)
                .await
                .into_iter()
                .enumerate()
            {
                assert_eq!(byte.unwrap(), [b'0' + (i % 10) as u8]);
            }
        });
    }
}
