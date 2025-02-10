use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;
use crate::{CdcMsg, ReplicationWorker};

impl ReplicationWorker {
    pub fn run(&mut self) {
        loop {
            let res = self.rx.recv_timeout(Duration::from_millis(10));
            match res {
                Ok(msg) => {
                    self.handle_msg(msg);
                    while let Ok(msg) = self.rx.try_recv() {
                        self.handle_msg(msg);
                    }
                }
                Err(err) => {
                    if err.is_disconnected() {
                        return;
                    }
                }
            }
        }
    }

    fn handle_msg(&mut self, _msg: CdcMsg) {
        // TODO: handle the message
    }
}