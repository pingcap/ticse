// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, path::PathBuf, time::Duration};

use tikv_util::{box_err, info};
use tokio::process::Command;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Wrapper of go-tpc https://github.com/pingcap/go-tpc
pub struct Tpc {
    tag: String,
    path: PathBuf,
    arguments: HashMap<String, String>,
    workload: String,
}

impl Tpc {
    pub fn new(tag: String, path: PathBuf) -> Self {
        Self {
            tag,
            path,
            arguments: HashMap::new(),
            workload: "tpcc".to_owned(),
        }
    }

    fn set_arg(&mut self, key: impl Into<String>, val: impl Into<String>) -> &mut Self {
        self.arguments.insert(key.into(), val.into());
        self
    }

    pub fn host(&mut self, host: impl Into<String>) -> &mut Self {
        self.set_arg("host", host)
    }

    pub fn port(&mut self, port: u16) -> &mut Self {
        self.set_arg("port", port.to_string())
    }

    pub fn user(&mut self, user: impl Into<String>) -> &mut Self {
        self.set_arg("user", user)
    }

    pub fn password(&mut self, password: impl Into<String>) -> &mut Self {
        self.set_arg("password", password)
    }

    pub fn db(&mut self, db: impl Into<String>) -> &mut Self {
        self.set_arg("db", db)
    }

    pub fn warehouses(&mut self, warehouse: usize) -> &mut Self {
        self.set_arg("warehouses", warehouse.to_string())
    }

    pub fn max_procs(&mut self, max_procs: usize) -> &mut Self {
        self.set_arg("max-procs", max_procs.to_string())
    }

    pub fn tpcc(&mut self) -> &mut Self {
        self.workload = "tpcc".to_owned();
        self
    }

    pub fn tpch(&mut self) -> &mut Self {
        self.workload = "tpch".to_owned();
        self
    }

    pub async fn prepare(&self, threads: usize) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload)
            .arg("prepare")
            .arg(format!("--threads={threads}"));
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("prepare", cmd).await
    }

    pub async fn run(
        &self,
        threads: usize,
        wait: bool,
        ignore_error: bool,
        duration: Duration,
    ) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload)
            .arg("run")
            .arg(format!("--threads={threads}"))
            .arg(format!("--time={}s", duration.as_secs()));
        if wait {
            cmd.arg("--wait");
        }
        if ignore_error {
            cmd.arg("--ignore-error");
        }
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("run", cmd).await
    }

    pub async fn check(&self) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload).arg("check");
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("check", cmd).await
    }

    pub async fn cleanup(&self) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload).arg("cleanup");
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("cleanup", cmd).await
    }

    async fn execute(&self, cmd_name: &str, mut cmd: Command) -> Result<()> {
        info!("{} tpc {}", self.tag, cmd_name; "cmd" => ?cmd);
        let output = cmd.output().await.unwrap();

        // Filter the warning "maxprocs: Leaving GOMAXPROCS=xx: CPU quota undefined".
        let stderr = String::from_utf8_lossy(&output.stderr);
        let mut stderr = stderr
            .split('\n')
            .filter(|x| !x.is_empty() && !x.contains("maxprocs"));

        if output.status.success() && stderr.next().is_none() {
            info!("{} tpc {} success", self.tag, cmd_name; "output" => ?output);
            Ok(())
        } else {
            Err(box_err!(
                "{} tpc {} failed: {:?}",
                self.tag,
                cmd_name,
                output
            ))
        }
    }
}
