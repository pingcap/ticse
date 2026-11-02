// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::PathBuf,
    process::{self, Stdio},
    time::Duration,
};

use lazy_static::lazy_static;
use regex::Regex;
use tikv_util::{box_err, info, warn};
use tokio::{io::AsyncReadExt, process::Command};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn append_ignore_error_arg(cmd: &mut Command, ignore_error: bool) {
    if ignore_error {
        cmd.arg("--ignore-error");
    }
}

/// Wrapper of go-tpc https://github.com/pingcap/go-tpc
pub struct Tpc {
    tag: String,
    path: PathBuf,
    arguments: HashMap<String, String>,
    workload: String,
    command_timeout: Duration,
}

impl Tpc {
    pub fn new(tag: String, path: PathBuf) -> Self {
        Self {
            tag,
            path,
            arguments: HashMap::new(),
            workload: "tpcc".to_owned(),
            command_timeout: Duration::from_secs(30),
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

    /// Sets the deadline for every go-tpc command, added to the run duration
    /// for `run`.
    pub fn command_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.command_timeout = timeout;
        self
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

        self.execute("prepare", cmd, false, self.command_timeout)
            .await?;
        Ok(())
    }

    /// Return number of transactions executed.
    pub async fn run(
        &self,
        threads: usize,
        wait: bool,
        ignore_error: bool,
        duration: Duration,
    ) -> Result<usize> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload)
            .arg("run")
            .arg(format!("--threads={threads}"))
            .arg(format!("--time={}s", duration.as_secs()));
        if wait {
            cmd.arg("--wait");
        }
        append_ignore_error_arg(&mut cmd, ignore_error);
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        let output = self
            .execute("run", cmd, ignore_error, duration + self.command_timeout)
            .await?;
        let metrics = extract_metrics(&self.tag, &output.stdout)?;
        info!("{} tpcc metrics {:?}", self.tag, metrics);
        let tpmc = metrics
            .get("tpmC")
            .cloned()
            .ok_or_else(|| format!("{} tpmC not found in metrics", self.tag))?;
        Ok(get_trx_number_from_tpmc(tpmc, duration))
    }

    pub async fn check(&self, ignore_error: bool) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload).arg("check");
        append_ignore_error_arg(&mut cmd, ignore_error);
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("check", cmd, ignore_error, self.command_timeout)
            .await?;
        Ok(())
    }

    pub async fn cleanup(&self) -> Result<()> {
        let mut cmd = Command::new(&self.path);
        cmd.arg(&self.workload).arg("cleanup");
        for (k, v) in &self.arguments {
            cmd.arg(format!("--{}={}", k, v));
        }

        self.execute("cleanup", cmd, false, self.command_timeout)
            .await?;
        Ok(())
    }

    async fn execute(
        &self,
        cmd_name: &str,
        cmd: Command,
        ignore_error: bool,
        timeout: Duration,
    ) -> Result<process::Output> {
        // Log for both start & finished to help looking for relevant txn requests.
        info!("{} tpc {} start", self.tag, cmd_name; "cmd" => ?cmd);
        let command_context = format!("{} tpc {}", self.tag, cmd_name);
        let output = output_with_deadline(cmd, timeout, &command_context).await?;
        info!("{} tpc {} finished", self.tag, cmd_name; "output" => ?output);

        self.validate_output(cmd_name, output, ignore_error)
    }

    fn validate_output(
        &self,
        cmd_name: &str,
        output: process::Output,
        ignore_error: bool,
    ) -> Result<process::Output> {
        let stderr = String::from_utf8_lossy(&output.stderr);
        // go-sql-driver/mysql prints connection diagnostics directly to stderr even
        // when go-tpc handles the returned network error through
        // --ignore-error.
        let (mysql_logs, stderr) = partition_tpc_stderr(&stderr);
        if !mysql_logs.is_empty() {
            warn!(
                "{} tpc {} mysql driver warnings: {:?}",
                self.tag, cmd_name, mysql_logs
            );
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        // "[DATA ERROR]" exists in https://github.com/pingyu/go-tpc/tree/small-size only.
        let data_errs = stdout
            .split('\n')
            .filter(|x| x.contains("[DATA ERROR]"))
            .collect::<Vec<_>>();

        let stdout_failed = stdout
            .split('\n')
            .filter(|x| x.contains("fail"))
            .collect::<Vec<_>>();
        if !stdout_failed.is_empty() {
            warn!(
                "{} tpc {} meet error: {:?}",
                self.tag, cmd_name, stdout_failed
            );
        }

        let ignored_errors_are_empty =
            ignore_error || (mysql_logs.is_empty() && stdout_failed.is_empty());
        if output.status.success()
            && data_errs.is_empty()
            && stderr.is_empty()
            && ignored_errors_are_empty
        {
            Ok(output)
        } else if !data_errs.is_empty() {
            #[cfg(feature = "debug-trace-txn-tasks")]
            {
                tikv::storage::txn::debug::dump_txn_tasks();
            }
            panic!("{} tpc {} data_errs: {:?}", self.tag, cmd_name, data_errs);
        } else {
            Err(box_err!(
                "{} tpc {} failed output: {:?}, mysql stderr: {:?}, stderr: {:?}",
                self.tag,
                cmd_name,
                stdout_failed,
                mysql_logs,
                stderr
            ))
        }
    }
}

async fn output_with_deadline(
    mut cmd: Command,
    deadline: Duration,
    command_context: &str,
) -> Result<process::Output> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let Some(mut stdout) = child.stdout.take() else {
        return Err(box_err!("go-tpc stdout pipe is unavailable"));
    };
    let Some(mut stderr) = child.stderr.take() else {
        return Err(box_err!("go-tpc stderr pipe is unavailable"));
    };
    let mut stdout_bytes = Vec::new();
    let mut stderr_bytes = Vec::new();
    let collect_output = async {
        let (_, _, status) = tokio::try_join!(
            stdout.read_to_end(&mut stdout_bytes),
            stderr.read_to_end(&mut stderr_bytes),
            child.wait(),
        )?;
        Ok::<_, std::io::Error>(status)
    };

    let status = match tokio::time::timeout(deadline, collect_output).await {
        Ok(result) => result?,
        Err(_) => {
            let cleanup_error = match child.start_kill() {
                Ok(()) => child
                    .wait()
                    .await
                    .err()
                    .map(|err| format!("failed to reap go-tpc: {err}")),
                Err(kill_err) => match child.try_wait() {
                    Ok(Some(_)) => None,
                    Ok(None) => Some(format!("failed to kill go-tpc: {kill_err}")),
                    Err(wait_err) => Some(format!(
                        "failed to kill go-tpc: {kill_err}; failed to inspect go-tpc: {wait_err}"
                    )),
                },
            };
            let mut message = format!(
                "{} timed out after {:?}; stdout: {:?}; stderr: {:?}",
                command_context,
                deadline,
                String::from_utf8_lossy(&stdout_bytes),
                String::from_utf8_lossy(&stderr_bytes)
            );
            if let Some(cleanup_error) = cleanup_error {
                message.push_str("; ");
                message.push_str(&cleanup_error);
            }
            return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, message).into());
        }
    };
    Ok(process::Output {
        status,
        stdout: stdout_bytes,
        stderr: stderr_bytes,
    })
}

// Filter known automaxprocs warnings ("maxprocs: Leaving GOMAXPROCS=xx: CPU
// quota undefined"), optionally prefixed by a Go log timestamp.
fn partition_tpc_stderr(stderr: &str) -> (Vec<&str>, Vec<&str>) {
    stderr
        .lines()
        .filter(|line| !line.is_empty() && !line.contains("maxprocs"))
        .partition(|line| line.starts_with("[mysql]"))
}

// E.g.: tpmC: 2289.9, tpmTotal: 4792.4, efficiency: 17806.3%
fn extract_metrics(tag: &str, stdout: &[u8]) -> Result<HashMap<String, f64>> {
    lazy_static! {
        // Ignore the "%" of efficiency.
        static ref TPMC_RE: Regex =
            Regex::new(r"([a-zA-Z]+): ([0-9.]+)").unwrap();
    }
    let stdout = String::from_utf8_lossy(stdout);
    let final_line = stdout
        .split('\n')
        .rev()
        .find(|x| x.starts_with("tpmC:"))
        .ok_or_else(|| format!("{} tpmC line not found in stdout {:?}", tag, stdout))?;
    let mut metrics: HashMap<String, f64> = HashMap::new();
    for cap in TPMC_RE.captures_iter(final_line) {
        let name = &cap[1].to_string();
        let value = &cap[2].parse::<f64>().map_err(|err| {
            format!(
                "{} parse float failed, error {}, stdout {:?}",
                tag, err, stdout
            )
        })?;
        metrics.insert(name.clone(), *value);
    }
    Ok(metrics)
}

fn get_trx_number_from_tpmc(tpmc: f64, duration: Duration) -> usize {
    (tpmc * duration.as_secs() as f64 / 60.0).round() as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tpc_extract_metrics() {
        let stdout = b"
[Current] DELIVERY - Takes(s): 9.9, Count: 36, TPM: 218.3, Sum(ms): 4589.1, Avg(ms): 127.3, 50th(ms): 109.1, 90th(ms): 218.1, 95th(ms): 243.3, 99th(ms): 260.0, 99.9th(ms): 260.0, Max(ms): 260.0
[Current] NEW_ORDER - Takes(s): 9.9, Count: 380, TPM: 2293.3, Sum(ms): 20222.6, Avg(ms): 53.2, 50th(ms): 37.7, 90th(ms): 75.5, 95th(ms): 92.3, 99th(ms): 285.2, 99.9th(ms): 1140.9, Max(ms): 1140.9
[Current] ORDER_STATUS - Takes(s): 9.5, Count: 32, TPM: 203.0, Sum(ms): 727.4, Avg(ms): 22.7, 50th(ms): 12.6, 90th(ms): 46.1, 95th(ms): 52.4, 99th(ms): 184.5, 99.9th(ms): 184.5, Max(ms): 184.5
[Current] PAYMENT - Takes(s): 9.9, Count: 314, TPM: 1897.1, Sum(ms): 13467.9, Avg(ms): 42.9, 50th(ms): 35.7, 90th(ms): 65.0, 95th(ms): 79.7, 99th(ms): 201.3, 99.9th(ms): 838.9, Max(ms): 838.9
[Current] STOCK_LEVEL - Takes(s): 9.9, Count: 29, TPM: 176.3, Sum(ms): 748.7, Avg(ms): 25.9, 50th(ms): 17.8, 90th(ms): 30.4, 95th(ms): 32.5, 99th(ms): 201.3, 99.9th(ms): 201.3, Max(ms): 201.3
Finished
[Summary] DELIVERY - Takes(s): 9.9, Count: 36, TPM: 217.4, Sum(ms): 4589.1, Avg(ms): 127.3, 50th(ms): 109.1, 90th(ms): 218.1, 95th(ms): 243.3, 99th(ms): 260.0, 99.9th(ms): 260.0, Max(ms): 260.0
[Summary] NEW_ORDER - Takes(s): 10.0, Count: 381, TPM: 2289.9, Sum(ms): 20255.6, Avg(ms): 53.1, 50th(ms): 37.7, 90th(ms): 75.5, 95th(ms): 92.3, 99th(ms): 285.2, 99.9th(ms): 1140.9, Max(ms): 1140.9
[Summary] ORDER_STATUS - Takes(s): 9.5, Count: 32, TPM: 202.2, Sum(ms): 727.4, Avg(ms): 22.7, 50th(ms): 12.6, 90th(ms): 46.1, 95th(ms): 52.4, 99th(ms): 184.5, 99.9th(ms): 184.5, Max(ms): 184.5
[Summary] PAYMENT - Takes(s): 10.0, Count: 317, TPM: 1907.4, Sum(ms): 13636.9, Avg(ms): 43.0, 50th(ms): 35.7, 90th(ms): 62.9, 95th(ms): 79.7, 99th(ms): 201.3, 99.9th(ms): 838.9, Max(ms): 838.9
[Summary] STOCK_LEVEL - Takes(s): 9.9, Count: 29, TPM: 175.6, Sum(ms): 748.7, Avg(ms): 25.9, 50th(ms): 17.8, 90th(ms): 30.4, 95th(ms): 32.5, 99th(ms): 201.3, 99.9th(ms): 201.3, Max(ms): 201.3
tpmC: 2289.9, tpmTotal: 4792.4, efficiency: 17806.3%
";
        let metrics = extract_metrics("test", stdout).unwrap();
        assert_eq!(metrics.get("tpmC"), Some(&2289.9));
        assert_eq!(metrics.get("tpmTotal"), Some(&4792.4));
        assert_eq!(metrics.get("efficiency"), Some(&17806.3));
    }

    #[test]
    fn test_tpc_get_trx_number_from_tpmc() {
        let tpmc = 2289.9;
        let duration = Duration::from_secs(10);
        let trx_number = get_trx_number_from_tpmc(tpmc, duration);
        assert_eq!(trx_number, 382);
    }

    #[test]
    fn test_command_timeout_defaults_to_30_seconds() {
        let tpc = Tpc::new("test".to_owned(), PathBuf::new());
        assert_eq!(tpc.command_timeout, Duration::from_secs(30));
    }

    #[test]
    fn test_partition_tpc_stderr() {
        let cases: [(&str, &[&str], &[&str]); 5] = [
            (
                "[mysql] 2026/09/02 packets.go:58 unexpected EOF\n",
                &["[mysql] 2026/09/02 packets.go:58 unexpected EOF"],
                &[],
            ),
            (
                "[mysql] packets.go:58 unexpected EOF\nrequest failed\n",
                &["[mysql] packets.go:58 unexpected EOF"],
                &["request failed"],
            ),
            (
                "worker: [mysql] unexpected EOF\n",
                &[],
                &["worker: [mysql] unexpected EOF"],
            ),
            (
                "2026/09/18 09:21:35 maxprocs: Leaving GOMAXPROCS=72: CPU quota undefined\n",
                &[],
                &[],
            ),
            (
                "2026/09/18 09:22:24 maxprocs: Updating GOMAXPROCS=4: determined from CPU quota\n",
                &[],
                &[],
            ),
        ];
        for (stderr, expected_mysql_logs, expected_errors) in cases {
            let (mysql_logs, errors) = partition_tpc_stderr(stderr);
            assert_eq!(mysql_logs, expected_mysql_logs, "stderr: {stderr:?}");
            assert_eq!(errors, expected_errors, "stderr: {stderr:?}");
        }
    }

    #[tokio::test]
    async fn test_execute_output_validation() {
        let cases = [
            (
                "printf 'execute check failed\\n'; printf '[mysql] packets.go:58 unexpected EOF\\n' >&2",
                true,
                true,
            ),
            (
                "printf 'execute check failed\n'; printf '[mysql] unexpected EOF\n' >&2",
                false,
                false,
            ),
            ("printf 'request failed\\n' >&2", false, false),
            (
                "printf '[mysql] packets.go:58 unexpected EOF\\n' >&2; exit 1",
                false,
                false,
            ),
        ];
        for (script, ignore_error, should_succeed) in cases {
            let tpc = Tpc::new("test".to_owned(), PathBuf::new());
            let mut command = Command::new("sh");
            command.arg("-c").arg(script);

            let result = tpc
                .execute("check", command, ignore_error, Duration::from_secs(1))
                .await;

            assert_eq!(
                result.is_ok(),
                should_succeed,
                "script: {script:?}, ignore_error: {ignore_error}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_check_kills_and_reaps_process_after_deadline() {
        use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let pid_path = temp_dir.path().join("go-tpc.pid");
        let script_path = temp_dir.path().join("go-tpc");
        fs::write(
            &script_path,
            format!(
                "#!/bin/sh\nprintf 'partial stdout\\n'\nprintf 'partial stderr\\n' >&2\nprintf '%s' $$ > '{}'\nexec sleep 30\n",
                pid_path.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
        let mut tpc = Tpc::new("test".to_owned(), script_path);
        // Allow the child to start and write its output on a busy CI runner.
        tpc.command_timeout(Duration::from_secs(2));

        let started_at = Instant::now();
        let err = tpc
            .check(false)
            .await
            .expect_err("sleeping check should exceed its deadline");

        assert!(started_at.elapsed() < Duration::from_secs(10));
        assert_eq!(
            err.downcast_ref::<std::io::Error>()
                .map(std::io::Error::kind),
            Some(std::io::ErrorKind::TimedOut)
        );
        let message = err.to_string();
        assert!(message.contains("test tpc check"), "{message}");
        assert!(message.contains("partial stdout"), "{message}");
        assert!(message.contains("partial stderr"), "{message}");
        let pid = fs::read_to_string(pid_path).unwrap();
        assert!(!PathBuf::from(format!("/proc/{pid}")).exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_prepare_uses_explicit_deadline() {
        use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let script_path = temp_dir.path().join("go-tpc");
        fs::write(&script_path, "#!/bin/sh\nexec sleep 30\n").unwrap();
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
        let mut tpc = Tpc::new("test".to_owned(), script_path);
        tpc.command_timeout(Duration::from_secs(2));

        let started_at = Instant::now();
        tpc.prepare(1)
            .await
            .expect_err("prepare should use its explicit deadline");

        assert!(started_at.elapsed() < Duration::from_secs(10));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_cleanup_uses_explicit_deadline() {
        use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

        let temp_dir = tempfile::tempdir().unwrap();
        let script_path = temp_dir.path().join("go-tpc");
        fs::write(&script_path, "#!/bin/sh\nexec sleep 30\n").unwrap();
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
        let mut tpc = Tpc::new("test".to_owned(), script_path);
        tpc.command_timeout(Duration::from_secs(2));

        let started_at = Instant::now();
        tpc.cleanup()
            .await
            .expect_err("cleanup should use its explicit deadline");

        assert!(started_at.elapsed() < Duration::from_secs(10));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_run_uses_duration_plus_command_timeout() {
        use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

        // Leave time for process startup and scheduling under CI load. A command
        // may outlive the run duration, but must finish within the total deadline.
        let cases = [("sleep 2", true), ("exec sleep 30", false)];
        for (sleep_cmd, should_succeed) in cases {
            let temp_dir = tempfile::tempdir().unwrap();
            let script_path = temp_dir.path().join("go-tpc");
            fs::write(
                &script_path,
                format!(
                    "#!/bin/sh\n{}\nprintf 'tpmC: 1.0, tpmTotal: 1.0, efficiency: 1.0%%\\n'\n",
                    sleep_cmd
                ),
            )
            .unwrap();
            fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755)).unwrap();
            let mut tpc = Tpc::new("test".to_owned(), script_path);
            tpc.command_timeout(Duration::from_secs(3));

            let started_at = Instant::now();
            let result = tpc.run(1, false, false, Duration::from_secs(1)).await;

            if should_succeed {
                result.expect("command should complete within its deadline");
            } else {
                let err = result.expect_err("command should exceed its deadline");
                assert_eq!(
                    err.downcast_ref::<std::io::Error>()
                        .map(std::io::Error::kind),
                    Some(std::io::ErrorKind::TimedOut)
                );
                assert!(err.to_string().contains("timed out after 4s"), "{err}");
            }
            assert!(started_at.elapsed() < Duration::from_secs(10));
        }
    }

    #[tokio::test]
    #[should_panic(expected = "data_errs")]
    async fn test_execute_rejects_data_error_marker_on_stdout() {
        let tpc = Tpc::new("test".to_owned(), PathBuf::new());
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg("printf '[DATA ERROR] inconsistent warehouse totals\\n'");

        let _ = tpc
            .execute("check", command, false, Duration::from_secs(1))
            .await;
    }
}
