// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Seed reproducibility test.
//!
//! Verifies that the two-tier seed architecture produces deterministic results:
//! same init_seed → same iter_param_seed sequence → same randomized parameters.

use std::{path::PathBuf, process::Command};

/// Parameters extracted from iterations.jsonl record.
#[derive(Debug, Clone, PartialEq, Eq)]
struct IterationParams {
    iteration: u32,
    iter_param_seed: u64,
    enable_blob: bool,
    value_size_min: u32,
    value_size_max: u32,
    write_batch_min: u32,
    write_batch_max: u32,
    key_distribution: String,
}

/// Parse iteration parameters from iterations.jsonl file.
///
/// Each line is a JSON object written by append_iteration_record().
fn parse_iterations_file(path: &std::path::Path) -> Vec<IterationParams> {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "Failed to read iterations file: {} (path: {})",
                e,
                path.display()
            );
            return Vec::new();
        }
    };

    let mut params = Vec::new();
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }

        match serde_json::from_str::<serde_json::Value>(line) {
            Ok(json) => {
                let iteration = json["iteration"].as_u64().unwrap_or(0) as u32;
                let iter_param_seed = json["iter_param_seed"].as_u64().unwrap_or(0);
                let enable_blob = json["enable_blob"].as_bool().unwrap_or(false);
                let value_size_min = json["value_size_min"].as_u64().unwrap_or(0) as u32;
                let value_size_max = json["value_size_max"].as_u64().unwrap_or(0) as u32;
                let write_batch_min = json["write_batch_min"].as_u64().unwrap_or(0) as u32;
                let write_batch_max = json["write_batch_max"].as_u64().unwrap_or(0) as u32;
                let key_distribution = json["key_distribution"]
                    .as_str()
                    .unwrap_or("unknown")
                    .to_string();

                params.push(IterationParams {
                    iteration,
                    iter_param_seed,
                    enable_blob,
                    value_size_min,
                    value_size_max,
                    write_batch_min,
                    write_batch_max,
                    key_distribution,
                });
            }
            Err(e) => {
                eprintln!("Failed to parse JSON line: {} (line: {})", e, line);
            }
        }
    }

    params
}

/// Run stress test with given init_seed and return iteration parameters.
fn run_stress_with_seed(init_seed: u64, run_id: &str) -> Vec<IterationParams> {
    let data_dir = PathBuf::from(format!("/tmp/stress_seed_test_{}", run_id));
    let refstore_path = data_dir.join("refstore");
    let pending_dir = data_dir.join("pending");

    // Clean up old data
    let _ = std::fs::remove_dir_all(&data_dir);

    // Create data_dir so iterations.jsonl can be written
    std::fs::create_dir_all(&data_dir).expect("failed to create data_dir");

    // Use blackbox mode with short intervals to trigger multiple iterations
    let stress_args = format!(
        "init_seed={} duration=8 fault_mode=blackbox \
         min_blackbox_interval=1000 max_blackbox_interval=2000 \
         threads=1 data_dir={} refstore_path={} pending_dir={}",
        init_seed,
        data_dir.display(),
        refstore_path.display(),
        pending_dir.display()
    );

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = PathBuf::from(manifest_dir).parent().unwrap().to_path_buf();

    eprintln!(
        "Running stress test (run_id={}, init_seed={})",
        run_id, init_seed
    );

    let output = Command::new("cargo")
        .args([
            "nextest",
            "run",
            "-p",
            "tests",
            "test_stress",
            "--no-capture",
        ])
        .env("STRESS_ARGS", &stress_args)
        .current_dir(&workspace_root)
        .output()
        .expect("failed to run stress test");

    if !output.status.success() {
        eprintln!(
            "Warning: stress test exited with status {:?}",
            output.status
        );
    }

    // Read iteration parameters from iterations.jsonl
    let iterations_path = data_dir.join("iterations.jsonl");
    let params = parse_iterations_file(&iterations_path);

    // Debug: also read runner.stdout/stderr for troubleshooting
    if params.is_empty() {
        let runner_stdout_path = data_dir.join("runner.stdout");
        if let Ok(content) = std::fs::read_to_string(runner_stdout_path) {
            eprintln!(
                "runner.stdout (first 1000 chars):\n{}",
                &content[..content.len().min(1000)]
            );
        }
        let runner_stderr_path = data_dir.join("runner.stderr");
        if let Ok(content) = std::fs::read_to_string(runner_stderr_path) {
            eprintln!(
                "runner.stderr (first 1000 chars):\n{}",
                &content[..content.len().min(1000)]
            );
        }
    }

    // Clean up
    let _ = std::fs::remove_dir_all(&data_dir);

    params
}

/// Verify that same init_seed produces identical iteration parameters.
///
/// Runs stress test twice with the same init_seed and verifies that:
/// 1. Both runs produce the same number of iterations
/// 2. Each iteration has identical iter_param_seed and randomized parameters
#[test]
#[ignore] // Run explicitly: cargo nextest run -p tests seed_test -- --ignored
fn test_seed_reproducibility() {
    let init_seed = 1706500000u64;

    // Run 1
    let params_1 = run_stress_with_seed(init_seed, "run1");
    assert!(
        !params_1.is_empty(),
        "Run 1: no iterations found in iterations.jsonl"
    );
    eprintln!("Run 1: found {} iterations", params_1.len());

    // Run 2
    let params_2 = run_stress_with_seed(init_seed, "run2");
    assert!(
        !params_2.is_empty(),
        "Run 2: no iterations found in iterations.jsonl"
    );
    eprintln!("Run 2: found {} iterations", params_2.len());

    // Verify iteration count matches
    assert_eq!(
        params_1.len(),
        params_2.len(),
        "Iteration count mismatch: run1={}, run2={}",
        params_1.len(),
        params_2.len()
    );

    // Verify each iteration's parameters match
    for (i, (p1, p2)) in params_1.iter().zip(params_2.iter()).enumerate() {
        assert_eq!(
            p1.iter_param_seed, p2.iter_param_seed,
            "iter_param_seed mismatch at iteration {}: {} vs {}",
            i, p1.iter_param_seed, p2.iter_param_seed
        );
        assert_eq!(
            p1.enable_blob, p2.enable_blob,
            "enable_blob mismatch at iteration {}: {} vs {}",
            i, p1.enable_blob, p2.enable_blob
        );
        assert_eq!(
            p1.value_size_min, p2.value_size_min,
            "value_size_min mismatch at iteration {}: {} vs {}",
            i, p1.value_size_min, p2.value_size_min
        );
        assert_eq!(
            p1.value_size_max, p2.value_size_max,
            "value_size_max mismatch at iteration {}: {} vs {}",
            i, p1.value_size_max, p2.value_size_max
        );
        assert_eq!(
            p1.write_batch_min, p2.write_batch_min,
            "write_batch_min mismatch at iteration {}: {} vs {}",
            i, p1.write_batch_min, p2.write_batch_min
        );
        assert_eq!(
            p1.write_batch_max, p2.write_batch_max,
            "write_batch_max mismatch at iteration {}: {} vs {}",
            i, p1.write_batch_max, p2.write_batch_max
        );
        assert_eq!(
            p1.key_distribution, p2.key_distribution,
            "key_distribution mismatch at iteration {}: {} vs {}",
            i, p1.key_distribution, p2.key_distribution
        );

        eprintln!(
            "Iteration {}: seed={}, blob={}, value={}-{}, batch={}-{}, key_dist={}",
            i,
            p1.iter_param_seed,
            p1.enable_blob,
            p1.value_size_min,
            p1.value_size_max,
            p1.write_batch_min,
            p1.write_batch_max,
            p1.key_distribution
        );
    }

    eprintln!(
        "SUCCESS: Verified {} iterations with matching parameters",
        params_1.len()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_iterations_file() {
        use std::io::Write;

        // Create a temp file with test data
        let temp_dir = std::env::temp_dir();
        let test_file = temp_dir.join("test_iterations.jsonl");

        let mut file = std::fs::File::create(&test_file).unwrap();
        writeln!(file, r#"{{"iteration":0,"iter_param_seed":12345678901234,"iter_workload_seed":1706500000,"enable_blob":true,"value_size_min":256,"value_size_max":1024,"write_batch_min":15,"write_batch_max":45,"key_distribution":"uniform"}}"#).unwrap();
        writeln!(file, r#"{{"iteration":1,"iter_param_seed":98765432109876,"iter_workload_seed":1706500000,"enable_blob":false,"value_size_min":64,"value_size_max":128,"write_batch_min":20,"write_batch_max":60,"key_distribution":"hot"}}"#).unwrap();
        drop(file);

        let params = parse_iterations_file(&test_file);
        assert_eq!(params.len(), 2);

        assert_eq!(params[0].iteration, 0);
        assert_eq!(params[0].iter_param_seed, 12345678901234);
        assert!(params[0].enable_blob);
        assert_eq!(params[0].value_size_min, 256);
        assert_eq!(params[0].value_size_max, 1024);
        assert_eq!(params[0].write_batch_min, 15);
        assert_eq!(params[0].write_batch_max, 45);
        assert_eq!(params[0].key_distribution, "uniform");

        assert_eq!(params[1].iteration, 1);
        assert_eq!(params[1].iter_param_seed, 98765432109876);
        assert!(!params[1].enable_blob);
        assert_eq!(params[1].value_size_min, 64);
        assert_eq!(params[1].value_size_max, 128);
        assert_eq!(params[1].write_batch_min, 20);
        assert_eq!(params[1].write_batch_max, 60);
        assert_eq!(params[1].key_distribution, "hot");

        // Clean up
        let _ = std::fs::remove_file(&test_file);
    }
}
