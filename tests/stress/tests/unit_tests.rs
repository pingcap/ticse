// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Unit tests for stress test framework utilities.

use std::process::Command;

use crate::{
    config::{FaultMode, StressConfig},
    should_wait_for_worker_exit,
    workload::{parse_ingest_key_num, Operation, WorkloadGenerator},
};

#[test]
fn test_should_wait_for_worker_exit() {
    let mut config = StressConfig::default();
    config.fault_mode = FaultMode::whitebox_only();
    assert!(should_wait_for_worker_exit(&config));

    config.fault_mode = FaultMode::blackbox_only();
    assert!(!should_wait_for_worker_exit(&config));

    config.fault_mode = FaultMode::none();
    assert!(!should_wait_for_worker_exit(&config));
}

#[test]
fn test_disable_normal_ops_skips_normal_ops() {
    let mut config = StressConfig::default();
    config.disable_normal_ops = true;
    config.write_only = false;
    config.ingest_one_in = 1;
    config.compaction_one_in = 2;
    config.flush_one_in = 0;
    config.split_one_in = 0;
    config.merge_one_in = 0;
    config.scan_one_in = 0;
    config.batch_get_one_in = 0;
    config.batch_split_one_in = 0;

    let mut gen = WorkloadGenerator::new(0, &config, 42);
    for _ in 0..50 {
        match gen.next_op() {
            Operation::Ingest { .. } | Operation::Compaction { .. } => {}
            op => panic!("unexpected op with disable_normal_ops: {:?}", op),
        }
    }
}

#[test]
fn test_ingest_range_progresses_and_retry_count_in_range() {
    let mut config = StressConfig::default();
    config.disable_normal_ops = true;
    config.write_only = false;
    config.ingest_one_in = 1;
    config.compaction_one_in = 0;
    config.flush_one_in = 0;
    config.split_one_in = 0;
    config.merge_one_in = 0;
    config.scan_one_in = 0;
    config.batch_get_one_in = 0;
    config.batch_split_one_in = 0;

    let mut gen = WorkloadGenerator::new(7, &config, 123);
    let mut prev_end = None;
    for _ in 0..5 {
        let op = gen.next_op();
        let (range_start, range_end, retry_count) = match op {
            Operation::Ingest {
                range_start,
                range_end,
                retry_count,
                ..
            } => (range_start, range_end, retry_count),
            other => panic!("expected ingest op, got {:?}", other),
        };

        let (_, start_num) = parse_ingest_key_num(&range_start).expect("start key");
        let (_, end_num) = parse_ingest_key_num(&range_end).expect("end key");
        assert!(end_num > start_num, "end must be > start");
        if let Some(prev) = prev_end {
            assert_eq!(start_num, prev, "ranges must be contiguous");
        }
        assert!(
            (1..=5).contains(&retry_count),
            "retry_count out of range: {}",
            retry_count
        );
        prev_end = Some(end_num);
    }
}

/// Test that cmdline args are parsed correctly.
///
/// This test spawns a subprocess that prints received config values,
/// verifying that command line parameters are correctly passed through.
#[test]
fn test_cmdline_args_parsing() {
    let exe = std::env::current_exe().expect("failed to get current exe");

    // Spawn subprocess with test parameters via command line
    let output = Command::new(&exe)
        .args([
            "--exact",
            "tests::unit_tests::test_cmdline_args_receiver",
            "--nocapture",
            "--",
            "--duration=123",
            "--threads=7",
            "--init_seed=999",
            "--min_blackbox_interval=3",
            "--max_blackbox_interval=9",
            "--fault_mode=whitebox",
        ])
        .env("STRESS_ARGS_TEST", "1") // Mark as test mode
        .output()
        .expect("failed to spawn subprocess");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Debug output on failure
    if !output.status.success() {
        eprintln!("exit status: {:?}", output.status);
        eprintln!("stdout: {}", stdout);
        eprintln!("stderr: {}", stderr);
    }

    // Verify parameters were received correctly
    assert!(
        stdout.contains("ARGS_TEST:duration=123"),
        "duration not found in output: {}",
        stdout
    );
    assert!(
        stdout.contains("ARGS_TEST:threads=7"),
        "threads not found in output: {}",
        stdout
    );
    assert!(
        stdout.contains("ARGS_TEST:init_seed=999"),
        "init_seed not found in output: {}",
        stdout
    );
    assert!(
        stdout.contains("ARGS_TEST:fault_mode=whitebox"),
        "fault_mode not found in output: {}",
        stdout
    );
    assert!(
        stdout.contains("ARGS_TEST:min_blackbox_interval=3"),
        "min_blackbox_interval not found in output: {}",
        stdout
    );
    assert!(
        stdout.contains("ARGS_TEST:max_blackbox_interval=9"),
        "max_blackbox_interval not found in output: {}",
        stdout
    );
}

/// Helper test that receives and prints cmdline args.
///
/// This test is only run when spawned by test_cmdline_args_parsing.
#[test]
fn test_cmdline_args_receiver() {
    // Only run when explicitly triggered by test_cmdline_args_parsing
    if std::env::var("STRESS_ARGS_TEST").is_err() {
        return;
    }

    let config = StressConfig::from_args();

    // Print received values in a parseable format
    println!("ARGS_TEST:duration={}", config.duration.as_secs());
    println!("ARGS_TEST:threads={}", config.threads);
    println!(
        "ARGS_TEST:init_seed={}",
        config.init_seed.unwrap_or_default()
    );
    println!(
        "ARGS_TEST:min_blackbox_interval={}",
        config.min_blackbox_interval.as_secs()
    );
    println!(
        "ARGS_TEST:max_blackbox_interval={}",
        config.max_blackbox_interval.as_secs()
    );

    let mode_str = if config.fault_mode.is_whitebox() && !config.fault_mode.is_blackbox() {
        "whitebox"
    } else if config.fault_mode.is_blackbox() && !config.fault_mode.is_whitebox() {
        "blackbox"
    } else if config.fault_mode.is_whitebox() && config.fault_mode.is_blackbox() {
        "invalid"
    } else {
        "none"
    };
    println!("ARGS_TEST:fault_mode={}", mode_str);
}

/// Test that config file args are detected from cmdline.
#[test]
fn test_has_config_file_arg_from_cmdline() {
    let exe = std::env::current_exe().expect("failed to get current exe");

    let output = Command::new(&exe)
        .args([
            "--exact",
            "tests::unit_tests::test_has_config_file_arg_receiver",
            "--nocapture",
            "--",
            "--config=/tmp/stress-config.toml",
        ])
        .env("STRESS_CONFIG_ARG_TEST", "1")
        .output()
        .expect("failed to spawn subprocess");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        eprintln!("exit status: {:?}", output.status);
        eprintln!("stdout: {}", stdout);
        eprintln!("stderr: {}", stderr);
    }

    assert!(
        stdout.contains("CONFIG_ARG:true"),
        "config arg not detected: {}",
        stdout
    );
}

/// Helper test that reports whether config arg was detected.
#[test]
fn test_has_config_file_arg_receiver() {
    if std::env::var("STRESS_CONFIG_ARG_TEST").is_err() {
        return;
    }

    println!("CONFIG_ARG:{}", StressConfig::has_config_file_arg());
}

#[test]
fn test_reproduction_command_includes_separator() {
    let mut config = StressConfig::default();
    config.init_seed = Some(42);

    let cmd = config.reproduction_command();
    assert!(
        cmd.contains("-- --nocapture -- --init_seed=42"),
        "unexpected reproduction command: {}",
        cmd
    );
}

/// Test that parameters are correctly passed from parent to child subprocess.
///
/// Spawns a parent process that spawns a child, verifying the child receives
/// the same parameters by checking the saved config file.
#[test]
fn test_subprocess_args_passthrough() {
    use std::{fs, path::PathBuf};

    let exe = std::env::current_exe().expect("failed to get current exe");
    let test_dir = PathBuf::from("/tmp/stress_args_passthrough_test");

    // Clean up previous test
    let _ = fs::remove_dir_all(&test_dir);
    fs::create_dir_all(&test_dir).expect("failed to create test dir");

    // Spawn subprocess that will save its config
    let output = Command::new(&exe)
        .args([
            "--exact",
            "tests::unit_tests::test_subprocess_args_saver",
            "--nocapture",
            "--",
            &format!("--data_dir={}", test_dir.display()),
            "--duration=42",
            "--threads=3",
            "--init_seed=12345",
        ])
        .env("STRESS_ARGS_SAVER", "1")
        .output()
        .expect("failed to spawn subprocess");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    if !output.status.success() {
        eprintln!("stdout: {}", stdout);
        eprintln!("stderr: {}", stderr);
    }

    // Verify config file was written with correct values
    let config_path = test_dir.join("stress-test.toml");
    assert!(config_path.exists(), "config file not created");

    let config_content = fs::read_to_string(&config_path).expect("failed to read config");

    assert!(
        config_content.contains("duration = 42"),
        "duration not in config: {}",
        config_content
    );
    assert!(
        config_content.contains("threads = 3"),
        "threads not in config: {}",
        config_content
    );
    assert!(
        config_content.contains("init_seed = 12345"),
        "init_seed not in config: {}",
        config_content
    );

    // Clean up
    let _ = fs::remove_dir_all(&test_dir);
}

/// Helper test that saves config to file for verification.
#[test]
fn test_subprocess_args_saver() {
    use std::fs;

    // Only run when explicitly triggered
    if std::env::var("STRESS_ARGS_SAVER").is_err() {
        return;
    }

    let mut config = StressConfig::from_args();

    // Create data_dir if needed
    fs::create_dir_all(&config.data_dir).expect("failed to create data_dir");

    // Save config (this will set init_seed if not specified)
    config
        .finalize_and_save(&config.data_dir.clone())
        .expect("failed to save config");

    println!(
        "Config saved to {:?}",
        config.data_dir.join("stress-test.toml")
    );
}
