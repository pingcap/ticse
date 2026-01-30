//! Data-driven tests (DDT) for `spfresh`.
//!
//! Test cases live in `components/spfresh/tests/testcase/{action,recall}/*.ddt`
//! and follow a simple DSL:
//!
//! ```text
//! command arg1=value arg2=value
//! <input block>
//! ----
//! <expected output block>
//! ```
//!
//! To rewrite expected-output blocks in-place (golden update mode), run with:
//! `SPFRESH_DDT_UPDATE=1 cargo test --package spfresh --test lib`.
mod dsl;
mod runner;
mod tree_format;
mod util;

use std::{
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow};

use self::{dsl::parse_ddt, runner::Runner};

const DDT_UPDATE_ENV: &str = "SPFRESH_DDT_UPDATE";

#[tokio::test]
async fn datadriven_recall_tests() -> Result<()> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/testcase/recall");
    run_ddt_dir(&dir).await
}

#[tokio::test]
async fn datadriven_action_tests() -> Result<()> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/testcase/action");
    run_ddt_dir(&dir).await
}

async fn run_ddt_dir(dir: &Path) -> Result<()> {
    let mut files = Vec::new();
    for entry in
        fs::read_dir(dir).with_context(|| format!("failed to read ddt dir {}", dir.display()))?
    {
        let entry =
            entry.with_context(|| format!("failed to read ddt dir entry {}", dir.display()))?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("ddt") {
            files.push(path);
        }
    }
    files.sort();

    for path in files {
        run_ddt_file(&path)
            .await
            .with_context(|| format!("ddt file {}", path.display()))?;
    }

    Ok(())
}

async fn run_ddt_file(path: &Path) -> Result<()> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read ddt file {}", path.display()))?;
    let cases = parse_ddt(&content)?;
    let update_enabled = ddt_update_enabled();

    let mut runner = Runner::default();
    let mut updates = Vec::new();
    for case in cases {
        let actual = runner
            .exec(&case)
            .await
            .with_context(|| format!("cmd {} (line {})", case.cmd, case.cmd_line_no))?;

        let expected = case.expected.trim_end();
        let actual = actual.trim_end();
        if expected == actual {
            continue;
        }

        if !update_enabled {
            return Err(anyhow!(
                "output mismatch in {} at line {}\n--- expected ---\n{}\n--- actual ---\n{}\n\nTo update golden outputs, re-run with {}=1.\n",
                path.display(),
                case.cmd_line_no,
                expected,
                actual,
                DDT_UPDATE_ENV,
            ));
        }

        updates.push(ExpectedUpdate {
            expected_line_start: case.expected_line_start,
            expected_line_end: case.expected_line_end,
            new_expected: actual.to_string(),
            cmd_line_no: case.cmd_line_no,
        });
    }

    if !updates.is_empty() {
        let new_content = apply_expected_updates(&content, &updates)?;
        if new_content != content {
            write_ddt_file(path, &new_content)
                .with_context(|| format!("failed to update ddt file {}", path.display()))?;
        }
        eprintln!(
            "updated {} ({} expected blocks)",
            path.display(),
            updates.len()
        );
    }

    Ok(())
}

fn ddt_update_enabled() -> bool {
    let Ok(v) = std::env::var(DDT_UPDATE_ENV) else {
        return false;
    };
    v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes")
}

#[derive(Clone)]
struct ExpectedUpdate {
    expected_line_start: usize,
    expected_line_end: usize,
    // Trimmed (no trailing whitespace/newlines), matching the comparison logic.
    new_expected: String,
    cmd_line_no: usize,
}

fn apply_expected_updates(content: &str, updates: &[ExpectedUpdate]) -> Result<String> {
    let mut lines: Vec<String> = content.lines().map(|l| l.to_string()).collect();
    let original_lines: Vec<&str> = content.lines().collect();
    let ends_with_newline = content.ends_with('\n');

    let mut updates: Vec<&ExpectedUpdate> = updates.iter().collect();
    updates.sort_by(|a, b| b.expected_line_start.cmp(&a.expected_line_start));

    for update in updates {
        if update.expected_line_start > update.expected_line_end {
            return Err(anyhow!(
                "invalid expected line range {}..{} (cmd line {})",
                update.expected_line_start,
                update.expected_line_end,
                update.cmd_line_no
            ));
        }
        if update.expected_line_end > original_lines.len() {
            return Err(anyhow!(
                "expected line range {}..{} out of bounds (max {}, cmd line {})",
                update.expected_line_start,
                update.expected_line_end,
                original_lines.len(),
                update.cmd_line_no
            ));
        }

        let trailing_blank_lines = original_lines
            [update.expected_line_start..update.expected_line_end]
            .iter()
            .rev()
            .take_while(|l| l.trim().is_empty())
            .count();

        let mut replacement: Vec<String> = if update.new_expected.is_empty() {
            Vec::new()
        } else {
            update
                .new_expected
                .split('\n')
                .map(|l| l.to_string())
                .collect()
        };
        for _ in 0..trailing_blank_lines {
            replacement.push(String::new());
        }

        lines.splice(
            update.expected_line_start..update.expected_line_end,
            replacement,
        );
    }

    let mut out = lines.join("\n");
    if ends_with_newline {
        out.push('\n');
    }
    Ok(out)
}

fn write_ddt_file(path: &Path, content: &str) -> std::io::Result<()> {
    let tmp_path = path.with_extension("tmp");
    fs::write(&tmp_path, content)?;
    match fs::rename(&tmp_path, path) {
        Ok(()) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::PermissionDenied
            ) =>
        {
            fs::remove_file(path)?;
            fs::rename(&tmp_path, path)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_apply_expected_updates_preserves_trailing_blank_lines() {
        let content = "\
new-index
----
old

# comment
insert
----
ok
";
        let cases = super::parse_ddt(content).unwrap();
        assert_eq!(cases.len(), 2);

        let updates = vec![ExpectedUpdate {
            expected_line_start: cases[0].expected_line_start,
            expected_line_end: cases[0].expected_line_end,
            new_expected: "new".to_string(),
            cmd_line_no: cases[0].cmd_line_no,
        }];

        let updated = apply_expected_updates(content, &updates).unwrap();
        let expected = "\
new-index
----
new

# comment
insert
----
ok
";
        assert_eq!(updated, expected);
    }

    #[test]
    fn test_apply_expected_updates_inserts_when_expected_block_is_empty() {
        let content = "\
new-index
----
# comment
format-tree
----
tree
";
        let cases = super::parse_ddt(content).unwrap();
        assert_eq!(cases.len(), 2);
        assert_eq!(cases[0].expected_line_start, cases[0].expected_line_end);

        let updates = vec![ExpectedUpdate {
            expected_line_start: cases[0].expected_line_start,
            expected_line_end: cases[0].expected_line_end,
            new_expected: "hello".to_string(),
            cmd_line_no: cases[0].cmd_line_no,
        }];

        let updated = apply_expected_updates(content, &updates).unwrap();
        let expected = "\
new-index
----
hello
# comment
format-tree
----
tree
";
        assert_eq!(updated, expected);
    }

    #[test]
    fn test_apply_expected_updates_handles_multiple_spans() {
        let content = "\
new-index
----
a
insert
----
b
";
        let cases = super::parse_ddt(content).unwrap();
        assert_eq!(cases.len(), 2);

        let updates = vec![
            ExpectedUpdate {
                expected_line_start: cases[0].expected_line_start,
                expected_line_end: cases[0].expected_line_end,
                new_expected: "x\ny".to_string(),
                cmd_line_no: cases[0].cmd_line_no,
            },
            ExpectedUpdate {
                expected_line_start: cases[1].expected_line_start,
                expected_line_end: cases[1].expected_line_end,
                new_expected: "z".to_string(),
                cmd_line_no: cases[1].cmd_line_no,
            },
        ];

        let updated = apply_expected_updates(content, &updates).unwrap();
        let expected = "\
new-index
----
x
y
insert
----
z
";
        assert_eq!(updated, expected);
    }
}
