//! Parsing for the `.ddt` DSL files used by the `spfresh` data-driven tests.
//!
//! The parser is intentionally simple:
//! - The input block ends at the first `----` delimiter.
//! - The expected block ends when we hit either a comment line (`# ...`) or a
//!   line that looks like the beginning of another command.
//!
//! This matches the style used by other DDT suites in the workspace.
use anyhow::{Result, anyhow};

macro_rules! define_commands {
    ($( $variant:ident => $name:literal ),* $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(super) enum Command {
            $( $variant ),*
        }

        impl Command {
            pub(super) fn as_str(self) -> &'static str {
                match self {
                    $( Command::$variant => $name ),*
                }
            }

            pub(super) fn parse(s: &str) -> Option<Self> {
                match s {
                    $( $name => Some(Command::$variant), )*
                    _ => None,
                }
            }

            pub(super) fn parse_line(line: &str) -> Option<Self> {
                Self::parse(line.split_whitespace().next()?)
            }
        }

        impl std::fmt::Display for Command {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

define_commands! {
    NewIndex => "new-index",
    LoadIndex => "load-index",
    Insert => "insert",
    Delete => "delete",
    Search => "search",
    SearchForInsert => "search-for-insert",
    SearchForDelete => "search-for-delete",
    FormatTree => "format-tree",
    Recall => "recall",
    Metrics => "metrics",
    ForceSplit => "force-split",
    ForceMerge => "force-merge",
}

#[derive(Debug, Clone)]
pub(super) struct CmdArg {
    pub(super) key: String,
    pub(super) value: Option<String>,
}

#[derive(Debug, Clone)]
pub(super) struct DdtCase {
    pub(super) cmd: Command,
    pub(super) args: Vec<CmdArg>,
    pub(super) input: String,
    pub(super) expected: String,
    pub(super) cmd_line_no: usize,
    // 0-based line indices into the original `.ddt` file content, covering the
    // expected-output block (end-exclusive). This is used by the harness to
    // rewrite golden outputs in-place.
    pub(super) expected_line_start: usize,
    pub(super) expected_line_end: usize,
}

pub(super) fn parse_ddt(content: &str) -> Result<Vec<DdtCase>> {
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0usize;
    let mut cases = Vec::new();

    while i < lines.len() {
        while i < lines.len() {
            let t = lines[i].trim();
            if t.is_empty() || t.starts_with('#') {
                i += 1;
                continue;
            }
            break;
        }
        if i >= lines.len() {
            break;
        }

        let cmd_line_no = i + 1;
        let cmd_line = lines[i].trim();
        i += 1;

        let mut parts = cmd_line.split_whitespace();
        let cmd_str = parts.next().ok_or_else(|| anyhow!("empty command line"))?;
        let cmd = Command::parse(cmd_str)
            .ok_or_else(|| anyhow!("unsupported command `{}` at line {}", cmd_str, cmd_line_no))?;
        let args = parts
            .map(|tok| {
                if let Some((k, v)) = tok.split_once('=') {
                    CmdArg {
                        key: k.to_string(),
                        value: Some(v.to_string()),
                    }
                } else {
                    CmdArg {
                        key: tok.to_string(),
                        value: None,
                    }
                }
            })
            .collect();

        let mut input_lines = Vec::new();
        while i < lines.len() {
            if lines[i].trim() == "----" {
                break;
            }
            input_lines.push(lines[i]);
            i += 1;
        }
        if i >= lines.len() {
            return Err(anyhow!(
                "missing '----' delimiter after command at line {}",
                cmd_line_no
            ));
        }
        i += 1; // consume ----

        let expected_line_start = i;
        let mut expected_lines = Vec::new();
        while i < lines.len() {
            let trimmed = lines[i].trim();
            if trimmed.starts_with('#') || is_cmd_line(trimmed) {
                break;
            }
            expected_lines.push(lines[i]);
            i += 1;
        }
        let expected_line_end = i;

        cases.push(DdtCase {
            cmd,
            args,
            // Preserve a trailing newline so the runner can `trim_end()` when
            // comparing against golden output.
            input: join_lines(&input_lines),
            expected: join_lines(&expected_lines),
            cmd_line_no,
            expected_line_start,
            expected_line_end,
        });
    }

    Ok(cases)
}

fn is_cmd_line(line: &str) -> bool {
    Command::parse_line(line).is_some()
}

fn join_lines(lines: &[&str]) -> String {
    if lines.is_empty() {
        return String::new();
    }
    lines.join("\n") + "\n"
}

#[derive(Clone)]
pub(super) struct Args<'a> {
    args: &'a [CmdArg],
}

impl<'a> Args<'a> {
    pub(super) fn new(args: &'a [CmdArg]) -> Self {
        Self { args }
    }

    pub(super) fn get_str(&self, key: &str) -> Option<&'a str> {
        self.args
            .iter()
            .rev()
            .find(|a| a.key == key)
            .and_then(|a| a.value.as_deref())
    }

    pub(super) fn has_flag(&self, key: &str) -> bool {
        self.args.iter().any(|a| a.key == key)
    }

    pub(super) fn get_usize(&self, key: &str) -> Option<usize> {
        self.get_str(key).and_then(|v| v.parse::<usize>().ok())
    }

    pub(super) fn get_u64(&self, key: &str) -> Option<u64> {
        self.get_str(key).and_then(|v| v.parse::<u64>().ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_ddt_splits_cases_and_tracks_line_numbers() {
        let content = "\
# header comment

new-index dims=2
k1: [1, 2]
----
ok
insert
k2: [3, 4]
----
done
";

        let cases = parse_ddt(content).unwrap();
        assert_eq!(cases.len(), 2);

        assert_eq!(cases[0].cmd, Command::NewIndex);
        assert_eq!(cases[0].cmd_line_no, 3);
        assert_eq!(cases[0].expected_line_start, 5);
        assert_eq!(cases[0].expected_line_end, 6);
        assert_eq!(cases[0].input, "k1: [1, 2]\n");
        assert_eq!(cases[0].expected, "ok\n");

        assert_eq!(cases[1].cmd, Command::Insert);
        assert_eq!(cases[1].cmd_line_no, 7);
        assert_eq!(cases[1].expected_line_start, 9);
        assert_eq!(cases[1].expected_line_end, 10);
        assert_eq!(cases[1].input, "k2: [3, 4]\n");
        assert_eq!(cases[1].expected, "done\n");
    }

    #[test]
    fn test_args_last_value_wins_and_flags_work() {
        let args = vec![
            CmdArg {
                key: "dims".to_string(),
                value: Some("2".to_string()),
            },
            CmdArg {
                key: "dims".to_string(),
                value: Some("3".to_string()),
            },
            CmdArg {
                key: "flag".to_string(),
                value: None,
            },
        ];

        let a = Args::new(&args);
        assert_eq!(a.get_usize("dims"), Some(3));
        assert!(a.has_flag("flag"));
        assert!(!a.has_flag("missing"));
    }
}
