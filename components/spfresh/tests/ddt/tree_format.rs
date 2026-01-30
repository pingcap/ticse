//! Parser for the `format-tree` output produced by the DDT runner.
//!
//! The runner uses this to implement `load-index`: it parses a human-readable
//! tree and recreates the partitions + vectors in the mock KV store.
use anyhow::{Result, anyhow};
use spfresh::{
    partition::ROOT_KEY,
    partition_meta::{PartitionState, PartitionStateDetails},
};

use super::util::parse_vector;

#[derive(Debug)]
pub(super) struct ParsedTree {
    pub(super) root: PartitionNode,
    pub(super) root_level: u32,
    pub(super) max_partition_key: u64,
}

#[derive(Debug)]
pub(super) struct PartitionNode {
    pub(super) key: u64,
    pub(super) centroid: Option<Vec<f32>>,
    pub(super) state_details: Option<PartitionStateDetails>,
    pub(super) children: Vec<NodeChild>,
}

#[derive(Debug)]
pub(super) enum NodeChild {
    Partition(PartitionNode),
    Vector {
        key: String,
        vector: Option<Vec<f32>>,
    },
}

pub(super) fn parse_tree_format(input: &str) -> Result<ParsedTree> {
    let mut max_indent = 0usize;
    let mut max_partition_key = ROOT_KEY;

    // First pass: detect max partition depth (to infer the root level) and the
    // maximum partition key, so we can allocate new IDs after loading.
    for line in input.lines() {
        let line = line.trim_end();
        if line.ends_with('│') {
            continue;
        }
        let Some(bullet_idx) = line.find("• ") else {
            continue;
        };

        let after = &line[bullet_idx + "• ".len()..];
        let first = after.as_bytes().first().copied().unwrap_or_default();
        if !first.is_ascii_digit() {
            // Leaf vector line; doesn't increase root level.
            continue;
        }

        let indent = get_index_format_indent(line);
        max_indent = max_indent.max(indent);

        let key_str = after
            .split_whitespace()
            .next()
            .ok_or_else(|| anyhow!("malformed partition line: {}", line))?;
        let pk: u64 = key_str.parse()?;
        max_partition_key = max_partition_key.max(pk);
    }

    let root_level = (max_indent + 1) as u32;

    let mut stack: Vec<(usize, PartitionNode)> = Vec::new();
    let mut root: Option<PartitionNode> = None;

    for raw in input.lines() {
        let line = raw.trim_end();
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed == "│" {
            continue;
        }

        let Some(bullet_idx) = line.find("• ") else {
            continue;
        };

        let indent = get_index_format_indent(line);
        let payload = line[bullet_idx + "• ".len()..].trim();
        if payload.is_empty() {
            continue;
        }

        let first = payload.as_bytes()[0];
        if first.is_ascii_digit() {
            close_tree_stack(&mut stack, indent, &mut root)?;
            let node = parse_partition_payload(payload)?;
            stack.push((indent, node));
            continue;
        }

        let (key, vec) = parse_leaf_payload(payload)?;
        let parent = stack
            .last_mut()
            .ok_or_else(|| anyhow!("leaf vector without a parent partition"))?;
        if parent.0 + 1 != indent {
            return Err(anyhow!("unexpected leaf indent at line {}", line));
        }
        parent
            .1
            .children
            .push(NodeChild::Vector { key, vector: vec });
    }

    close_tree_stack(&mut stack, 0, &mut root)?;

    let root = root.ok_or_else(|| anyhow!("empty tree"))?;

    Ok(ParsedTree {
        root,
        root_level,
        max_partition_key,
    })
}

fn close_tree_stack(
    stack: &mut Vec<(usize, PartitionNode)>,
    next_indent: usize,
    root: &mut Option<PartitionNode>,
) -> Result<()> {
    while let Some((indent, _)) = stack.last() {
        if *indent < next_indent {
            break;
        }
        let (child_indent, child) = stack.pop().unwrap();
        if let Some((parent_indent, parent)) = stack.last_mut() {
            if *parent_indent + 1 != child_indent {
                return Err(anyhow!("unexpected partition indent while closing"));
            }
            parent.children.push(NodeChild::Partition(child));
        } else if root.replace(child).is_some() {
            return Err(anyhow!("multiple root partitions"));
        }
    }
    Ok(())
}

fn parse_partition_payload(payload: &str) -> Result<PartitionNode> {
    let (key_str, rest) = payload.split_once(' ').unwrap_or((payload, ""));
    let key: u64 = key_str.parse()?;

    let rest = rest.trim();
    let (centroid, rest) = if let Some(start) = rest.find('[') {
        let end = rest[start..]
            .find(']')
            .ok_or_else(|| anyhow!("unterminated centroid vector"))?
            + start;
        let vec_str = &rest[start..=end];
        let centroid = if vec_str == "[MISSING]" {
            None
        } else {
            Some(parse_vector(vec_str)?)
        };
        (centroid, rest[end + 1..].trim())
    } else {
        (None, rest)
    };

    let state_details = if let Some(start) = rest.find('(') {
        let end = rest[start..]
            .find(')')
            .ok_or_else(|| anyhow!("unterminated state details"))?
            + start;
        let s = rest[start + 1..end].trim();
        Some(parse_state_details(s)?)
    } else {
        None
    };

    Ok(PartitionNode {
        key,
        centroid,
        state_details,
        children: Vec::new(),
    })
}

fn parse_leaf_payload(payload: &str) -> Result<(String, Option<Vec<f32>>)> {
    let mut parts = payload.splitn(2, ' ');
    let key = parts
        .next()
        .ok_or_else(|| anyhow!("malformed leaf line"))?
        .to_string();
    let rest = parts.next().unwrap_or("").trim();
    if rest.is_empty() {
        return Ok((key, None));
    }
    if rest.starts_with("[MISSING]") {
        return Ok((key, None));
    }
    if let Some(start) = rest.find('[') {
        let end = rest[start..]
            .find(']')
            .ok_or_else(|| anyhow!("unterminated vector literal"))?
            + start;
        let vec_str = &rest[start..=end];
        return Ok((key, Some(parse_vector(vec_str)?)));
    }
    Ok((key, None))
}

fn parse_state_details(s: &str) -> Result<PartitionStateDetails> {
    let mut details = PartitionStateDetails::default();
    details.timestamp = std::time::SystemTime::UNIX_EPOCH;

    let (state_str, suffix) = s.split_once(':').unwrap_or((s, ""));
    let state_str = state_str.trim();
    let suffix = suffix.trim();
    let state = match state_str {
        "Ready" => PartitionState::Ready,
        "Splitting" => PartitionState::Splitting,
        "DrainingForSplit" => PartitionState::DrainingForSplit,
        "DeletingForSplit" | "DeletingForSplitState" => PartitionState::DeletingForSplit,
        "AddingLevel" => PartitionState::AddingLevel,
        "Merging" => PartitionState::Merging,
        "Updating" => PartitionState::Updating,
        "Missing" => PartitionState::Missing,
        other => return Err(anyhow!("unknown partition state {}", other)),
    };
    details.state = state;

    if suffix.is_empty() {
        return Ok(details);
    }

    if state == PartitionState::Updating {
        details.source = suffix.trim().parse::<u64>()?;
        return Ok(details);
    }

    let mut parts = suffix.split(',');
    if let Some(p1) = parts.next() {
        let p1 = p1.trim();
        if !p1.is_empty() {
            details.target1 = p1.parse::<u64>()?;
        }
    }
    if let Some(p2) = parts.next() {
        let p2 = p2.trim();
        if !p2.is_empty() {
            details.target2 = p2.parse::<u64>()?;
        }
    }
    Ok(details)
}

fn get_index_format_indent(line: &str) -> usize {
    // Compute level for line containing the "• " marker.
    if let Some(idx) = line.find("• ") {
        let prefix = &line[..idx];
        // The runner prints the tree using fixed-width "glyph blocks":
        // each level adds exactly 4 characters (`└───`, `├───`, `│   `, or
        // `    `). Counting characters keeps this parser simple.
        return prefix.chars().count() / 4;
    }
    // Otherwise this is likely a line ending with "│".
    line.chars().count() / 4 + 1
}

#[cfg(test)]
mod tests {
    use spfresh::partition_meta::PartitionState;

    use super::*;

    #[test]
    fn test_parse_tree_root_with_one_vector() {
        let input = "\
• 1 [0, 0]
│
└───• vec0 [1, 2]
";

        let tree = parse_tree_format(input).unwrap();
        assert_eq!(tree.root.key, 1);
        assert_eq!(tree.root_level, 1);
        assert_eq!(tree.max_partition_key, 1);

        assert_eq!(tree.root.children.len(), 1);
        match &tree.root.children[0] {
            NodeChild::Vector { key, vector } => {
                assert_eq!(key, "vec0");
                assert_eq!(vector.as_deref(), Some(&[1.0, 2.0][..]));
            }
            NodeChild::Partition(_) => panic!("expected leaf vector child"),
        }
    }

    #[test]
    fn test_parse_tree_nested_partition_and_state_details() {
        let input = "\
• 1 [0, 0]
│
└───• 2 [1, 1] (Splitting:3,4)
    │
    └───• vec0 [1, 2]
";

        let tree = parse_tree_format(input).unwrap();
        assert_eq!(tree.root_level, 2);
        assert_eq!(tree.max_partition_key, 2);

        let child = match &tree.root.children[0] {
            NodeChild::Partition(p) => p,
            NodeChild::Vector { .. } => panic!("expected partition child"),
        };
        assert_eq!(child.key, 2);
        assert_eq!(child.centroid.as_deref(), Some(&[1.0, 1.0][..]));

        let details = child.state_details.as_ref().unwrap();
        assert_eq!(details.state, PartitionState::Splitting);
        assert_eq!(details.target1, 3);
        assert_eq!(details.target2, 4);

        assert_eq!(child.children.len(), 1);
        match &child.children[0] {
            NodeChild::Vector { key, vector } => {
                assert_eq!(key, "vec0");
                assert_eq!(vector.as_deref(), Some(&[1.0, 2.0][..]));
            }
            NodeChild::Partition(_) => panic!("expected leaf vector child"),
        }
    }

    #[test]
    fn test_parse_tree_state_details_tolerates_whitespace() {
        let input = "\
• 1 [0, 0]
│
└───• 2 [1, 1] (Splitting : 3 , 4)
    │
    └───• vec0 [1, 2]
";

        let tree = parse_tree_format(input).unwrap();
        let child = match &tree.root.children[0] {
            NodeChild::Partition(p) => p,
            NodeChild::Vector { .. } => panic!("expected partition child"),
        };
        let details = child.state_details.as_ref().unwrap();
        assert_eq!(details.state, PartitionState::Splitting);
        assert_eq!(details.target1, 3);
        assert_eq!(details.target2, 4);
    }

    #[test]
    fn test_parse_state_details_updating_sets_source() {
        let input = "\
• 1 [0, 0]
│
└───• 2 [1, 1] (Updating:7)
";

        let tree = parse_tree_format(input).unwrap();
        let child = match &tree.root.children[0] {
            NodeChild::Partition(p) => p,
            NodeChild::Vector { .. } => panic!("expected partition child"),
        };
        let details = child.state_details.as_ref().unwrap();
        assert_eq!(details.state, PartitionState::Updating);
        assert_eq!(details.source, 7);
    }
}
