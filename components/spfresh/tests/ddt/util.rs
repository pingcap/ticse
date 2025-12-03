//! Small helpers shared by the DDT runner.
//!
//! These helpers are intentionally "boring" and deterministic, because the
//! golden-output DDT files depend on stable formatting.
use anyhow::{Result, anyhow};
use spfresh::{DistanceMetric, VectorRef, vector::measure_distance};

use crate::dataset::Dataset;

pub(super) fn parse_distance_metric(s: &str) -> Result<DistanceMetric> {
    match s.to_ascii_lowercase().as_str() {
        "l2squared" | "l2" | "euclidean" => Ok(DistanceMetric::L2Squared),
        "cosine" => Ok(DistanceMetric::Cosine),
        "innerproduct" | "ip" => Ok(DistanceMetric::InnerProduct),
        other => Err(anyhow!("unknown distance-metric {}", other)),
    }
}

pub(super) fn parse_rot_algorithm(s: &str) -> Result<spfresh::rot::RotAlgorithm> {
    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(spfresh::rot::RotAlgorithm::None),
        "matrix" => Ok(spfresh::rot::RotAlgorithm::Matrix),
        "givens" => Ok(spfresh::rot::RotAlgorithm::Givens),
        other => Err(anyhow!("unknown rot-algorithm {}", other)),
    }
}

pub(super) fn parse_vector(s: &str) -> Result<Vec<f32>> {
    let s = s.trim();
    if !s.starts_with('[') || !s.ends_with(']') {
        return Err(anyhow!("invalid vector literal: {}", s));
    }
    let inner = &s[1..s.len() - 1];
    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    inner
        .split(',')
        .map(|p| p.trim().parse::<f32>().map_err(|e| anyhow!("{}", e)))
        .collect()
}

pub(super) fn parse_key_and_vector(line: &str) -> Result<(String, Vec<f32>)> {
    let (key, vec) = line
        .split_once(':')
        .ok_or_else(|| anyhow!("expected `key: [..]`, got {}", line))?;
    Ok((key.trim().to_string(), parse_vector(vec.trim())?))
}

pub(super) fn display_key_bytes(key: &[u8]) -> String {
    std::str::from_utf8(key)
        .map(|s| s.to_string())
        .unwrap_or_else(|_| format!("{:?}", key))
}

pub(super) fn fmt_f64(v: f64, decimals: usize) -> String {
    // Keep formatting stable:
    // - Round to a fixed number of decimals.
    // - Trim trailing zeros (and a dangling decimal point).
    // - Print integers without a decimal point.
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        };
    }
    let scale = 10_f64.powi(decimals as i32);
    let rounded = (v * scale).round() / scale;
    if (rounded - rounded.round()).abs() < 1e-9 {
        return format!("{}", rounded.round() as i64);
    }
    let mut s = format!("{:.*}", decimals, rounded);
    while s.contains('.') && s.ends_with('0') {
        s.pop();
    }
    if s.ends_with('.') {
        s.pop();
    }
    s
}

pub(super) fn fmt_vec(v: &[f32], decimals: usize) -> String {
    let mut out = String::from("[");
    for (i, x) in v.iter().enumerate() {
        if i != 0 {
            out.push_str(", ");
        }
        out.push_str(&fmt_f64(*x as f64, decimals));
    }
    out.push(']');
    out
}

pub(super) fn guess_dims_from_input(input: &str) -> Option<usize> {
    for line in input.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok((_, vec)) = parse_key_and_vector(line) {
            return Some(vec.len());
        }
    }
    None
}

pub(super) fn guess_dims_from_tree(input: &str) -> Option<usize> {
    for line in input.lines() {
        let line = line.trim();
        if let Some(start) = line.find('[') {
            let tail = &line[start..];
            if let Some(end) = tail.find(']') {
                let vec = &tail[..=end];
                if vec == "[MISSING]" {
                    continue;
                }
                if let Ok(v) = parse_vector(vec) {
                    return Some(v.len());
                }
            }
        }
    }
    None
}

pub(super) fn brute_force_topk(
    dataset: &Dataset,
    metric: DistanceMetric,
    query: &[f32],
    base_count: usize,
    k: usize,
) -> Result<Vec<Vec<u8>>> {
    if query.len() != dataset.dims() {
        return Err(anyhow!("query dims mismatch"));
    }
    let q = VectorRef::from_f32(query);

    let mut scored: Vec<(f64, Vec<u8>)> = (0..base_count.min(dataset.count()))
        .map(|i| {
            let dist = measure_distance(metric, q, dataset.vector_ref(i));
            (dist, format!("vec{}", i).into_bytes())
        })
        .collect();
    scored.sort_by(|(da, ka), (db, kb)| {
        da.partial_cmp(db)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| ka.cmp(kb))
    });
    scored.truncate(k);
    Ok(scored.into_iter().map(|(_, k)| k).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::load_dataset_by_filename;

    #[test]
    fn test_parse_vector_and_key_and_vector() {
        assert_eq!(parse_vector("[]").unwrap(), Vec::<f32>::new());
        assert_eq!(parse_vector("[1, 2,3]").unwrap(), vec![1.0, 2.0, 3.0]);
        parse_vector("not-a-vector").unwrap_err();

        let (k, v) = parse_key_and_vector("k1: [1, 2]").unwrap();
        assert_eq!(k, "k1");
        assert_eq!(v, vec![1.0, 2.0]);
    }

    #[test]
    fn test_fmt_f64_and_vec_are_compact_and_rounded() {
        assert_eq!(fmt_f64(1.0, 4), "1");
        assert_eq!(fmt_f64(1.23456, 4), "1.2346");
        assert_eq!(fmt_f64(1.2300, 4), "1.23");
        assert_eq!(fmt_f64(f64::NAN, 4), "NaN");
        assert_eq!(fmt_f64(f64::INFINITY, 4), "inf");
        assert_eq!(fmt_f64(f64::NEG_INFINITY, 4), "-inf");

        assert_eq!(fmt_vec(&[1.0, 2.0], 2), "[1, 2]");
    }

    #[test]
    fn test_guess_dims_helpers() {
        assert_eq!(guess_dims_from_input("k: [1, 2, 3]\n"), Some(3));
        assert_eq!(guess_dims_from_tree("• 1 [0, 0, 0]\n"), Some(3));
        assert_eq!(guess_dims_from_tree("• 1 [MISSING]\n"), None);
    }

    #[test]
    fn test_display_key_bytes_prefers_utf8() {
        assert_eq!(display_key_bytes(b"abc"), "abc");
        assert_eq!(display_key_bytes(&[0xff]), "[255]");
    }

    #[test]
    fn test_brute_force_topk_includes_self_vector() {
        let dataset = load_dataset_by_filename("random-20d-1k.gob").unwrap();
        let query = dataset.vector_owned(0);
        let keys = brute_force_topk(
            &dataset,
            DistanceMetric::L2Squared,
            &query,
            dataset.count(),
            5,
        )
        .unwrap();

        assert_eq!(keys.first().unwrap().as_slice(), b"vec0");
        brute_force_topk(&dataset, DistanceMetric::L2Squared, &[0.0], 1, 1).unwrap_err();
    }
}
