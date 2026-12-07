//! Edit distance and friends, shared by the similarity check and the text scorers.

use krusta_core::{Error, Result};

/// Texts whose combined length (in characters) passes this are compared on a blocking
/// thread, since comparing costs O(n·m) (AGENTS.md rule 13).
pub(crate) const INLINE_LIMIT: usize = 4_096;

/// How two texts compare.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Comparison {
    /// `1 - levenshtein / max(len)`; 1 for two empty texts.
    pub(crate) similarity: f64,
    /// Characters of `b` not in the longest common subsequence.
    pub(crate) inserted: usize,
    /// Characters of `a` not in the longest common subsequence.
    pub(crate) deleted: usize,
    /// Length of the longest common subsequence.
    pub(crate) kept: usize,
}

/// Compares `a` (expected) with `b` (actual), on characters.
pub(crate) fn compare(a: &str, b: &str) -> Comparison {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let longest = a.len().max(b.len());
    let similarity = if longest == 0 {
        1.0
    } else {
        #[expect(
            clippy::cast_precision_loss,
            reason = "lengths are far below 2^52 characters"
        )]
        let ratio = levenshtein(&a, &b) as f64 / longest as f64;
        1.0 - ratio
    };
    let kept = lcs(&a, &b);
    Comparison {
        similarity,
        inserted: b.len() - kept,
        deleted: a.len() - kept,
        kept,
    }
}

/// Compares on the current task, or on a blocking thread for long texts.
pub(crate) async fn compare_async(a: String, b: String) -> Result<Comparison> {
    if a.chars().count() + b.chars().count() <= INLINE_LIMIT {
        return Ok(compare(&a, &b));
    }
    tokio::task::spawn_blocking(move || compare(&a, &b))
        .await
        .map_err(|err| Error::internal("text comparison stopped").with_source(err))
}

/// Levenshtein distance, two rows at a time.
fn levenshtein(a: &[char], b: &[char]) -> usize {
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    let mut current = vec![0; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        current[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let substitution = previous[j] + usize::from(ca != cb);
            current[j + 1] = substitution.min(previous[j + 1] + 1).min(current[j] + 1);
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous[b.len()]
}

/// Length of the longest common subsequence, two rows at a time.
fn lcs(a: &[char], b: &[char]) -> usize {
    let mut previous = vec![0; b.len() + 1];
    let mut current = vec![0; b.len() + 1];
    for ca in a {
        for (j, cb) in b.iter().enumerate() {
            current[j + 1] = if ca == cb {
                previous[j] + 1
            } else {
                previous[j + 1].max(current[j])
            };
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous[b.len()]
}

/// Lowercases and collapses runs of whitespace into one space.
pub(crate) fn normalize(text: &str) -> String {
    text.split_whitespace()
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

/// The words of `text`, lowercased, without punctuation around them.
pub(crate) fn words(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| !(c.is_alphanumeric() || c == '\'' || c == '-'))
        .map(|word| word.trim_matches(|c| c == '\'' || c == '-').to_lowercase())
        .filter(|word| !word.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distances_match_known_values() {
        let c = compare("kitten", "sitting");
        assert!((c.similarity - (1.0 - 3.0 / 7.0)).abs() < 1e-9);
        assert_eq!(c.kept, 4);
        assert_eq!(c.deleted, 2);
        assert_eq!(c.inserted, 3);
        assert_eq!(compare("", "").similarity, 1.0);
        assert_eq!(compare("abc", "").similarity, 0.0);
        assert_eq!(compare("ação", "ação").similarity, 1.0);
    }

    #[tokio::test]
    async fn long_texts_compare_off_the_runtime() {
        let a = "a".repeat(3_000);
        let b = "a".repeat(2_999) + "b";
        let c = compare_async(a, b).await.unwrap();
        assert!(c.similarity > 0.99);
    }

    #[test]
    fn words_and_normalization() {
        assert_eq!(normalize("  Hello\n  World "), "hello world");
        let w: Vec<_> = words("Don't stop: e-mail, 42!").collect();
        assert_eq!(w, ["don't", "stop", "e-mail", "42"]);
    }
}
