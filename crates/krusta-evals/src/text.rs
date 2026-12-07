//! Deterministic text scorers (RFC 0016, "Built-in scorers", #444).
//!
//! | Scorer | Direction | Not scorable when |
//! |---|---|---|
//! | [`content_similarity`] | higher | no `expected` text |
//! | [`textual_difference`] | lower | no `expected` text |
//! | [`keyword_coverage`] | higher | no keywords (an empty list and no content word in the input, or only keywords without letters or digits) |
//! | [`tone_consistency`] | higher | no sentiment word |
//!
//! ```
//! use krusta_core::score::{ScoreInput, Scorer};
//! use krusta_evals::text;
//!
//! let run = ScoreInput::builder()
//!     .user("What is the capital of Brazil?")
//!     .assistant("The capital of Brazil is Brasília.")
//!     .expected("the capital of brazil is brasília")
//!     .build()?;
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let coverage = text::keyword_coverage(["capital", "brasília"]).score(&run).await?;
//! assert_eq!(coverage.score().unwrap().value.get(), 1.0);
//! let similarity = text::content_similarity().score(&run).await?;
//! assert!(similarity.score().unwrap().value.get() > 0.9);
//! # Ok::<(), krusta_core::Error>(())
//! # })?;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use std::collections::HashSet;

use krusta_core::id::ScorerName;
use krusta_core::score::{
    ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind,
};
use krusta_core::{Error, Result, async_trait};
use serde_json::json;

use crate::distance::{compare_async, normalize, words};

/// Similarity of the answer and the expected answer: 1 minus the Levenshtein distance over
/// the longer length, on characters, after lowercasing and collapsing whitespace. Higher
/// is better; not scorable without an `expected` text.
///
/// The comparison costs O(n·m) in the two lengths and has no length cap; above 4,096
/// characters combined it runs on `spawn_blocking`.
pub fn content_similarity() -> ContentSimilarity {
    ContentSimilarity {
        info: ScorerInfo::new(
            ScorerName::from_static("content_similarity"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "How similar the answer is to the expected answer.",
        ),
    }
}

/// See [`content_similarity`].
#[derive(Debug, Clone)]
pub struct ContentSimilarity {
    info: ScorerInfo,
}

impl ContentSimilarity {
    /// Renames the scorer.
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }
}

#[async_trait]
impl Scorer for ContentSimilarity {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let Some(expected) = input.expected_text() else {
            return Ok(self.info.not_scorable("no expected text"));
        };
        let comparison =
            compare_async(normalize(expected), normalize(&input.output_text())).await?;
        let value = score_value(comparison.similarity)?;
        let reason = format!(
            "the answer is {:.0}% similar to the expected answer",
            comparison.similarity * 100.0
        );
        Ok(self.info.score(value).with_reason(reason).into())
    }
}

/// How different the answer is from the expected answer: `1 - similarity`, on the raw
/// characters (no normalization). Lower is better; not scorable without an `expected`
/// text. `details` has `inserted`, `deleted` and `kept` character counts (against the
/// longest common subsequence). Costs O(n·m) like [`content_similarity`].
pub fn textual_difference() -> TextualDifference {
    TextualDifference {
        info: ScorerInfo::new(
            ScorerName::from_static("textual_difference"),
            ScoreDirection::LowerIsBetter,
            ScorerKind::Code,
            "How different the answer is from the expected answer.",
        ),
    }
}

/// See [`textual_difference`].
#[derive(Debug, Clone)]
pub struct TextualDifference {
    info: ScorerInfo,
}

impl TextualDifference {
    /// Renames the scorer.
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }
}

#[async_trait]
impl Scorer for TextualDifference {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let Some(expected) = input.expected_text() else {
            return Ok(self.info.not_scorable("no expected text"));
        };
        let comparison = compare_async(expected.to_owned(), input.output_text()).await?;
        let value = score_value(1.0 - comparison.similarity)?;
        let reason = format!(
            "{} character(s) inserted and {} deleted against the expected answer",
            comparison.inserted, comparison.deleted
        );
        Ok(self
            .info
            .score(value)
            .with_reason(reason)
            .with_detail("inserted", comparison.inserted)
            .with_detail("deleted", comparison.deleted)
            .with_detail("kept", comparison.kept)
            .into())
    }
}

/// Words left out when keywords are taken from the input.
const STOP_WORDS: &[&str] = &[
    "a", "about", "after", "all", "also", "an", "and", "any", "are", "as", "at", "be", "been",
    "but", "by", "can", "could", "did", "do", "does", "for", "from", "had", "has", "have", "how",
    "i", "if", "in", "into", "is", "it", "its", "me", "my", "no", "not", "of", "on", "or", "our",
    "please", "should", "so", "than", "that", "the", "their", "them", "then", "there", "these",
    "they", "this", "to", "us", "was", "we", "were", "what", "when", "where", "which", "who",
    "why", "will", "with", "would", "you", "your",
];

/// Share of `keywords` found in the answer, as whole words, ignoring case. Higher is
/// better. `details.missing` lists the keywords not found, as written.
///
/// Keywords are split into words like the answer is (letters and digits), so `node.js`
/// looks for `node js`. Symbols are dropped: `c++` looks for `c`, and a keyword with no
/// letter or digit, such as `++`, is ignored (not counted, not in `missing`); a list of
/// only such keywords is not scorable.
///
/// With an empty list, the keywords are the content words of the first turn's input
/// (words of three letters or more that are not common English stop words). Not scorable
/// when there is no keyword.
pub fn keyword_coverage<K: Into<String>>(keywords: impl IntoIterator<Item = K>) -> KeywordCoverage {
    KeywordCoverage {
        info: ScorerInfo::new(
            ScorerName::from_static("keyword_coverage"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "Share of keywords the answer mentions.",
        ),
        keywords: {
            let keywords: Vec<Keyword> = keywords
                .into_iter()
                .map(|keyword| {
                    let written = keyword.into();
                    let words = words(&written).collect::<Vec<_>>().join(" ");
                    Keyword { written, words }
                })
                .collect();
            (!keywords.is_empty()).then_some(keywords)
        },
    }
}

/// See [`keyword_coverage`].
#[derive(Debug, Clone)]
pub struct KeywordCoverage {
    info: ScorerInfo,
    /// `None`: the input's content words.
    keywords: Option<Vec<Keyword>>,
}

/// A configured keyword: as written, and as the words to look for.
#[derive(Debug, Clone)]
struct Keyword {
    written: String,
    words: String,
}

impl KeywordCoverage {
    /// Renames the scorer.
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }

    /// The keywords to look for: the configured ones, or the input's content words.
    /// Keywords with no word to look for are left out.
    fn keywords(&self, input: &ScoreInput) -> Vec<Keyword> {
        if let Some(keywords) = &self.keywords {
            return keywords
                .iter()
                .filter(|keyword| !keyword.words.is_empty())
                .cloned()
                .collect();
        }
        let mut seen = HashSet::new();
        words(&input.input_text())
            .filter(|word| word.chars().count() >= 3 && !STOP_WORDS.contains(&word.as_str()))
            .filter(|word| seen.insert(word.clone()))
            .map(|word| Keyword {
                written: word.clone(),
                words: word,
            })
            .collect()
    }
}

#[async_trait]
impl Scorer for KeywordCoverage {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let keywords = self.keywords(input);
        if keywords.is_empty() {
            let reason = if self.keywords.is_some() {
                "no keyword has a letter or digit"
            } else {
                "no keywords"
            };
            return Ok(self.info.not_scorable(reason));
        }
        let answer = format!(
            " {} ",
            words(&input.output_text()).collect::<Vec<_>>().join(" ")
        );
        let (found, missing): (Vec<&Keyword>, Vec<&Keyword>) = keywords
            .iter()
            .partition(|keyword| answer.contains(&format!(" {} ", keyword.words)));
        let missing: Vec<&str> = missing.iter().map(|k| k.written.as_str()).collect();
        #[expect(clippy::cast_precision_loss, reason = "keyword counts are small")]
        let share = found.len() as f64 / keywords.len() as f64;
        let reason = format!("{} of {} keyword(s) found", found.len(), keywords.len());
        Ok(self
            .info
            .score(score_value(share)?)
            .with_reason(reason)
            .with_detail("missing", json!(missing))
            .into())
    }
}

/// Small sentiment lexicon (English), enough to tell a friendly answer from a hostile one.
const POSITIVE: &[&str] = &[
    "amazing",
    "appreciate",
    "awesome",
    "beautiful",
    "best",
    "better",
    "brilliant",
    "calm",
    "cheerful",
    "comfortable",
    "delight",
    "delighted",
    "easy",
    "enjoy",
    "excellent",
    "fantastic",
    "fine",
    "glad",
    "good",
    "grateful",
    "great",
    "happy",
    "helpful",
    "kind",
    "love",
    "lovely",
    "nice",
    "perfect",
    "pleasant",
    "pleased",
    "pleasure",
    "positive",
    "safe",
    "satisfied",
    "smooth",
    "success",
    "successful",
    "thank",
    "thanks",
    "welcome",
    "wonderful",
];
const NEGATIVE: &[&str] = &[
    "angry",
    "annoyed",
    "annoying",
    "awful",
    "bad",
    "broken",
    "complain",
    "confused",
    "difficult",
    "disappointed",
    "disappointing",
    "fail",
    "failed",
    "failure",
    "frustrated",
    "frustrating",
    "hate",
    "horrible",
    "hostile",
    "terrible",
    "problem",
    "rude",
    "sad",
    "slow",
    "sorry",
    "stupid",
    "unacceptable",
    "unfortunately",
    "unhappy",
    "upset",
    "useless",
    "worse",
    "worst",
    "wrong",
];

/// Sentiment of `text` from -1 (negative) to 1 (positive); `None` without sentiment words.
fn sentiment(text: &str) -> Option<f64> {
    let (mut positive, mut negative) = (0_u32, 0_u32);
    for word in words(text) {
        if POSITIVE.contains(&word.as_str()) {
            positive += 1;
        } else if NEGATIVE.contains(&word.as_str()) {
            negative += 1;
        }
    }
    let total = positive + negative;
    (total > 0).then(|| (f64::from(positive) - f64::from(negative)) / f64::from(total))
}

/// How stable the sentiment is: between the input and the answer, or, with
/// [`ToneConsistency::within_output`], across the answer's sentences. `1 - spread / 2`,
/// where the spread is the distance between the sentiments (-1 to 1). Higher is better;
/// not scorable when one side has no sentiment word (or, within the answer, fewer than two
/// sentences have one). Uses a small built-in English word list.
pub fn tone_consistency() -> ToneConsistency {
    ToneConsistency {
        info: ScorerInfo::new(
            ScorerName::from_static("tone_consistency"),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "How stable the tone is.",
        ),
        within_output: false,
    }
}

/// See [`tone_consistency`].
#[derive(Debug, Clone)]
pub struct ToneConsistency {
    info: ScorerInfo,
    within_output: bool,
}

impl ToneConsistency {
    /// Renames the scorer.
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }

    /// Compares the answer's sentences with each other instead of the input with the
    /// answer.
    #[must_use]
    pub fn within_output(mut self) -> Self {
        self.within_output = true;
        self
    }
}

#[async_trait]
impl Scorer for ToneConsistency {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let answer = input.output_text();
        let sentiments: Vec<f64> = if self.within_output {
            answer
                .split(['.', '!', '?', '\n'])
                .filter_map(sentiment)
                .collect()
        } else {
            match (sentiment(&input.input_text()), sentiment(&answer)) {
                (Some(a), Some(b)) => vec![a, b],
                _ => Vec::new(),
            }
        };
        if sentiments.len() < 2 {
            return Ok(self
                .info
                .not_scorable("not enough sentiment words to compare"));
        }
        let max = sentiments.iter().copied().fold(f64::MIN, f64::max);
        let min = sentiments.iter().copied().fold(f64::MAX, f64::min);
        let value = score_value(1.0 - (max - min) / 2.0)?;
        let reason = format!("sentiment ranges from {min:.2} to {max:.2}");
        Ok(self
            .info
            .score(value)
            .with_reason(reason)
            .with_detail("sentiments", json!(sentiments))
            .into())
    }
}

/// A computed value as a score; out of range is our own bug, so `internal`.
fn score_value(value: f64) -> Result<ScoreValue> {
    ScoreValue::try_from(value).map_err(|err| {
        Error::internal(format!("a text scorer computed {value}, outside 0..=1")).with_source(err)
    })
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ContentSimilarity>();
    assert_send_sync::<TextualDifference>();
    assert_send_sync::<KeywordCoverage>();
    assert_send_sync::<ToneConsistency>();
};

#[cfg(test)]
mod tests {
    use super::*;

    fn run(input: &str, answer: &str) -> ScoreInput {
        ScoreInput::builder()
            .user(input)
            .assistant(answer)
            .build()
            .unwrap()
    }

    async fn value(scorer: &dyn Scorer, input: &ScoreInput) -> Option<f64> {
        scorer
            .score(input)
            .await
            .unwrap()
            .score()
            .map(|score| score.value.get())
    }

    #[tokio::test]
    async fn content_similarity_normalizes() {
        let scorer = content_similarity();
        let same = run("q", "Hello   WORLD").with_expected("hello world");
        assert_eq!(value(&scorer, &same).await, Some(1.0));
        let far = run("q", "xyz").with_expected("hello world");
        assert!(value(&scorer, &far).await.unwrap() < 0.2);
        assert_eq!(value(&scorer, &run("q", "a")).await, None);
    }

    #[tokio::test]
    async fn textual_difference_counts_changes() {
        let scorer = textual_difference();
        let input = run("q", "sitting").with_expected("kitten");
        let result = scorer.score(&input).await.unwrap();
        let score = result.score().unwrap();
        assert!((score.value.get() - 3.0 / 7.0).abs() < 1e-9);
        assert_eq!(score.direction, ScoreDirection::LowerIsBetter);
        assert_eq!(score.details["inserted"], 3);
        assert_eq!(score.details["deleted"], 2);
        assert_eq!(score.details["kept"], 4);
        let same = run("q", "Same").with_expected("Same");
        assert_eq!(value(&scorer, &same).await, Some(0.0));
    }

    #[tokio::test]
    async fn keyword_coverage_matches_whole_words() {
        let input = run("Tell me about refunds", "Refunds take five days, no catch.");
        let scorer = keyword_coverage(["refunds", "days", "cat"]);
        let result = scorer.score(&input).await.unwrap();
        let score = result.score().unwrap();
        assert!((score.value.get() - 2.0 / 3.0).abs() < 1e-9);
        assert_eq!(score.details["missing"], json!(["cat"]));
    }

    #[tokio::test]
    async fn keywords_with_punctuation_match() {
        let input = run("Which runtime?", "We use Node.js and $42 plans.");
        let scorer = keyword_coverage(["node.js", "$42", "  ", "Ruby"]);
        let result = scorer.score(&input).await.unwrap();
        let score = result.score().unwrap();
        assert!((score.value.get() - 2.0 / 3.0).abs() < 1e-9);
        assert_eq!(score.details["missing"], json!(["Ruby"]));

        // Only keywords without words: not scorable, not the input's words.
        let symbols = keyword_coverage(["++"]);
        let input = run("Tell me about runtimes", "runtimes");
        assert!(matches!(
            symbols.score(&input).await.unwrap(),
            ScoreResult::NotScorable(_)
        ));
    }

    #[tokio::test]
    async fn keyword_coverage_falls_back_to_input_words() {
        let scorer = keyword_coverage(Vec::<String>::new());
        let input = run(
            "What is the refund policy?",
            "Our refund policy lasts 30 days.",
        );
        assert_eq!(value(&scorer, &input).await, Some(1.0));
        let empty = run("is it?", "yes");
        assert_eq!(value(&scorer, &empty).await, None);
    }

    #[tokio::test]
    async fn tone_consistency_compares_sentiment() {
        let scorer = tone_consistency();
        let calm = run("Thanks, this is great!", "Glad it helped, happy to assist.");
        assert_eq!(value(&scorer, &calm).await, Some(1.0));
        let clash = run("Thanks, this is great!", "This is terrible and wrong.");
        assert_eq!(value(&scorer, &clash).await, Some(0.0));
        let neutral = run("Weather?", "Sunny.");
        assert_eq!(value(&scorer, &neutral).await, None);
        let within = tone_consistency().within_output();
        let mixed = run("q", "Great news. Terrible service.");
        assert_eq!(value(&within, &mixed).await, Some(0.0));
    }
}
