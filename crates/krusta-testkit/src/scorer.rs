//! Conformance suite for [`Scorer`] (RFC 0016, "The trait").
//!
//! Give it a scorer and runs to grade, ideally both runs the scorer can grade and runs it
//! cannot (a run without `expected` for a scorer that compares with it). It checks the
//! contract written on the trait:
//!
//! - Every result carries the scorer's name, and a score its direction and kind.
//! - No run makes the scorer fail with `invalid_input`: the graded run is data, not the
//!   caller's input. A code scorer (`kind == Code`) never fails at all: it has no model or
//!   service that could. A judge scorer may fail (its model is down); check its codes in
//!   your own tests.
//! - A code scorer (`kind == Code`) returns the same result for the same run.
//! - Dropping a scoring future after its first poll is harmless: the scorer still works.
//!
//! ```
//! # fn main() {
//! # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
//! use krusta_core::async_trait;
//! use krusta_core::id::ScorerName;
//! use krusta_core::score::*;
//!
//! struct Answered(ScorerInfo);
//!
//! #[async_trait]
//! impl Scorer for Answered {
//!     fn info(&self) -> &ScorerInfo {
//!         &self.0
//!     }
//!     async fn score(&self, input: &ScoreInput) -> krusta_core::Result<ScoreResult> {
//!         let answered = !input.output_text().is_empty();
//!         Ok(self.0.score(ScoreValue::from_bool(answered)).into())
//!     }
//! }
//!
//! let scorer = Answered(ScorerInfo::new(
//!     ScorerName::from_static("answered"),
//!     ScoreDirection::HigherIsBetter,
//!     ScorerKind::Code,
//!     "The agent answered.",
//! ));
//! use krusta_core::message::Message;
//! let run = |answer: &str| {
//!     ScoreInput::new(vec![Message::user("hi")], vec![Message::assistant(answer)])
//! };
//! let runs = [run("hello"), run("")];
//! krusta_testkit::scorer::run_all(&scorer, &runs).await;
//! # });
//! # }
//! ```

use futures_util::FutureExt;
use krusta_core::ErrorCode;
use krusta_core::score::{ScoreInput, ScoreResult, Scorer, ScorerKind};

/// Runs every check on every run in `runs`.
///
/// # Panics
///
/// On the first broken rule, naming the run by its position.
pub async fn run_all<S: Scorer + ?Sized>(scorer: &S, runs: &[ScoreInput]) {
    assert!(!runs.is_empty(), "give the scorer suite at least one run");
    for (index, run) in runs.iter().enumerate() {
        results_carry_the_scorer_info(scorer, run, index).await;
        if scorer.info().kind == ScorerKind::Code {
            code_scorers_are_deterministic(scorer, run, index).await;
        }
    }
    dropping_a_score_is_harmless(scorer, &runs[0]).await;
}

/// Scores `run`; panics when the scorer fails with `invalid_input`, or fails at all for a
/// code scorer. Returns `None` for other errors of a judge scorer (a model that is down is
/// not a contract violation).
async fn score<S: Scorer + ?Sized>(
    scorer: &S,
    run: &ScoreInput,
    index: usize,
) -> Option<ScoreResult> {
    match scorer.score(run).await {
        Ok(result) => Some(result),
        Err(err) => {
            assert_ne!(
                scorer.info().kind,
                ScorerKind::Code,
                "code scorer `{}` failed run {index} ({err}); a run it cannot grade is \
                 `not_scorable`",
                scorer.info().name
            );
            assert_ne!(
                err.code(),
                ErrorCode::InvalidInput,
                "scorer `{}` failed run {index} with `invalid_input` ({err}); the graded run is \
                 data, so a run it cannot grade is `not_scorable`, and bad data from a model is `model`",
                scorer.info().name
            );
            None
        }
    }
}

/// The result names the scorer; a score carries its direction and kind.
pub async fn results_carry_the_scorer_info<S: Scorer + ?Sized>(
    scorer: &S,
    run: &ScoreInput,
    index: usize,
) {
    let info = scorer.info();
    let Some(result) = score(scorer, run, index).await else {
        return;
    };
    match &result {
        ScoreResult::Scored(score) => {
            assert_eq!(score.scorer, info.name, "run {index}: score name");
            assert_eq!(
                score.direction, info.direction,
                "scorer `{}`, run {index}: score direction",
                info.name
            );
            assert_eq!(
                score.kind, info.kind,
                "scorer `{}`, run {index}: score kind",
                info.name
            );
        }
        ScoreResult::NotScorable(not) => {
            assert_eq!(not.scorer, info.name, "run {index}: not_scorable name");
            assert!(
                !not.reason.trim().is_empty(),
                "scorer `{}`, run {index}: a not_scorable result says why",
                info.name
            );
        }
        _ => panic!(
            "scorer `{}`, run {index}: returned a result type this version does not know",
            info.name
        ),
    }
}

/// A code scorer gives the same result twice.
pub async fn code_scorers_are_deterministic<S: Scorer + ?Sized>(
    scorer: &S,
    run: &ScoreInput,
    index: usize,
) {
    let first = score(scorer, run, index).await;
    let second = score(scorer, run, index).await;
    assert_eq!(
        first,
        second,
        "code scorer `{}`, run {index}: the same run gave two results",
        scorer.info().name
    );
}

/// A scoring future dropped after one poll leaves the scorer working.
pub async fn dropping_a_score_is_harmless<S: Scorer + ?Sized>(scorer: &S, run: &ScoreInput) {
    let first_poll = scorer.score(run).now_or_never();
    drop(first_poll);
    if let Err(err) = scorer.score(run).await {
        assert_ne!(
            err.code(),
            ErrorCode::InvalidInput,
            "scorer `{}` failed with `invalid_input` after a dropped score",
            scorer.info().name
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::async_trait;
    use krusta_core::id::ScorerName;
    use krusta_core::message::Message;
    use krusta_core::score::{ScoreDirection, ScoreValue, ScorerInfo};
    use krusta_core::{Error, Result};

    /// A scorer that breaks one rule.
    enum Broken {
        InvalidInput,
        Backend,
        WrongName,
        Random(std::sync::atomic::AtomicU8),
    }

    fn info() -> &'static ScorerInfo {
        static INFO: std::sync::OnceLock<ScorerInfo> = std::sync::OnceLock::new();
        INFO.get_or_init(|| {
            ScorerInfo::new(
                ScorerName::from_static("broken"),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Code,
                "Breaks the contract.",
            )
        })
    }

    #[async_trait]
    impl Scorer for Broken {
        fn info(&self) -> &ScorerInfo {
            info()
        }

        async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
            match self {
                Self::InvalidInput => Err(Error::invalid_input("bad run")),
                Self::Backend => Err(Error::new(ErrorCode::Backend, "down")),
                Self::WrongName => {
                    let mut score = info().score(ScoreValue::ONE);
                    score.scorer = ScorerName::from_static("other");
                    Ok(score.into())
                }
                Self::Random(n) => {
                    let n = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok(info().score(ScoreValue::from_bool(n % 2 == 0)).into())
                }
            }
        }
    }

    fn runs() -> [ScoreInput; 1] {
        [ScoreInput::new(
            vec![Message::user("q")],
            vec![Message::assistant("a")],
        )]
    }

    #[tokio::test]
    #[should_panic(expected = "invalid_input")]
    async fn catches_invalid_input() {
        run_all(&Broken::InvalidInput, &runs()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "code scorer `broken` failed")]
    async fn catches_a_failing_code_scorer() {
        run_all(&Broken::Backend, &runs()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "score name")]
    async fn catches_a_wrong_name() {
        run_all(&Broken::WrongName, &runs()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "two results")]
    async fn catches_a_nondeterministic_code_scorer() {
        run_all(&Broken::Random(0.into()), &runs()).await;
    }
}
