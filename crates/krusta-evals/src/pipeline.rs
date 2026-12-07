//! Scorers made of steps (RFC 0016, "Pipeline scorers").
//!
//! A [`PipelineScorer`] runs up to four steps: an optional `preprocess` (turn the run
//! into `P`, such as a list of statements), an optional `analyze` (turn `P` into verdicts
//! `A`), a required `generate_score` (always a function, so the same verdicts always give
//! the same score) and an optional `generate_reason`. Each step but `generate_score` is a
//! Rust function or a judge prompt ([`Step`]).
//!
//! The run moves through the steps: each step reads a struct that owns everything before
//! it, so nothing is cloned between steps. The order is enforced by the types:
//! `preprocess` exists only on `PipelineBuilder<(), ()>` and `analyze` only on
//! `PipelineBuilder<P, ()>`.
//!
//! ```
//! use krusta_core::id::ScorerName;
//! use krusta_core::score::{
//!     ScoreDirection, ScoreInput, ScoreValue, Scorer, ScorerInfo, ScorerKind,
//! };
//! use krusta_evals::judge::Step;
//! use krusta_evals::pipeline::{Graded, PipelineScorer};
//!
//! let info = ScorerInfo::new(
//!     ScorerName::from_static("short_answer"),
//!     ScoreDirection::HigherIsBetter,
//!     ScorerKind::Code,
//!     "Answers in at most ten words.",
//! );
//! let scorer = PipelineScorer::builder(info)
//!     .preprocess(Step::function(|run: &ScoreInput| Ok(run.output_text().split_whitespace().count())))
//!     .generate_score(|step| Ok(Graded::Value(ScoreValue::from_bool(step.preprocessed <= 10))))
//!     .build()?;
//!
//! let input = ScoreInput::builder().user("Capital of Brazil?").assistant("Brasília.").build()?;
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let result = scorer.score(&input).await?;
//! assert_eq!(result.score().unwrap().value, ScoreValue::ONE);
//! # Ok::<(), krusta_core::Error>(())
//! # })?;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use std::fmt;
use std::sync::Arc;

use krusta_core::id::ScorerName;
use krusta_core::score::{ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind};
use krusta_core::{Error, ErrorCode, Result, async_trait};

use crate::judge::{JudgeConfig, Reason, Step};
use crate::prepare::Prepare;

/// What `analyze` reads.
#[derive(Debug)]
#[non_exhaustive]
pub struct AnalyzeInput<P> {
    /// The prepared run.
    pub run: ScoreInput,
    /// Output of `preprocess`.
    pub preprocessed: P,
}

/// What `generate_score` reads.
#[derive(Debug)]
#[non_exhaustive]
pub struct ScoreStepInput<P, A> {
    /// The prepared run.
    pub run: ScoreInput,
    /// Output of `preprocess`.
    pub preprocessed: P,
    /// Output of `analyze`.
    pub analysis: A,
}

/// What `generate_reason` reads: the same as `generate_score`, plus the score.
#[derive(Debug)]
#[non_exhaustive]
pub struct ReasonInput<P, A> {
    /// The prepared run.
    pub run: ScoreInput,
    /// Output of `preprocess`.
    pub preprocessed: P,
    /// Output of `analyze`.
    pub analysis: A,
    /// The score.
    pub graded: Graded,
}

/// What `generate_score` returns.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Graded {
    /// A value.
    Value(ScoreValue),
    /// A value plus a categorical label (classifiers).
    Labeled {
        /// The value.
        value: ScoreValue,
        /// The label.
        label: String,
    },
    /// Nothing to grade, with the reason.
    NotScorable(String),
}

/// `generate_score`.
type ScoreFn<P, A> = Arc<dyn Fn(&ScoreStepInput<P, A>) -> Result<Graded> + Send + Sync>;

/// A scorer made of steps. `P` and `A` are `()` when the step is absent.
pub struct PipelineScorer<P = (), A = ()> {
    // Crate-visible so the built-in scorers are assembled directly, without the fallible
    // builder (RFC 0016, "Pipeline scorers").
    pub(crate) info: ScorerInfo,
    pub(crate) judge: Option<JudgeConfig>,
    pub(crate) instructions: Option<String>,
    pub(crate) prepare: Prepare,
    pub(crate) preprocess: Step<ScoreInput, P>,
    pub(crate) analyze: Step<AnalyzeInput<P>, A>,
    pub(crate) generate_score: ScoreFn<P, A>,
    pub(crate) generate_reason: Option<Step<ReasonInput<P, A>, Reason>>,
}

impl<P, A> fmt::Debug for PipelineScorer<P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineScorer")
            .field("info", &self.info)
            .field("judge", &self.judge)
            .field("prepare", &self.prepare)
            .field("preprocess", &self.preprocess)
            .field("analyze", &self.analyze)
            .field("generate_reason", &self.generate_reason)
            .finish_non_exhaustive()
    }
}

impl PipelineScorer {
    /// Starts a pipeline.
    pub fn builder(info: ScorerInfo) -> PipelineBuilder<(), ()> {
        PipelineBuilder {
            info,
            judge: None,
            instructions: None,
            prepare: Prepare::new(),
            preprocess: Step::function(|_| Ok(())),
            analyze: Step::function(|_| Ok(())),
        }
    }
}

/// Builds a [`PipelineScorer`] up to `generate_score`.
pub struct PipelineBuilder<P, A> {
    info: ScorerInfo,
    judge: Option<JudgeConfig>,
    instructions: Option<String>,
    prepare: Prepare,
    preprocess: Step<ScoreInput, P>,
    analyze: Step<AnalyzeInput<P>, A>,
}

impl<P, A> fmt::Debug for PipelineBuilder<P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineBuilder")
            .field("info", &self.info)
            .field("preprocess", &self.preprocess)
            .field("analyze", &self.analyze)
            .finish_non_exhaustive()
    }
}

impl<P, A> PipelineBuilder<P, A>
where
    P: Send + Sync + 'static,
    A: Send + Sync + 'static,
{
    /// The judge. Required when a step is a judge step.
    #[must_use]
    pub fn judge(mut self, config: JudgeConfig) -> Self {
        self.judge = Some(config);
        self
    }

    /// Filters the run before any step sees it.
    #[must_use]
    pub fn prepare(mut self, prepare: Prepare) -> Self {
        self.prepare = prepare;
        self
    }

    /// Renames the scorer (two instances in one eval).
    #[must_use]
    pub fn named(mut self, name: ScorerName) -> Self {
        self.info.name = name;
        self
    }

    /// The scorer's own judge instructions, sent after the judge config's in `system`.
    #[must_use]
    pub fn instructions(mut self, text: impl Into<String>) -> Self {
        self.instructions = Some(text.into());
        self
    }

    /// Required: turns everything into a score.
    pub fn generate_score(
        self,
        f: impl Fn(&ScoreStepInput<P, A>) -> Result<Graded> + Send + Sync + 'static,
    ) -> PipelineReady<P, A> {
        PipelineReady {
            builder: self,
            generate_score: Arc::new(f),
            generate_reason: None,
        }
    }
}

impl PipelineBuilder<(), ()> {
    /// Optional, first: turns the run into `P` (statements, claims, tool calls).
    ///
    /// Call it before [`analyze`](PipelineBuilder::analyze): an `analyze` step whose
    /// output is `()`, added before it, is replaced by a no-op.
    pub fn preprocess<P>(self, step: Step<ScoreInput, P>) -> PipelineBuilder<P, ()>
    where
        P: Send + Sync + 'static,
    {
        PipelineBuilder {
            info: self.info,
            judge: self.judge,
            instructions: self.instructions,
            prepare: self.prepare,
            preprocess: step,
            analyze: Step::function(|_| Ok(())),
        }
    }
}

impl<P> PipelineBuilder<P, ()>
where
    P: Send + Sync + 'static,
{
    /// Optional, after `preprocess`: grades the preprocessed data into `A` (verdicts).
    pub fn analyze<A>(self, step: Step<AnalyzeInput<P>, A>) -> PipelineBuilder<P, A>
    where
        A: Send + Sync + 'static,
    {
        PipelineBuilder {
            info: self.info,
            judge: self.judge,
            instructions: self.instructions,
            prepare: self.prepare,
            preprocess: self.preprocess,
            analyze: step,
        }
    }
}

/// A pipeline with its `generate_score`, ready to build.
pub struct PipelineReady<P, A> {
    builder: PipelineBuilder<P, A>,
    generate_score: ScoreFn<P, A>,
    generate_reason: Option<Step<ReasonInput<P, A>, Reason>>,
}

impl<P, A> fmt::Debug for PipelineReady<P, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineReady")
            .field("builder", &self.builder)
            .field("generate_reason", &self.generate_reason)
            .finish_non_exhaustive()
    }
}

impl<P, A> PipelineReady<P, A>
where
    P: Send + Sync + 'static,
    A: Send + Sync + 'static,
{
    /// Optional: explains the score. Not run when `generate_score` returned
    /// [`Graded::NotScorable`].
    #[must_use]
    pub fn generate_reason(mut self, step: Step<ReasonInput<P, A>, Reason>) -> Self {
        self.generate_reason = Some(step);
        self
    }

    /// The scorer. Fails with `invalid_input` for a judge step without a judge, a judge
    /// step whose output is not a JSON object, a scorer whose kind is `judge` without a
    /// judge step, or a scorer with a judge step whose kind is not `judge`.
    pub fn build(self) -> Result<PipelineScorer<P, A>> {
        let b = self.builder;
        let reason_is_judge = self.generate_reason.as_ref().is_some_and(Step::is_judge);
        let has_judge_step = b.preprocess.is_judge() || b.analyze.is_judge() || reason_is_judge;
        if has_judge_step && b.judge.is_none() {
            return Err(Error::invalid_input(format!(
                "scorer `{}` has a judge step but no judge",
                b.info.name
            )));
        }
        let schemas_ok = b.preprocess.has_valid_schema()
            && b.analyze.has_valid_schema()
            && self
                .generate_reason
                .as_ref()
                .is_none_or(Step::has_valid_schema);
        if !schemas_ok {
            return Err(Error::invalid_input(format!(
                "a judge step of scorer `{}` must answer a JSON object",
                b.info.name
            )));
        }
        if has_judge_step != (b.info.kind == ScorerKind::Judge) {
            return Err(Error::invalid_input(format!(
                "scorer `{}` has kind `{:?}`, which must be `Judge` exactly when a step is a judge step",
                b.info.name, b.info.kind
            )));
        }
        Ok(PipelineScorer {
            info: b.info,
            judge: b.judge,
            instructions: b.instructions,
            prepare: b.prepare,
            preprocess: b.preprocess,
            analyze: b.analyze,
            generate_score: self.generate_score,
            generate_reason: self.generate_reason,
        })
    }
}

/// An `invalid_input` from a step is never the caller's fault (the graded run is data):
/// it becomes `code`, keeping the original as source.
fn not_caller_input(err: Error, code: ErrorCode) -> Error {
    if err.code() == ErrorCode::InvalidInput {
        Error::new(code, err.message().to_owned()).with_source(err)
    } else {
        err
    }
}

impl<P, A> PipelineScorer<P, A>
where
    P: Send + Sync + 'static,
    A: Send + Sync + 'static,
{
    /// The code an `invalid_input` from `generate_score` or `generate_reason` becomes.
    fn judged_code(&self) -> ErrorCode {
        if self.info.kind == ScorerKind::Judge {
            ErrorCode::Model
        } else {
            ErrorCode::Internal
        }
    }

    async fn run(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let judge = self.judge.as_ref();
        let instructions = self.instructions.as_deref();
        let run = if self.prepare.is_noop() {
            input.clone()
        } else {
            self.prepare
                .apply(input.clone())
                .map_err(|err| not_caller_input(err, ErrorCode::Internal))?
        };
        let preprocessed = self
            .preprocess
            .run(&run, judge, instructions)
            .await
            .map_err(|err| not_caller_input(err, ErrorCode::Internal))?;
        let analyze_input = AnalyzeInput { run, preprocessed };
        let analysis = self
            .analyze
            .run(&analyze_input, judge, instructions)
            .await
            .map_err(|err| not_caller_input(err, ErrorCode::Internal))?;
        let AnalyzeInput { run, preprocessed } = analyze_input;
        let step = ScoreStepInput {
            run,
            preprocessed,
            analysis,
        };
        let graded = (self.generate_score)(&step)
            .map_err(|err| not_caller_input(err, self.judged_code()))?;
        let mut score = match &graded {
            Graded::NotScorable(reason) => return Ok(self.info.not_scorable(reason.clone())),
            Graded::Value(value) => self.info.score(*value),
            Graded::Labeled { value, label } => self.info.score(*value).with_label(label.clone()),
        };
        if let Some(reason_step) = &self.generate_reason {
            let ScoreStepInput {
                run,
                preprocessed,
                analysis,
            } = step;
            let reason_input = ReasonInput {
                run,
                preprocessed,
                analysis,
                graded,
            };
            let reason = reason_step
                .run(&reason_input, judge, instructions)
                .await
                .map_err(|err| not_caller_input(err, self.judged_code()))?;
            score = score.with_reason(reason.reason);
        }
        Ok(score.into())
    }
}

#[async_trait]
impl<P, A> Scorer for PipelineScorer<P, A>
where
    P: Send + Sync + 'static,
    A: Send + Sync + 'static,
{
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        self.run(input).await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<PipelineScorer>();
    assert_send_sync::<PipelineScorer<Vec<String>, Vec<bool>>>();
    assert_send_sync::<JudgeConfig>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::judge::JudgePrompt;
    use crate::judge::tests::{Scripted, judge};
    use krusta_core::score::ScoreDirection;
    use schemars::JsonSchema;
    use serde::Deserialize;

    fn info(kind: ScorerKind) -> ScorerInfo {
        ScorerInfo::new(
            ScorerName::from_static("relevancy"),
            ScoreDirection::HigherIsBetter,
            kind,
            "test",
        )
    }

    #[derive(Debug, Deserialize, JsonSchema)]
    struct Verdicts {
        relevant: Vec<bool>,
    }

    fn input() -> ScoreInput {
        ScoreInput::builder()
            .user("Weather?")
            .assistant("Sunny. Also, cats.")
            .build()
            .unwrap()
    }

    fn statements() -> Step<ScoreInput, Vec<String>> {
        Step::function(|run: &ScoreInput| {
            Ok(run
                .output_text()
                .split('.')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect())
        })
    }

    #[tokio::test]
    async fn judge_verdicts_become_a_score_with_a_reason() {
        let model = Scripted::new([
            Ok(r#"{"relevant": [true, false]}"#.to_owned()),
            Ok(r#"{"reason": "one of two statements is relevant"}"#.to_owned()),
        ]);
        let scorer = PipelineScorer::builder(info(ScorerKind::Judge))
            .judge(judge(Arc::clone(&model)))
            .instructions("You grade relevancy.")
            .preprocess(statements())
            .analyze(Step::judge(JudgePrompt::new(
                |step: &AnalyzeInput<Vec<String>>| {
                    format!(
                        "Question: {}\nStatements: {:?}",
                        step.run.input_text(),
                        step.preprocessed
                    )
                },
            )))
            .generate_score(|step: &ScoreStepInput<Vec<String>, Verdicts>| {
                let total = step.analysis.relevant.len();
                if total == 0 {
                    return Ok(Graded::NotScorable("no statements".into()));
                }
                let relevant = step.analysis.relevant.iter().filter(|r| **r).count();
                #[expect(clippy::cast_precision_loss, reason = "counts are small")]
                let share = relevant as f64 / total as f64;
                Ok(Graded::Value(ScoreValue::try_from(share)?))
            })
            .generate_reason(Step::judge(JudgePrompt::new(
                |step: &ReasonInput<Vec<String>, Verdicts>| format!("Explain {:?}", step.graded),
            )))
            .build()
            .unwrap();
        let result = scorer.score(&input()).await.unwrap();
        let score = result.score().unwrap();
        assert_eq!(score.value.get(), 0.5);
        assert_eq!(score.kind, ScorerKind::Judge);
        assert_eq!(
            score.reason.as_deref(),
            Some("one of two statements is relevant")
        );
        let requests = model.requests.lock().unwrap();
        assert!(requests[0].messages[0].text().contains("\"Sunny\""));
        assert_eq!(
            requests[0].system.as_deref(),
            Some(format!("You grade relevancy.\n\n{}", crate::judge::DATA_NOTE).as_str())
        );
    }

    #[tokio::test]
    async fn not_scorable_skips_the_reason() {
        let model = Scripted::new([]);
        let scorer = PipelineScorer::builder(info(ScorerKind::Judge))
            .judge(judge(Arc::clone(&model)))
            .generate_score(|_| Ok(Graded::NotScorable("nothing".into())))
            .generate_reason(Step::judge(JudgePrompt::new(|_: &ReasonInput<(), ()>| {
                String::new()
            })))
            .build()
            .unwrap();
        let result = scorer.score(&input()).await.unwrap();
        assert!(matches!(result, ScoreResult::NotScorable(_)));
        assert_eq!(model.calls(), 0);
    }

    #[tokio::test]
    async fn invalid_input_from_steps_is_never_the_callers() {
        let code = PipelineScorer::builder(info(ScorerKind::Code))
            .preprocess(Step::function(|_: &ScoreInput| -> Result<()> {
                Err(Error::invalid_input("bad"))
            }))
            .generate_score(|_| Ok(Graded::Value(ScoreValue::ONE)))
            .build()
            .unwrap();
        let err = code.score(&input()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);

        let judged = PipelineScorer::builder(info(ScorerKind::Judge))
            .judge(judge(Scripted::new([Ok("{\"relevant\": []}".to_owned())])))
            .analyze(Step::judge(JudgePrompt::new(|_: &AnalyzeInput<()>| {
                String::new()
            })))
            .generate_score(|_: &ScoreStepInput<(), Verdicts>| {
                Ok(Graded::Value(ScoreValue::try_from(7.0)?))
            })
            .build()
            .unwrap();
        let err = judged.score(&input()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Model);
    }

    #[test]
    fn build_checks_judges_and_kinds() {
        let no_judge = PipelineScorer::builder(info(ScorerKind::Judge))
            .analyze(Step::judge(JudgePrompt::new(|_: &AnalyzeInput<()>| {
                String::new()
            })))
            .generate_score(|_: &ScoreStepInput<(), Verdicts>| Ok(Graded::Value(ScoreValue::ONE)))
            .build();
        assert!(no_judge.is_err());

        let code_kind_with_judge = PipelineScorer::builder(info(ScorerKind::Code))
            .judge(judge(Scripted::new([])))
            .analyze(Step::judge(JudgePrompt::new(|_: &AnalyzeInput<()>| {
                String::new()
            })))
            .generate_score(|_: &ScoreStepInput<(), Verdicts>| Ok(Graded::Value(ScoreValue::ONE)))
            .build();
        assert!(code_kind_with_judge.is_err());

        let string_answer = PipelineScorer::builder(info(ScorerKind::Judge))
            .judge(judge(Scripted::new([])))
            .analyze(Step::judge(JudgePrompt::new(|_: &AnalyzeInput<()>| {
                String::new()
            })))
            .generate_score(|_: &ScoreStepInput<(), String>| Ok(Graded::Value(ScoreValue::ONE)))
            .build();
        assert!(string_answer.is_err());

        let judge_kind_without_steps = PipelineScorer::builder(info(ScorerKind::Judge))
            .generate_score(|_| Ok(Graded::Value(ScoreValue::ONE)))
            .build();
        assert!(judge_kind_without_steps.is_err());
    }

    #[tokio::test]
    async fn labels_and_names_reach_the_score() {
        let scorer = PipelineScorer::builder(info(ScorerKind::Code))
            .named(ScorerName::from_static("renamed"))
            .generate_score(|_| {
                Ok(Graded::Labeled {
                    value: ScoreValue::ONE,
                    label: "positive".into(),
                })
            })
            .build()
            .unwrap();
        let result = scorer.score(&input()).await.unwrap();
        let score = result.score().unwrap();
        assert_eq!(score.scorer.as_str(), "renamed");
        assert_eq!(score.label.as_deref(), Some("positive"));
    }
}
