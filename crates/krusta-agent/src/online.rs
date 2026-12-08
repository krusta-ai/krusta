//! Online scoring of the agent's completed runs (RFC 0017): which scorers select a run,
//! and the hand-off to the worker once the run's spans are exported.

use std::fmt;
use std::sync::Arc;

use krusta_core::id::AgentId;
use krusta_core::message::Message;
use krusta_core::online::{Handoff, OnlineRun, OnlineScorer, OnlineScoring, RunFacts};
use krusta_core::run::Run;
use krusta_core::runner::RequestContext;
use krusta_core::trace::SpanRecord;

use crate::trace::RunTracer;

/// The agent's online scorers and the worker that scores for them.
#[derive(Clone)]
pub(crate) struct Scoring {
    pub(crate) scorers: Vec<OnlineScorer>,
    pub(crate) worker: Arc<dyn OnlineScoring>,
}

impl fmt::Debug for Scoring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scoring")
            .field("scorers", &self.scorers)
            .field("worker", &self.worker)
            .finish()
    }
}

impl Scoring {
    /// The hand-off of a completed `run` when at least one scorer selects it: never for a
    /// run of an experiment (RFC 0017, online scoring rule 8). `input` is what the run started from (history
    /// included), `new` the messages it added.
    pub(crate) fn select(
        &self,
        agent: &AgentId,
        run: &Run,
        context: &RequestContext,
        input: Vec<Message>,
        new: &[Message],
    ) -> Option<Pending> {
        if run.experiment.is_some() {
            return None;
        }
        let facts = RunFacts::from_context(context, agent)
            .with_thread(run.thread_id.as_ref())
            .with_resource(run.resource_id.as_ref());
        let scorers: Vec<OnlineScorer> = self
            .scorers
            .iter()
            .filter(|scorer| scorer.selects(&facts, run.trace_id.as_ref(), &run.id))
            .cloned()
            .collect();
        if scorers.is_empty() {
            return None;
        }
        let mut messages = input;
        messages.extend_from_slice(new);
        Some(Pending {
            worker: Arc::clone(&self.worker),
            run: run.clone(),
            messages,
            scorers,
        })
    }
}

/// A completed run selected for online scoring, waiting for its spans.
pub(crate) struct Pending {
    worker: Arc<dyn OnlineScoring>,
    run: Run,
    messages: Vec<Message>,
    scorers: Vec<OnlineScorer>,
}

impl Pending {
    /// Hands the run to the worker with `spans`, the batch `tracer` exported, unless the
    /// trace exporter dropped the trace (rule 2). A full or closed worker drops the run:
    /// the worker counts it, and the run is not affected.
    pub(crate) fn hand_off(self, tracer: Option<&RunTracer>, spans: Vec<SpanRecord>) {
        if tracer.is_some_and(|tracer| !tracer.keeps(&spans)) {
            return;
        }
        // The agent's scorers are distinct and at most `MAX_JOB_SCORERS` (checked by
        // `build`), so this only fails on a bug; the run is then not scored.
        let Ok(run) = OnlineRun::new(self.run, self.messages, spans, self.scorers) else {
            return;
        };
        // Nothing to do either way: a dropped run is the worker's to count.
        let _: Handoff = self.worker.submit(run);
    }
}
