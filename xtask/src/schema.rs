//! Generates the language-neutral JSON Schemas in `spec/schemas/` from the Rust types.
//!
//! The Rust types are the source of truth; the schemas are the contract other languages
//! (TypeScript, Go) build against. CI runs `schema --check` so they can never drift.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::ExitCode;

use krusta_core::api::{
    AgentInfo, CreateRunRequest, HealthResponse, InputMessage, ResumeRunRequest, RunInfo,
    RunResult, Suspension, TraceDetail, TraceSummary,
};
use krusta_core::app::{AppConfig, AppManifest};
use krusta_core::audit::AuditEvent;
use krusta_core::connector::{Checkpoint, Thread};
use krusta_core::dataset::{
    Dataset, DatasetItem, DatasetPatch, ItemFilter, ItemRevision, ItemWrite, ItemWriteResult,
    NewDataset, NewItem, SnapshotHeader, VersionInfo,
};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::experiment::{
    CompareExperimentsRequest, CreateExperimentRequest, Experiment, ExperimentComparison,
    ExperimentEvent, ItemResult,
};
use krusta_core::feedback::{
    AddEntriesRequest, AnnotationQueue, AssignRequest, CreateQueueRequest, FeedbackRequest,
    FeedbackResult, QueueEntry, ReviewRequest, ScoreAggregateQuery, ScoreFilter, ScoreRecord,
    ScoreUpdate,
};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::observe::{
    AggregateQuery, AggregateResult, ObserveEvent, SpanFilter, SpanQueryRequest, TraceFilter,
    TraceQueryRequest,
};
use krusta_core::online::{BackfillRequest, BackfillResponse, OnlineScoreJob};
use krusta_core::run::{Run, RunPause, RunStatus, Usage};
use krusta_core::score::{
    EvalVerdict, Score, ScoreInput, ScoreResult, ScoreThreshold, ScoreTurn, ScorerInfo,
};
use krusta_core::tool::{
    ToolApprovalRequest, ToolApprovalResponse, ToolSpec, UncertainEffectResolution,
};
use krusta_core::trace::SpanRecord;
use krusta_core::{ErrorBody, ErrorCode, WIRE_VERSION};
use schemars::{JsonSchema, generate::SchemaSettings};

/// File name to pretty JSON, for every wire type.
#[expect(clippy::too_many_lines, reason = "a list with one line per wire type")]
fn generate() -> Result<BTreeMap<String, String>, String> {
    let mut files = BTreeMap::new();
    let mut add = |name: &str, schema: schemars::Schema| -> Result<(), String> {
        let mut value = schema.to_value();
        if let Some(object) = value.as_object_mut() {
            object.insert(
                "$id".into(),
                format!("https://krusta.ai/spec/{WIRE_VERSION}/schemas/{name}.schema.json").into(),
            );
        }
        let json = serde_json::to_string_pretty(&value)
            .map_err(|err| format!("cannot serialize the schema of {name}: {err}"))?
            + "\n";
        files.insert(format!("{name}.schema.json"), json);
        Ok(())
    };
    macro_rules! export {
        ($($ty:ty),* $(,)?) => {
            $( add(&<$ty as JsonSchema>::schema_name(), schema::<$ty>())?; )*
        };
    }
    export!(
        Message,
        ContentPart,
        Role,
        ErrorBody,
        ErrorCode,
        Run,
        RunStatus,
        Usage,
        RunEvent,
        EventEnvelope,
        ToolSpec,
        ToolApprovalRequest,
        ToolApprovalResponse,
        RunPause,
        UncertainEffectResolution,
        Thread,
        Checkpoint,
        SpanRecord,
        HealthResponse,
        AgentInfo,
        InputMessage,
        CreateRunRequest,
        RunResult,
        ResumeRunRequest,
        RunInfo,
        Suspension,
        TraceSummary,
        TraceDetail,
        AppConfig,
        AppManifest,
        AuditEvent,
        Score,
        ScoreResult,
        ScoreInput,
        ScoreTurn,
        ScorerInfo,
        ScoreThreshold,
        EvalVerdict,
        TraceFilter,
        SpanFilter,
        TraceQueryRequest,
        SpanQueryRequest,
        AggregateQuery,
        AggregateResult,
        Dataset,
        NewDataset,
        DatasetPatch,
        DatasetItem,
        NewItem,
        ItemRevision,
        ItemWrite,
        ItemWriteResult,
        ItemFilter,
        VersionInfo,
        SnapshotHeader,
        ScoreRecord,
        ScoreFilter,
        Experiment,
        ItemResult,
        ExperimentEvent,
        ExperimentComparison,
        CreateExperimentRequest,
        CompareExperimentsRequest,
        FeedbackRequest,
        FeedbackResult,
        AnnotationQueue,
        CreateQueueRequest,
        QueueEntry,
        AddEntriesRequest,
        AssignRequest,
        ReviewRequest,
        ScoreUpdate,
        ScoreAggregateQuery,
        BackfillRequest,
        BackfillResponse,
        OnlineScoreJob,
        ObserveEvent,
    );
    Ok(files)
}

fn schema<T: JsonSchema>() -> schemars::Schema {
    SchemaSettings::draft2020_12()
        .into_generator()
        .into_root_schema_for::<T>()
}

pub(crate) fn run(check: bool) -> ExitCode {
    let dir = crate::workspace_root().join("spec").join("schemas");
    let result = generate().and_then(|expected| {
        if check {
            verify(&dir, &expected)
        } else {
            write(&dir, &expected)
        }
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn write(dir: &Path, files: &BTreeMap<String, String>) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    for stale in existing(dir)?
        .into_iter()
        .filter(|name| !files.contains_key(name))
    {
        fs::remove_file(dir.join(&stale)).map_err(|e| format!("remove {stale}: {e}"))?;
    }
    for (name, json) in files {
        fs::write(dir.join(name), json).map_err(|e| format!("write {name}: {e}"))?;
    }
    println!("wrote {} schemas to {}", files.len(), dir.display());
    Ok(())
}

fn verify(dir: &Path, files: &BTreeMap<String, String>) -> Result<(), String> {
    let mut problems = Vec::new();
    for (name, json) in files {
        match fs::read_to_string(dir.join(name)) {
            Ok(current) if &current == json => {}
            Ok(_) => problems.push(format!("outdated: {name}")),
            Err(_) => problems.push(format!("missing: {name}")),
        }
    }
    for stale in existing(dir)?
        .into_iter()
        .filter(|name| !files.contains_key(name))
    {
        problems.push(format!("stale: {stale}"));
    }
    if problems.is_empty() {
        println!("{} schemas up to date", files.len());
        Ok(())
    } else {
        Err(format!(
            "spec/schemas is out of date, run `cargo xtask schema`:\n  {}",
            problems.join("\n  ")
        ))
    }
}

fn existing(dir: &Path) -> Result<Vec<String>, String> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Ok(Vec::new());
    };
    entries
        .map(|entry| {
            entry
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .map_err(|e| e.to_string())
        })
        .filter(|name| name.as_ref().map_or(true, |n| n.ends_with(".schema.json")))
        .collect()
}
