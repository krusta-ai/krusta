//! Message history memory: recall before the first model call, save on completion.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions, OnInvalidOutput, SchemaInjection, StructuringModel};
use krusta_core::ErrorCode;
use krusta_core::connector::ThreadStore;
use krusta_core::event::RunEvent;
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::memory::MemoryStore;
use krusta_core::message::{ContentPart, MediaSource, Message, Role};
use krusta_core::page::PageRequest;
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_memory::Memory;
use serde_json::json;
use support::{Echo, ScriptedModel, calls, text};

fn ids() -> (ThreadId, ResourceId) {
    (ThreadId::generate(), ResourceId::try_from("ana").unwrap())
}

fn options(thread: &ThreadId, resource: &ResourceId) -> GenerateOptions {
    GenerateOptions::default()
        .with_thread(thread.clone())
        .with_resource(resource.clone())
}

async fn stored(store: &MemoryStore, thread: &ThreadId) -> Vec<(Role, String)> {
    store
        .list_messages(&TenantId::local(), thread, &PageRequest::first(100))
        .await
        .unwrap()
        .items
        .iter()
        .map(|m| (m.role, m.text()))
        .collect()
}

#[tokio::test]
async fn history_is_sent_on_the_next_run_and_messages_are_saved_in_order() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([
        calls(&[("c1", "echo", json!({}))]),
        text("Hi Ana!"),
        text("Your name is Ana."),
    ]);
    let agent = Agent::builder("mem")
        .instructions("Be kind.")
        .model_arc(Arc::clone(&model) as _)
        .tool_arc(Echo::new("echo"))
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    let first = agent
        .generate("My name is Ana.", options(&thread, &resource))
        .await
        .unwrap();
    assert_eq!(
        first.messages.len(),
        3,
        "output holds only the new messages"
    );
    let roles: Vec<Role> = store
        .list_messages(&TenantId::local(), &thread, &PageRequest::first(100))
        .await
        .unwrap()
        .items
        .iter()
        .map(|m| m.role)
        .collect();
    assert_eq!(
        roles,
        [Role::User, Role::Assistant, Role::Tool, Role::Assistant]
    );

    let second = agent
        .generate("What is my name?", options(&thread, &resource))
        .await
        .unwrap();
    assert_eq!(second.messages.len(), 1);
    assert_eq!(second.text, "Your name is Ana.");

    let requests = model.requests();
    let sent: Vec<String> = requests[2].messages.iter().map(Message::text).collect();
    assert_eq!(sent.len(), 5, "history (4) + input (1)");
    assert_eq!(sent[0], "My name is Ana.");
    assert_eq!(sent[3], "Hi Ana!");
    assert_eq!(sent[4], "What is my name?");
    assert_eq!(requests[2].system.as_deref(), Some("Be kind."));

    let saved = stored(&store, &thread).await;
    assert_eq!(saved.len(), 6);
    assert_eq!(saved[4], (Role::User, "What is my name?".to_owned()));
    assert_eq!(saved[5], (Role::Assistant, "Your name is Ana.".to_owned()));
}

#[tokio::test]
async fn a_thread_of_another_resource_fails_before_any_model_call() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("a"), text("b")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();
    agent
        .generate("Hi", options(&thread, &resource))
        .await
        .unwrap();

    let other = ResourceId::try_from("bob").unwrap();
    let err = agent
        .generate("Hi", options(&thread, &other))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    let mut events: Vec<RunEvent> = agent.stream("Hi", options(&thread, &other)).collect().await;
    match events.pop() {
        Some(RunEvent::RunFinished { status, error, .. }) => {
            assert_eq!(status, RunStatus::Failed);
            assert_eq!(error.unwrap().code, ErrorCode::NotFound);
        }
        other => panic!("expected RunFinished, got {other:?}"),
    }

    let mut input = RunInput::new(RunId::generate(), vec![Message::user("Hi")]);
    input.thread_id = Some(thread.clone());
    input.resource_id = Some(other);
    let err = AgentRunner::start(&agent, input).await.err().unwrap();
    assert_eq!(err.code(), ErrorCode::NotFound);

    assert_eq!(
        model.requests().len(),
        1,
        "only the first run called the model"
    );
    assert_eq!(stored(&store, &thread).await.len(), 2);
}

#[tokio::test]
async fn input_with_lost_content_fails_before_any_model_call() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([calls(&[("c1", "echo", json!({}))]), text("done")]);
    let echo = Echo::new("echo");
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .tool_arc(Arc::clone(&echo) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();
    let lost_image = ContentPart::Image {
        media_type: "image/png".into(),
        source: MediaSource::Unknown,
    };
    for lost in [ContentPart::Unknown, lost_image] {
        let input = Message::new(Role::User, vec![ContentPart::text("hi"), lost]);
        let err = agent
            .generate(input, options(&thread, &resource))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
    assert!(model.requests().is_empty(), "the model was never called");
    assert!(
        echo.contexts.lock().unwrap().is_empty(),
        "the tool never ran"
    );
    assert_eq!(stored(&store, &thread).await, []);
}

#[tokio::test]
async fn a_thread_without_a_resource_is_invalid_input_with_memory() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("a")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(store as _))
        .build()
        .unwrap();

    let err = agent
        .generate(
            "Hi",
            GenerateOptions::default().with_thread(ThreadId::generate()),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert_eq!(model.requests().len(), 0);
}

#[tokio::test]
async fn without_memory_nothing_is_persisted() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("a"), text("b")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .build()
        .unwrap();
    let (thread, resource) = ids();

    agent
        .generate("Hi", options(&thread, &resource))
        .await
        .unwrap();
    agent
        .generate("Again", options(&thread, &resource))
        .await
        .unwrap();

    assert!(
        store
            .get_thread(&TenantId::local(), &thread)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(model.requests()[1].messages.len(), 1, "no history");
}

#[tokio::test]
async fn a_failed_run_saves_nothing() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    agent
        .generate("Hi", options(&thread, &resource))
        .await
        .unwrap_err();

    assert!(
        store
            .get_thread(&TenantId::local(), &thread)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn the_stream_saves_too() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("Hi Ana!"), text("Ana.")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    let events: Vec<RunEvent> = agent
        .stream("I am Ana.", options(&thread, &resource))
        .collect()
        .await;
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished {
            status: RunStatus::Completed,
            ..
        })
    ));
    assert_eq!(
        stored(&store, &thread).await,
        [
            (Role::User, "I am Ana.".to_owned()),
            (Role::Assistant, "Hi Ana!".to_owned()),
        ]
    );

    // The runner path recalls and saves as well.
    let mut input = RunInput::new(RunId::generate(), vec![Message::user("Who am I?")]);
    input.thread_id = Some(thread.clone());
    input.resource_id = Some(resource.clone());
    let events: Vec<RunEvent> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished {
            status: RunStatus::Completed,
            ..
        })
    ));
    assert_eq!(model.requests()[1].messages.len(), 3);
    assert_eq!(stored(&store, &thread).await.len(), 4);
}

#[tokio::test]
async fn a_run_completed_by_the_structured_fallback_is_saved() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("It is hot."), text("Still hot.")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    let result = agent
        .generate_as::<Option<i64>>(
            "Temperature?",
            options(&thread, &resource)
                .with_on_invalid_output(OnInvalidOutput::Fallback(serde_json::Value::Null)),
        )
        .await
        .unwrap();

    assert_eq!(result.value, None);
    let saved = stored(&store, &thread).await;
    let roles: Vec<Role> = saved.iter().map(|(role, _)| *role).collect();
    assert_eq!(
        roles,
        [Role::User, Role::Assistant, Role::User, Role::Assistant],
        "input, invalid answer, correction, invalid answer"
    );
    assert_eq!(saved[0].1, "Temperature?");
    assert_eq!(saved[3].1, "Still hot.");
}

#[tokio::test]
async fn a_failed_structuring_call_keeps_the_saved_agent_run() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("29 degrees.")]);
    let structurer = ScriptedModel::new([Err(krusta_core::Error::model("overloaded"))]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    let err = agent
        .generate_as::<i64>(
            "Temperature?",
            options(&thread, &resource)
                .with_structuring_model(StructuringModel::from_arc(structurer as _)),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model);
    assert_eq!(
        err.message(),
        "overloaded",
        "the structuring error comes back as is"
    );
    assert_eq!(
        stored(&store, &thread).await,
        [
            (Role::User, "Temperature?".to_owned()),
            (Role::Assistant, "29 degrees.".to_owned())
        ],
        "the agent's run completed before structuring"
    );
}

#[tokio::test]
async fn schema_instructions_in_the_last_user_message_are_never_saved() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([calls(&[("c1", "echo", json!({}))]), text("42")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .tool_arc(Echo::new("echo"))
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();

    let result = agent
        .generate_as::<i64>(
            "Answer?",
            options(&thread, &resource).with_schema_injection(SchemaInjection::LastUserMessage),
        )
        .await
        .unwrap();

    assert_eq!(result.value, 42);
    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert!(
            request.messages[0].text().contains("JSON Schema"),
            "every step carries it"
        );
    }
    let saved = stored(&store, &thread).await;
    assert_eq!(saved[0], (Role::User, "Answer?".to_owned()));
    assert!(
        saved.iter().all(|(_, text)| !text.contains("JSON Schema")),
        "{saved:?}"
    );
}

#[tokio::test]
async fn memory_is_kept_in_the_callers_tenant() {
    let store = Arc::new(MemoryStore::new());
    let model = ScriptedModel::new([text("Hi Ana!"), text("Hi Bia!")]);
    let agent = Agent::builder("mem")
        .model_arc(Arc::clone(&model) as _)
        .memory(Memory::new(Arc::clone(&store) as _))
        .build()
        .unwrap();
    let (thread, resource) = ids();
    let acme = TenantId::try_from("acme").unwrap();
    let mut context = krusta_core::runner::RequestContext::default();
    context.caller.scope = krusta_core::scope::Scope::tenant(acme.clone());

    let output = agent
        .generate(
            "I am Ana.",
            options(&thread, &resource).with_context(context),
        )
        .await
        .unwrap();
    assert_eq!(output.run.tenant_id, acme);
    let theirs = store
        .list_messages(&acme, &thread, &PageRequest::first(100))
        .await
        .unwrap();
    assert_eq!(theirs.items.len(), 2, "the run saved in acme");
    assert!(
        stored(&store, &thread).await.is_empty(),
        "nothing was saved in default"
    );

    // The same thread id in `default` starts with no history.
    agent
        .generate("I am Bia.", options(&thread, &resource))
        .await
        .unwrap();
    assert_eq!(
        stored(&store, &thread).await,
        [
            (Role::User, "I am Bia.".to_owned()),
            (Role::Assistant, "Hi Bia!".to_owned())
        ]
    );
}
