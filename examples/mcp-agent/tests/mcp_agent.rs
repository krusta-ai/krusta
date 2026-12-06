//! Runs the notes agent against the bundled MCP server on 127.0.0.1, with a scripted
//! model: real MCP over HTTP, no API key.

use krusta::prelude::*;
use krusta::serde_json::{Value, json};
use krusta_example_common::Scripted;
use krusta_example_mcp_agent::{NotesServer, connect, notes_agent, start_notes_server};

/// The outputs of every tool call in `output`, as `(output, is_error)`.
fn tool_results(output: &krusta::agent::AgentOutput) -> Vec<(Value, bool)> {
    output
        .steps
        .iter()
        .filter_map(|step| step.tool_results.as_ref())
        .flat_map(|message| &message.content)
        .filter_map(|part| match part {
            ContentPart::ToolResult {
                output, is_error, ..
            } => Some((output.clone(), *is_error)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn lists_the_server_tools_with_a_prefix() {
    let server = start_notes_server(NotesServer::new()).await.unwrap();
    let client = connect(server.url(), None).await.unwrap();

    let names: Vec<_> = client
        .tools()
        .iter()
        .map(|tool| tool.spec().name.to_string())
        .collect();
    assert_eq!(names, ["notes_add_note", "notes_list_notes"]);
    client.close().await.unwrap();
}

#[tokio::test]
async fn the_agent_saves_and_reads_notes_through_mcp() {
    let server = start_notes_server(NotesServer::new()).await.unwrap();
    let client = connect(server.url(), None).await.unwrap();
    let model = Scripted::new([
        Scripted::call("notes_add_note", json!({"text": "Demo on Friday"})).unwrap(),
        Scripted::call("notes_list_notes", json!({})).unwrap(),
        Scripted::answer("Your note says: Demo on Friday."),
    ]);
    let agent = notes_agent(model.clone(), client.tools()).unwrap();

    let output = agent
        .generate("Remember the demo on Friday", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(output.text, "Your note says: Demo on Friday.");
    assert_eq!(
        tool_results(&output),
        [
            (json!({"count": 1}), false),
            (json!({"notes": ["Demo on Friday"]}), false),
        ]
    );
    assert_eq!(server.notes().notes(), ["Demo on Friday"]);
    // The model saw the server's tools, with their descriptions and schemas.
    let tools = &model.requests().unwrap()[0].tools;
    assert_eq!(tools[0].description, "Saves a note.");
    assert_eq!(tools[0].input_schema["required"], json!(["text"]));
    client.close().await.unwrap();
}

#[tokio::test]
async fn a_server_error_goes_back_to_the_model() {
    let server = start_notes_server(NotesServer::new()).await.unwrap();
    let client = connect(server.url(), None).await.unwrap();
    let model = Scripted::new([
        Scripted::call("notes_add_note", json!({"text": "   "})).unwrap(),
        Scripted::answer("What should the note say?"),
    ]);
    let agent = notes_agent(model, client.tools()).unwrap();

    let output = agent
        .generate("Save a note", GenerateOptions::default())
        .await
        .unwrap();

    let results = tool_results(&output);
    assert_eq!(results.len(), 1);
    assert!(results[0].1, "the empty note is reported as a tool error");
    assert_eq!(server.notes().notes(), Vec::<String>::new());
    client.close().await.unwrap();
}

#[tokio::test]
async fn a_server_that_is_gone_fails_to_connect() {
    let server = start_notes_server(NotesServer::new()).await.unwrap();
    let url = server.url().to_owned();
    drop(server);

    let error = connect(&url, None).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backend);
}
