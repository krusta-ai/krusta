import { useQueryClient } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useEffect, useRef, useState, type SyntheticEvent, type KeyboardEvent } from "react";
import { ApiError, cancelRun, streamRun } from "../api/client";
import type { ErrorBody } from "../api/types";
import { ErrorNotice, Json, RunBadge } from "../components/common";
import { applyEvent, emptyAssistantTurn, type AssistantPart, type AssistantTurn, type ChatTurn } from "../lib/chat";

function newThreadId(): string {
  return `studio-${crypto.randomUUID()}`;
}

function errorBody(err: unknown): ErrorBody {
  if (err instanceof ApiError) return { code: err.code === "network" ? "unknown" : err.code, message: err.message };
  return { code: "unknown", message: err instanceof Error ? err.message : String(err) };
}

/** Chat with one agent, streaming its run events. */
export function PlaygroundPage() {
  const { agentId } = useParams({ from: "/agents/$agentId" });
  // A new agent starts a new conversation.
  return <Chat key={agentId} agentId={agentId} />;
}

function Chat({ agentId }: { agentId: string }) {
  const queryClient = useQueryClient();
  const [threadId, setThreadId] = useState(newThreadId);
  const [turns, setTurns] = useState<ChatTurn[]>([]);
  const [input, setInput] = useState("");
  const [abort, setAbort] = useState<AbortController | null>(null);
  const bottom = useRef<HTMLDivElement>(null);
  // Id of the run being streamed. Runs outlive the connection, so leaving the page or
  // starting a new chat must cancel it on the server, not just close the stream.
  const activeRun = useRef<string | undefined>(undefined);
  const busy = abort !== null;

  useEffect(() => {
    bottom.current?.scrollIntoView({ block: "end" });
  }, [turns]);
  useEffect(
    () => () => {
      if (activeRun.current) void cancelRun(activeRun.current).catch(() => undefined);
      abort?.abort();
    },
    [abort],
  );

  const updateLast = (fn: (turn: AssistantTurn) => AssistantTurn) => {
    setTurns((prev) => {
      const last = prev.at(-1);
      return last?.role === "assistant" ? [...prev.slice(0, -1), fn(last)] : prev;
    });
  };

  const send = async (text: string) => {
    const controller = new AbortController();
    setAbort(controller);
    setTurns((prev) => [...prev, { role: "user", text }, emptyAssistantTurn()]);
    try {
      await streamRun(
        agentId,
        { messages: [{ role: "user", content: [{ type: "text", text }] }], thread_id: threadId, resource_id: "studio" },
        {
          onRunId: (runId) => {
            // Chunks already queued may still arrive after Stop: ignore them.
            if (controller.signal.aborted) return;
            activeRun.current = runId;
            updateLast((turn) => ({ ...turn, run_id: runId }));
          },
          onEvent: (event) => {
            if (controller.signal.aborted) return;
            activeRun.current = event.type === "run_finished" ? undefined : (activeRun.current ?? event.run_id);
            updateLast((turn) => applyEvent(turn, event));
          },
        },
        controller.signal,
      );
      // A stream that ends without `run_finished` was cut off.
      updateLast((turn) =>
        turn.status === "streaming" || turn.status === "running"
          ? { ...turn, status: "failed", error: { code: "unknown", message: "The stream ended early." } }
          : turn,
      );
    } catch (err) {
      const aborted = err instanceof DOMException && err.name === "AbortError";
      updateLast((turn) =>
        aborted ? { ...turn, status: "cancelled" } : { ...turn, status: "failed", error: errorBody(err) },
      );
    } finally {
      activeRun.current = undefined;
      setAbort(null);
      void queryClient.invalidateQueries({ queryKey: ["traces"] });
    }
  };

  const submit = (e?: SyntheticEvent) => {
    e?.preventDefault();
    const text = input.trim();
    if (text === "" || busy) return;
    setInput("");
    void send(text);
  };

  const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) submit(e);
  };

  // The run outlives the connection, so Stop cancels it on the server; it waits until the
  // run id arrives (response header, before any event).
  const lastTurn = turns.at(-1);
  const runningId = lastTurn?.role === "assistant" ? lastTurn.run_id : undefined;
  const stop = () => {
    // The ref, not the turn: it is cleared once the run ends, so a finished run is never
    // cancelled and a stopped one is not cancelled twice.
    if (activeRun.current) void cancelRun(activeRun.current).catch(() => undefined);
    activeRun.current = undefined;
    abort?.abort();
  };

  const reset = () => {
    stop();
    setTurns([]);
    setThreadId(newThreadId());
  };

  return (
    <section className="page chat-page">
      <header className="page-header row between">
        <div>
          <p className="crumbs">
            <Link to="/agents">Agents</Link> /
          </p>
          <h1>{agentId}</h1>
        </div>
        <div className="row">
          <Link to="/traces" search={{ agent: agentId }} className="button">
            Traces
          </Link>
          <button type="button" className="button" onClick={reset} disabled={turns.length === 0}>
            New chat
          </button>
        </div>
      </header>

      <div className="transcript" aria-live="polite">
        {turns.length === 0 && (
          <div className="empty">
            <p>Send a message to start a run.</p>
            <p className="muted">Text, reasoning and tool calls stream in as the agent works.</p>
          </div>
        )}
        {turns.map((turn, i) =>
          turn.role === "user" ? (
            <div key={i} className="turn user">
              <p>{turn.text}</p>
            </div>
          ) : (
            <AssistantView key={i} turn={turn} />
          ),
        )}
        <div ref={bottom} />
      </div>

      <form className="composer" onSubmit={submit}>
        <textarea
          aria-label="Message"
          placeholder={`Message ${agentId}…  (Enter to send, Shift+Enter for a new line)`}
          value={input}
          rows={2}
          onChange={(e) => {
            setInput(e.target.value);
          }}
          onKeyDown={onKeyDown}
        />
        {busy ? (
          <button type="button" className="button" onClick={stop} disabled={runningId === undefined}>
            Stop
          </button>
        ) : (
          <button type="submit" className="button primary" disabled={input.trim() === ""}>
            Send
          </button>
        )}
      </form>
    </section>
  );
}

function AssistantView({ turn }: { turn: AssistantTurn }) {
  const usage = turn.usage;
  return (
    <div className="turn assistant">
      {turn.parts.length === 0 && turn.status === "streaming" && <p className="muted typing">Thinking…</p>}
      {turn.parts.map((part, i) => (
        <PartView key={i} part={part} />
      ))}
      {turn.error && <ErrorNotice error={new ApiError(-1, turn.error, turn.error.message)} />}
      <footer className="turn-meta">
        <RunBadge status={turn.status} />
        {turn.run_id && <code>{turn.run_id}</code>}
        {usage && (
          <span>
            {usage.input_tokens ?? 0} in · {usage.output_tokens ?? 0} out tokens
          </span>
        )}
      </footer>
    </div>
  );
}

function PartView({ part }: { part: AssistantPart }) {
  switch (part.type) {
    case "text":
      return <p className="text">{part.text}</p>;
    case "reasoning":
      return (
        <details className="block reasoning">
          <summary>Reasoning</summary>
          <p className="text">{part.text}</p>
        </details>
      );
    case "tool": {
      const state = part.result ? (part.result.is_error ? "error" : "ok") : "running";
      return (
        <details className={`block tool tool-${state}`}>
          <summary>
            <span className="tool-icon" aria-hidden>
              ƒ
            </span>
            <code>{part.name}</code>
            <span className="muted">{state === "running" ? "running…" : state === "error" ? "failed" : "done"}</span>
          </summary>
          <h3>Arguments</h3>
          <Json value={part.arguments} />
          {part.result && (
            <>
              <h3>{part.result.is_error ? "Error" : "Output"}</h3>
              <Json value={part.result.output} />
            </>
          )}
        </details>
      );
    }
    case "suspended":
      return (
        <div className="notice notice-warn">
          <strong>Run suspended: {part.reason}</strong>
          <span>It waits to be resumed (for example after an approval).</span>
          {part.payload !== null && <Json value={part.payload} />}
        </div>
      );
    case "event":
      return (
        <details className="block">
          <summary>
            Event <code>{part.event_type}</code>
          </summary>
          <Json value={part.raw} />
        </details>
      );
  }
}
