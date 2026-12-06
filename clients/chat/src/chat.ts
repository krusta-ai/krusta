/**
 * The chat controller: sends messages, streams the agent's answer, and approves or rejects
 * suspended tool calls. It holds the state; framework adapters only subscribe to it.
 *
 * @module
 */

import { type EventEnvelope, KrustaError, type KrustaClient, type Message } from "@krusta/client";
import { approvalPayload } from "./approval.js";
import {
  type AssistantTurn,
  type ChatTurn,
  type ToolCallRequest,
  applyEvent,
  decide,
  emptyAssistantTurn,
  turnsFromMessages,
} from "./turns.js";

/**
 * What the chat is doing:
 * - `ready`: waiting for the user to send a message.
 * - `streaming`: a run is producing its answer.
 * - `awaiting_approval`: the run is suspended until the user approves or rejects.
 */
export type ChatStatus = "ready" | "streaming" | "awaiting_approval";

/** A suspended run waiting for the user. */
export interface PendingApproval {
  /** Run to resume. */
  runId: string;
  /** Why the run stopped, for display. */
  reason: string;
  /** Data sent by the server with the suspension. */
  payload: unknown;
  /** The tool call to approve, when the payload describes one. */
  toolCall?: ToolCallRequest;
}

/** A snapshot of the chat. A new object is created on every change; never mutate it. */
export interface ChatState {
  /** What the chat is doing. */
  status: ChatStatus;
  /** The transcript, oldest first. */
  turns: readonly ChatTurn[];
  /** Set while `status` is `awaiting_approval`. */
  pendingApproval?: PendingApproval;
  /** The last failure (a request or a stream that could not be resumed), until the next send. */
  error?: KrustaError;
}

/**
 * Where the chat remembers the run in progress, so that a reloaded page reattaches to it.
 * `window.sessionStorage` and `window.localStorage` fit.
 */
export type RunStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

/** Options of {@link createChat}. */
export interface ChatOptions {
  /** Client of the Krusta API, for example `createKrustaClient({ baseUrl: "/krusta" })`. */
  client: KrustaClient;
  /** Agent that answers. */
  agentId: string;
  /** Conversation to continue (created by the server on the first message when new). */
  threadId?: string;
  /** Owner of the thread and of the agent's memory, for example the signed-in user's id. */
  resourceId?: string;
  /** History to show first, for example the thread's messages passed as an Inertia prop. */
  initialMessages?: readonly Message[];
  /**
   * Remembers the run in progress under `storageKey`, so that {@link Chat.restore} (called
   * by the framework adapters when they mount) reattaches after a page reload.
   */
  storage?: RunStorage;
  /** Key used in `storage`; defaults to `krusta-chat:<agentId>:<threadId>`. */
  storageKey?: string;
}

/** A chat with one agent. Create it with {@link createChat}. */
export interface Chat {
  /** The current state. Returns the same object until something changes. */
  getState(): ChatState;
  /** Calls `listener` after every change. Returns a function that unsubscribes. */
  subscribe(listener: () => void): () => void;
  /**
   * Sends a user message and streams the answer. Resolves when the run finishes or
   * suspends. Ignored while a run is streaming or waiting for an approval, or when `text`
   * is blank. Failures are reported in {@link ChatState.error}, never thrown.
   */
  send(text: string): Promise<void>;
  /** Approves the pending tool call and streams the rest of the run. */
  approve(): Promise<void>;
  /** Rejects the pending tool call; the agent gets the rejection and continues. */
  reject(reason?: string): Promise<void>;
  /** Stops the run in progress: closes the stream and asks the server to cancel it. */
  stop(): Promise<void>;
  /**
   * Reattaches to a run: the one remembered in `storage` when `runId` is omitted. Its
   * events are replayed from the start into a new assistant turn. Does nothing unless the
   * chat is `ready` and a run is given or remembered. A run the server no longer knows (or
   * no longer keeps events of) is forgotten silently.
   */
  restore(runId?: string): Promise<void>;
  /**
   * Closes the open stream without cancelling the run on the server, for example when the
   * page unmounts. The run stays remembered in `storage`, and {@link Chat.restore}
   * reattaches to it later. The chat stays usable.
   */
  detach(): void;
}

let nextId = 0;
/** A key unique in this page, for turns that have no server id yet. */
const localId = (prefix: string) => `${prefix}-${Date.now().toString(36)}-${(nextId++).toString(36)}`;

/** Turns any thrown value into a {@link KrustaError}. */
function toKrustaError(error: unknown): KrustaError {
  if (error instanceof KrustaError) return error;
  const message = error instanceof Error ? error.message : String(error);
  return new KrustaError("unknown", message, 0);
}

function isAbort(error: unknown): boolean {
  return error instanceof Error && error.name === "AbortError";
}

/**
 * Creates a chat. Nothing is sent until {@link Chat.send} or {@link Chat.restore}.
 *
 * ```ts
 * import { createKrustaClient } from "@krusta/client";
 * import { createChat } from "@krusta/chat";
 *
 * const chat = createChat({ client: createKrustaClient({ baseUrl: "/krusta" }), agentId: "support" });
 * chat.subscribe(() => render(chat.getState()));
 * await chat.send("Hi!");
 * ```
 */
export function createChat(options: ChatOptions): Chat {
  const { client, agentId, storage } = options;
  const storageKey = options.storageKey ?? `krusta-chat:${agentId}:${options.threadId ?? ""}`;
  const listeners = new Set<() => void>();
  let state: ChatState = { status: "ready", turns: turnsFromMessages(options.initialMessages ?? []) };
  let controller: AbortController | undefined;

  const setState = (patch: Partial<ChatState>) => {
    state = { ...state, ...patch };
    for (const listener of listeners) listener();
  };

  /** Replaces the assistant turn with id `turnId` (it is always the last one we stream into). */
  const updateTurn = (turnId: string, update: (turn: AssistantTurn) => AssistantTurn) => {
    setState({
      turns: state.turns.map((turn) => (turn.id === turnId && turn.role === "assistant" ? update(turn) : turn)),
    });
  };

  const remember = (runId: string | undefined) => {
    try {
      if (runId === undefined) storage?.removeItem(storageKey);
      else storage?.setItem(storageKey, runId);
    } catch {
      // Storage may be full or blocked (private mode): reattaching is best effort.
    }
  };

  /** Reads `events` into the turn `turnId`, then sets the status the run ended in. */
  const consume = async (turnId: string, open: (signal: AbortSignal) => AsyncIterable<EventEnvelope>) => {
    controller?.abort();
    const abort = new AbortController();
    controller = abort;
    setState({ status: "streaming", pendingApproval: undefined });
    let suspended: PendingApproval | undefined;
    let remembered: string | undefined;
    try {
      for await (const event of open(abort.signal)) {
        if (abort.signal.aborted) break;
        updateTurn(turnId, (turn) => applyEvent(turn, event));
        if (remembered !== event.run_id) {
          remembered = event.run_id;
          remember(event.run_id);
        }
        if (event.type === "suspended") {
          const turn = state.turns.find((t) => t.id === turnId);
          const part = turn?.role === "assistant" ? turn.parts.at(-1) : undefined;
          suspended = { runId: event.run_id, reason: event.reason, payload: event.payload ?? null };
          if (part?.type === "suspended" && part.toolCall) suspended.toolCall = part.toolCall;
        } else if (event.type === "run_finished") {
          remember(undefined);
        }
      }
    } catch (error) {
      if (!isAbort(error) && !abort.signal.aborted) {
        updateTurn(turnId, (turn) => (turn.status === "streaming" || turn.status === "running" ? { ...turn, status: "failed" } : turn));
        setState({ error: toKrustaError(error) });
        remember(undefined);
      }
    } finally {
      if (controller === abort) controller = undefined;
    }
    if (controller !== undefined) return; // A newer stream took over.
    if (suspended) setState({ status: "awaiting_approval", pendingApproval: suspended });
    else setState({ status: "ready", pendingApproval: undefined });
  };

  const answer = async (approved: boolean, reason?: string) => {
    const pending = state.pendingApproval;
    if (state.status !== "awaiting_approval" || pending === undefined) return;
    const turn = state.turns.findLast((t): t is AssistantTurn => t.role === "assistant" && t.runId === pending.runId);
    if (turn === undefined) return;
    const payload = approvalPayload(approved, reason);
    updateTurn(turn.id, (t) => decide(t, approved ? "approved" : "rejected"));
    setState({ status: "streaming", pendingApproval: undefined, error: undefined });
    try {
      await client.resumeRun(pending.runId, { payload });
    } catch (error) {
      // Still suspended on the server: let the user answer again.
      updateTurn(turn.id, (t) => ({
        ...t,
        status: "suspended",
        parts: t.parts.map((part) => (part.type === "suspended" ? { ...part, decision: undefined } : part)),
      }));
      setState({ status: "awaiting_approval", pendingApproval: pending, error: toKrustaError(error) });
      return;
    }
    // Events up to the suspension were applied: continue after them.
    const lastEventId = turn.lastSeq >= 0 ? turn.lastSeq : undefined;
    await consume(turn.id, (signal) => client.streamRunEvents(pending.runId, { lastEventId, signal }));
  };

  return {
    getState: () => state,

    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },

    async send(text) {
      const trimmed = text.trim();
      if (trimmed === "" || state.status !== "ready") return;
      const assistant = emptyAssistantTurn(localId("assistant"));
      setState({
        error: undefined,
        turns: [...state.turns, { id: localId("user"), role: "user", text: trimmed }, assistant],
      });
      await consume(assistant.id, (signal) =>
        client.streamRun(
          agentId,
          {
            messages: [{ role: "user", content: [{ type: "text", text: trimmed }] }],
            thread_id: options.threadId,
            resource_id: options.resourceId,
          },
          { signal },
        ),
      );
    },

    approve: () => answer(true),

    reject: (reason) => answer(false, reason),

    async stop() {
      const last = state.turns.at(-1);
      const runId = last?.role === "assistant" ? last.runId : undefined;
      if (state.status === "ready") return;
      controller?.abort();
      controller = undefined;
      remember(undefined);
      if (last?.role === "assistant") {
        updateTurn(last.id, (turn) => (turn.status === "completed" || turn.status === "failed" ? turn : { ...turn, status: "cancelled" }));
      }
      setState({ status: "ready", pendingApproval: undefined });
      if (runId === undefined) return;
      try {
        await client.cancelRun(runId);
      } catch (error) {
        setState({ error: toKrustaError(error) });
      }
    },

    async restore(runId) {
      if (state.status !== "ready") return;
      let id = runId;
      if (id === undefined) {
        try {
          id = storage?.getItem(storageKey) ?? undefined;
        } catch {
          id = undefined;
        }
      }
      if (id === undefined || id === "") return;
      const runIdToRestore = id;
      // Continue the run's own turn when it is still shown (after a `detach`), else start one.
      const last = state.turns.at(-1);
      const turn =
        last?.role === "assistant" && last.runId === runIdToRestore
          ? last
          : emptyAssistantTurn(localId("assistant"), runIdToRestore);
      setState({ error: undefined, turns: turn === last ? state.turns : [...state.turns, turn] });
      const lastEventId = turn.lastSeq >= 0 ? turn.lastSeq : undefined;
      await consume(turn.id, (signal) => client.streamRunEvents(runIdToRestore, { lastEventId, signal }));
      const restored = state.turns.find((t) => t.id === turn.id);
      const gone = state.error?.code === "not_found" || state.error?.code === "conflict";
      if (gone && restored?.role === "assistant" && restored.parts.length === 0) {
        // Nothing to show: the run is unknown or its events are no longer retained.
        setState({ turns: state.turns.filter((t) => t.id !== turn.id), error: undefined });
      }
    },

    detach() {
      if (controller === undefined) return;
      controller.abort();
      controller = undefined;
      // Ready at once, so that a `restore` right after (React StrictMode remounts) reattaches.
      if (state.status === "streaming") setState({ status: "ready" });
    },
  };
}
