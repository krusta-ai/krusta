/**
 * The chat controller: sends messages, streams the agent's answer, and approves or rejects
 * suspended tool calls. It holds the state; framework adapters only subscribe to it.
 *
 * @module
 */

import { type EventEnvelope, KrustaError, type KrustaClient, type Message, type Run, type RunStatus } from "@krusta/client";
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
  /** The tool calls to approve, in call order; empty when the payload describes none. */
  toolCalls: ToolCallRequest[];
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
  /** The conversation the chat writes to, if any. */
  threadId?: string;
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
  /**
   * Conversation to continue; the server creates it on the first message when it does not
   * exist yet (that needs `resourceId`). When omitted and `resourceId` is set, the chat
   * picks a random id for its lifetime (see {@link ChatState.threadId}); pass one from the
   * server to keep the conversation across page loads. With neither, every message is a
   * run without memory of the previous ones.
   */
  threadId?: string;
  /**
   * Resource of the thread (whose memory the conversation feeds), for example the signed-in
   * user's id. Scoped by the caller: two users may pass the same id and still never see each
   * other's threads.
   */
  resourceId?: string;
  /** History to show first, for example the thread's messages passed as an Inertia prop. */
  initialMessages?: readonly Message[];
  /**
   * Remembers the run in progress under `storageKey`, so that {@link Chat.restore} (called
   * by the framework adapters when they mount) reattaches after a page reload. Used only
   * with a `threadId` or a `storageKey`: otherwise the key would not survive a reload or
   * would be shared by unrelated chats.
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
   * no longer keeps events of) is forgotten silently, and so is a run that already ended
   * when `initialMessages` was given (its messages are in that history).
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

/** The server no longer has the run, or no longer keeps its events. */
function isGone(error: KrustaError): boolean {
  return error.code === "not_found" || error.code === "conflict";
}

/** Run statuses after which nothing more happens. */
const ENDED: ReadonlySet<RunStatus> = new Set(["completed", "failed", "cancelled"]);

/** A random thread id (allowed characters: letters, digits, `_.:-`). */
function newThreadId(): string {
  return globalThis.crypto?.randomUUID?.() ?? localId("thread");
}

/**
 * One user action that may stream (send, approve or reject, restore). Only the current one
 * changes the chat's status; `stop`, `detach` and newer actions replace it.
 */
interface Operation {
  /** Closes this operation's stream. */
  abort: AbortController;
  /** `stop` came before the run id was known: cancel the run when its first event arrives. */
  cancelOnStart: boolean;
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
  const { client, agentId } = options;
  // Without a thread every message would start over: give the chat one when it has an owner.
  const threadId = options.threadId ?? (options.resourceId === undefined ? undefined : newThreadId());
  const storageKey = options.storageKey ?? `krusta-chat:${agentId}:${threadId ?? ""}`;
  // A generated thread id changes on every load, and without a thread the key would be
  // shared by unrelated chats: remember runs only under a key the app controls.
  const storage = options.threadId !== undefined || options.storageKey !== undefined ? options.storage : undefined;
  const listeners = new Set<() => void>();
  let state: ChatState = { status: "ready", turns: turnsFromMessages(options.initialMessages ?? []), threadId };
  let current: Operation | undefined;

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

  /** Cancels a run on the server, reporting a failure in the state unless `quiet`. */
  const cancel = async (runId: string, quiet = false) => {
    try {
      await client.cancelRun(runId);
    } catch (error) {
      if (!quiet) setState({ error: toKrustaError(error) });
    }
  };

  /** Starts an operation, closing the stream of the previous one. */
  const begin = (): Operation => {
    current?.abort.abort();
    const op: Operation = { abort: new AbortController(), cancelOnStart: false };
    current = op;
    return op;
  };

  /**
   * Reads the events of `open` into the turn `turnId`, then, if `op` is still the current
   * operation, sets the status the run ended in. Returns the error that ended the stream.
   */
  const consume = async (
    op: Operation,
    turnId: string,
    open: (signal: AbortSignal) => AsyncIterable<EventEnvelope>,
  ): Promise<KrustaError | undefined> => {
    setState({ status: "streaming", pendingApproval: undefined });
    let suspended: PendingApproval | undefined;
    let remembered: string | undefined;
    let failure: KrustaError | undefined;
    try {
      for await (const event of open(op.abort.signal)) {
        if (op.cancelOnStart) {
          // Stopped before the run id was known: cancel the run now that it is.
          op.abort.abort();
          // Another operation may own the state by now: do not report there.
          void cancel(event.run_id, true);
          break;
        }
        if (op.abort.signal.aborted) break;
        updateTurn(turnId, (turn) => applyEvent(turn, event));
        if (remembered !== event.run_id && current === op) {
          remembered = event.run_id;
          remember(event.run_id);
        }
        if (event.type === "suspended") {
          const turn = state.turns.find((t) => t.id === turnId);
          const part = turn?.role === "assistant" ? turn.parts.at(-1) : undefined;
          suspended = {
            runId: event.run_id,
            reason: event.reason,
            payload: event.payload ?? null,
            toolCalls: part?.type === "suspended" ? part.toolCalls : [],
          };
        } else if (event.type === "run_finished" && current === op) {
          remember(undefined);
        }
      }
    } catch (error) {
      if (!isAbort(error) && !op.abort.signal.aborted) {
        failure = toKrustaError(error);
        updateTurn(turnId, (turn) =>
          turn.status === "streaming" || turn.status === "running" ? { ...turn, status: "failed" } : turn,
        );
        // The run may still be going (for example the reconnect budget ran out): forget it
        // only when the server no longer has it, so a reload can still reattach.
        if (isGone(failure) && current === op) remember(undefined);
      }
    }
    if (current !== op) return failure; // Stopped, detached, or a newer operation took over.
    current = undefined;
    if (failure !== undefined) setState({ status: "ready", pendingApproval: undefined, error: failure });
    else if (suspended) setState({ status: "awaiting_approval", pendingApproval: suspended });
    else setState({ status: "ready", pendingApproval: undefined });
    return failure;
  };

  const answer = async (approved: boolean, reason?: string) => {
    const pending = state.pendingApproval;
    if (state.status !== "awaiting_approval" || pending === undefined) return;
    const turn = state.turns.findLast((t): t is AssistantTurn => t.role === "assistant" && t.runId === pending.runId);
    if (turn === undefined) return;
    const op = begin();
    updateTurn(turn.id, (t) => decide(t, approved ? "approved" : "rejected"));
    setState({ status: "streaming", pendingApproval: undefined, error: undefined });
    try {
      await client.resumeRun(pending.runId, { payload: approvalPayload(approved, reason) });
    } catch (error) {
      if (current !== op) return;
      current = undefined;
      // Still suspended on the server: let the user answer again.
      updateTurn(turn.id, (t) => ({
        ...t,
        status: "suspended",
        parts: t.parts.map((part) => (part.type === "suspended" ? { ...part, decision: undefined } : part)),
      }));
      setState({ status: "awaiting_approval", pendingApproval: pending, error: toKrustaError(error) });
      return;
    }
    if (current !== op) return; // Stopped or detached while resuming.
    // Events up to the suspension were applied: continue after them.
    const lastEventId = turn.lastSeq >= 0 ? turn.lastSeq : undefined;
    await consume(op, turn.id, (signal) => client.streamRunEvents(pending.runId, { lastEventId, signal }));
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
      const op = begin();
      await consume(op, assistant.id, (signal) =>
        client.streamRun(
          agentId,
          {
            messages: [{ role: "user", content: [{ type: "text", text: trimmed }] }],
            thread_id: threadId,
            resource_id: options.resourceId,
          },
          { signal },
        ),
      );
    },

    approve: () => answer(true),

    reject: (reason) => answer(false, reason),

    async stop() {
      if (state.status === "ready") return;
      const last = state.turns.at(-1);
      const runId = last?.role === "assistant" ? last.runId : undefined;
      const op = current;
      current = undefined;
      if (op !== undefined) {
        // Without a run id yet, keep reading until the first event names the run to cancel.
        if (runId === undefined) op.cancelOnStart = true;
        else op.abort.abort();
      }
      remember(undefined);
      if (last?.role === "assistant") {
        updateTurn(last.id, (turn) =>
          turn.status === "completed" || turn.status === "failed" ? turn : { ...turn, status: "cancelled" },
        );
      }
      setState({ status: "ready", pendingApproval: undefined });
      if (runId !== undefined) await cancel(runId);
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
      const op = begin();
      let run: Run;
      try {
        run = await client.getRun(runIdToRestore);
      } catch (error) {
        if (current !== op) return;
        current = undefined;
        const failure = toKrustaError(error);
        if (isGone(failure) && current === op) remember(undefined);
        else setState({ error: failure });
        return;
      }
      if (current !== op) return;
      // Continue the run's own turn when it is still shown (after a `detach`), else start one.
      const last = state.turns.at(-1);
      const shown = last?.role === "assistant" && last.runId === runIdToRestore ? last : undefined;
      if (shown === undefined && ENDED.has(run.status) && options.initialMessages !== undefined) {
        // It ended while the page was away: its messages are already in the history.
        current = undefined;
        remember(undefined);
        return;
      }
      const turn = shown ?? emptyAssistantTurn(localId("assistant"), runIdToRestore);
      setState({ error: undefined, turns: shown ? state.turns : [...state.turns, turn] });
      const lastEventId = turn.lastSeq >= 0 ? turn.lastSeq : undefined;
      const failure = await consume(op, turn.id, (signal) =>
        client.streamRunEvents(runIdToRestore, { lastEventId, signal }),
      );
      const restored = state.turns.find((t) => t.id === turn.id);
      if (failure !== undefined && isGone(failure) && restored?.role === "assistant" && restored.parts.length === 0) {
        // Nothing to show: the run's events are no longer retained.
        setState({
          turns: state.turns.filter((t) => t.id !== turn.id),
          error: state.error === failure ? undefined : state.error,
        });
      }
    },

    detach() {
      if (current === undefined) return;
      current.abort.abort();
      current = undefined;
      // Ready at once, so that a `restore` right after (React StrictMode remounts) reattaches.
      if (state.status === "streaming") setState({ status: "ready" });
    },
  };
}
