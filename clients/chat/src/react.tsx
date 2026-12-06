/**
 * React bindings: the {@link useChat} hook and the {@link KrustaChat} component.
 *
 * ```tsx
 * import { createKrustaClient } from "@krusta/client";
 * import { KrustaChat } from "@krusta/chat/react";
 *
 * const client = createKrustaClient({ baseUrl: "/krusta" });
 *
 * // An Inertia page: the controller passes the thread and its history as props.
 * export default function Support({ threadId, userId, messages }) {
 *   return <KrustaChat key={threadId} client={client} agentId="support" threadId={threadId} resourceId={userId} initialMessages={messages} />;
 * }
 * ```
 *
 * @module
 */

import { type FormEvent, Fragment, type KeyboardEvent, useEffect, useState, useSyncExternalStore } from "react";
import { type Chat, type ChatOptions, type ChatState, createChat } from "./chat.js";
import type { ChatPart, ChatTurn } from "./turns.js";
import { type ChatLabels, formatJson, resolveLabels, toolState } from "./view.js";

/** What {@link useChat} returns: the current state and the chat's actions. */
export interface UseChatResult extends ChatState {
  /** Sends a user message. */
  send: Chat["send"];
  /** Approves the pending tool call. */
  approve: Chat["approve"];
  /** Rejects the pending tool call. */
  reject: Chat["reject"];
  /** Stops the run in progress. */
  stop: Chat["stop"];
  /** The underlying controller. */
  chat: Chat;
}

/**
 * Creates a chat for the life of the component and re-renders on every change. On mount
 * it reattaches to the run remembered in `options.storage`; on unmount it closes the
 * stream without cancelling the run.
 *
 * Options are read once: give the component a `key` (for example the thread id) to start
 * a new chat when they change.
 */
export function useChat(options: ChatOptions): UseChatResult {
  const [chat] = useState(() => createChat(options));
  const state = useSyncExternalStore(chat.subscribe, chat.getState, chat.getState);
  useEffect(() => {
    void chat.restore();
    return () => chat.detach();
  }, [chat]);
  return { ...state, send: chat.send, approve: chat.approve, reject: chat.reject, stop: chat.stop, chat };
}

/** Props of {@link KrustaChat}: the chat options plus presentation. */
export interface KrustaChatProps extends ChatOptions {
  /** Texts to replace, for example to translate the buttons. */
  labels?: Partial<ChatLabels>;
  /** Class added to the root element (which always has `krusta-chat`). */
  className?: string;
}

function Part({ part, labels }: { part: ChatPart; labels: ChatLabels }) {
  switch (part.type) {
    case "text":
      return <p className="krusta-chat__text">{part.text}</p>;
    case "reasoning":
      return (
        <details className="krusta-chat__reasoning">
          <summary>{labels.reasoning}</summary>
          <p>{part.text}</p>
        </details>
      );
    case "tool_call":
      return (
        <details className="krusta-chat__tool" data-state={toolState(part)}>
          <summary>
            {labels.toolCall} <code>{part.name}</code>
          </summary>
          <pre className="krusta-chat__arguments">{formatJson(part.arguments)}</pre>
          {part.result !== undefined && (
            <>
              <p className="krusta-chat__result-title">{labels.toolResult}</p>
              <pre className="krusta-chat__result">{formatJson(part.result.output)}</pre>
            </>
          )}
        </details>
      );
    case "suspended":
      return (
        <p className="krusta-chat__suspended" data-decision={part.decision ?? "pending"}>
          {part.reason}
          {part.decision !== undefined && ` (${part.decision === "approved" ? labels.approved : labels.rejected})`}
        </p>
      );
  }
}

function Turn({ turn, labels }: { turn: ChatTurn; labels: ChatLabels }) {
  if (turn.role === "user") {
    return (
      <li className="krusta-chat__turn" data-role="user">
        <p className="krusta-chat__text">{turn.text}</p>
      </li>
    );
  }
  return (
    <li className="krusta-chat__turn" data-role="assistant" data-status={turn.status}>
      {turn.parts.map((part, index) => (
        // Parts only grow at the end, so the index is a stable key.
        <Part key={index} part={part} labels={labels} />
      ))}
      {turn.status === "cancelled" && <p className="krusta-chat__notice">{labels.cancelled}</p>}
      {turn.error !== undefined && (
        <p className="krusta-chat__error" role="alert">
          {turn.error.message}
        </p>
      )}
    </li>
  );
}

/**
 * A complete chat: transcript, tool approval and message box. It ships without styles:
 * target the `krusta-chat__*` classes and the `data-*` attributes. Content is always
 * rendered as text, never as HTML.
 */
export function KrustaChat({ labels: labelOverrides, className, ...options }: KrustaChatProps) {
  const { status, turns, pendingApproval, error, send, approve, reject, stop } = useChat(options);
  const labels = resolveLabels(labelOverrides);
  const [draft, setDraft] = useState("");

  const submit = (event?: FormEvent) => {
    event?.preventDefault();
    if (status !== "ready" || draft.trim() === "") return;
    setDraft("");
    void send(draft);
  };
  const onKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) submit(event);
  };

  return (
    <div className={className ? `krusta-chat ${className}` : "krusta-chat"} data-status={status}>
      <ol className="krusta-chat__turns" role="log" aria-live="polite">
        {turns.map((turn) => (
          <Turn key={turn.id} turn={turn} labels={labels} />
        ))}
      </ol>
      {pendingApproval !== undefined && (
        <section className="krusta-chat__approval" aria-label={labels.approvalTitle}>
          <p className="krusta-chat__approval-title">{labels.approvalTitle}</p>
          <p className="krusta-chat__approval-reason">{pendingApproval.reason}</p>
          {pendingApproval.toolCalls.map((call, i) => (
            // Ids are not guaranteed unique and the list never changes: key by position.
            <Fragment key={i}>
              <code className="krusta-chat__approval-tool">{call.name}</code>
              <pre className="krusta-chat__arguments">{formatJson(call.arguments)}</pre>
            </Fragment>
          ))}
          <button type="button" className="krusta-chat__approve" onClick={() => void approve()}>
            {labels.approve}
          </button>
          <button type="button" className="krusta-chat__reject" onClick={() => void reject()}>
            {labels.reject}
          </button>
        </section>
      )}
      {error !== undefined && (
        <p className="krusta-chat__error" role="alert">
          {error.message}
        </p>
      )}
      <form className="krusta-chat__composer" onSubmit={submit}>
        <textarea
          name="message"
          aria-label={labels.placeholder}
          placeholder={labels.placeholder}
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          onKeyDown={onKeyDown}
          rows={2}
        />
        {status === "streaming" ? (
          <button type="button" className="krusta-chat__stop" onClick={() => void stop()}>
            {labels.stop}
          </button>
        ) : (
          <button type="submit" className="krusta-chat__send" disabled={status !== "ready" || draft.trim() === ""}>
            {labels.send}
          </button>
        )}
      </form>
    </div>
  );
}
