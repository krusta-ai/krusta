/**
 * Vue 3 bindings: the {@link useChat} composable and the {@link KrustaChat} component.
 *
 * ```vue
 * <script setup lang="ts">
 * import { createKrustaClient, type Message } from "@krusta/client";
 * import { KrustaChat } from "@krusta/chat/vue";
 *
 * // An Inertia page: the controller passes the thread and its history as props.
 * const props = defineProps<{ threadId: string; userId: string; messages: Message[] }>();
 * const client = createKrustaClient({ baseUrl: "/krusta" });
 * </script>
 *
 * <template>
 *   <KrustaChat :key="props.threadId" :client="client" agent-id="support" :thread-id="props.threadId"
 *     :resource-id="props.userId" :initial-messages="props.messages" />
 * </template>
 * ```
 *
 * @module
 */

import {
  type PropType,
  type ShallowRef,
  defineComponent,
  getCurrentInstance,
  h,
  onBeforeUnmount,
  onMounted,
  ref,
  shallowRef,
} from "vue";
import type { KrustaClient, Message } from "@krusta/client";
import { type Chat, type ChatOptions, type ChatState, type RunStorage, createChat } from "./chat.js";
import type { ChatPart, ChatTurn } from "./turns.js";
import { type ChatLabels, formatJson, resolveLabels, toolState } from "./view.js";

/** What {@link useChat} returns: the state as a read-only ref and the chat's actions. */
export interface UseChatResult {
  /** The current state; replaced (not mutated) on every change. */
  state: Readonly<ShallowRef<ChatState>>;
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
 * Creates a chat and exposes its state as a ref. Inside a component it reattaches to the
 * run remembered in `options.storage` on mount, and on unmount closes the stream without
 * cancelling the run. Outside a component, call `chat.restore()` and `chat.detach()`
 * yourself.
 *
 * Options are read once: give the component a `key` (for example the thread id) to start
 * a new chat when they change.
 */
export function useChat(options: ChatOptions): UseChatResult {
  const chat = createChat(options);
  const state = shallowRef(chat.getState());
  const unsubscribe = chat.subscribe(() => {
    state.value = chat.getState();
  });
  if (getCurrentInstance() !== null) {
    onMounted(() => void chat.restore());
    onBeforeUnmount(() => {
      unsubscribe();
      chat.detach();
    });
  }
  return { state, send: chat.send, approve: chat.approve, reject: chat.reject, stop: chat.stop, chat };
}

function renderPart(part: ChatPart, index: number, labels: ChatLabels) {
  switch (part.type) {
    case "text":
      return h("p", { key: index, class: "krusta-chat__text" }, part.text);
    case "reasoning":
      return h("details", { key: index, class: "krusta-chat__reasoning" }, [
        h("summary", labels.reasoning),
        h("p", part.text),
      ]);
    case "tool_call":
      return h("details", { key: index, class: "krusta-chat__tool", "data-state": toolState(part) }, [
        h("summary", [`${labels.toolCall} `, h("code", part.name)]),
        h("pre", { class: "krusta-chat__arguments" }, formatJson(part.arguments)),
        ...(part.result === undefined
          ? []
          : [
              h("p", { class: "krusta-chat__result-title" }, labels.toolResult),
              h("pre", { class: "krusta-chat__result" }, formatJson(part.result.output)),
            ]),
      ]);
    case "suspended": {
      const answered =
        part.decision === undefined ? "" : ` (${part.decision === "approved" ? labels.approved : labels.rejected})`;
      return h(
        "p",
        { key: index, class: "krusta-chat__suspended", "data-decision": part.decision ?? "pending" },
        `${part.reason}${answered}`,
      );
    }
  }
}

function renderTurn(turn: ChatTurn, labels: ChatLabels) {
  if (turn.role === "user") {
    return h("li", { key: turn.id, class: "krusta-chat__turn", "data-role": "user" }, [
      h("p", { class: "krusta-chat__text" }, turn.text),
    ]);
  }
  return h("li", { key: turn.id, class: "krusta-chat__turn", "data-role": "assistant", "data-status": turn.status }, [
    ...turn.parts.map((part, index) => renderPart(part, index, labels)),
    turn.status === "cancelled" ? h("p", { class: "krusta-chat__notice" }, labels.cancelled) : null,
    turn.error === undefined ? null : h("p", { class: "krusta-chat__error", role: "alert" }, turn.error.message),
  ]);
}

/**
 * A complete chat: transcript, tool approval and message box. It ships without styles:
 * target the `krusta-chat__*` classes and the `data-*` attributes. Content is always
 * rendered as text, never as HTML.
 */
export const KrustaChat = defineComponent({
  name: "KrustaChat",
  props: {
    /** Client of the Krusta API. */
    client: { type: Object as PropType<KrustaClient>, required: true },
    /** Agent that answers. */
    agentId: { type: String, required: true },
    /** Conversation to continue. */
    threadId: { type: String, default: undefined },
    /** Owner of the thread and of the agent's memory. */
    resourceId: { type: String, default: undefined },
    /** History to show first. */
    initialMessages: { type: Array as PropType<readonly Message[]>, default: undefined },
    /** Where the run in progress is remembered for reattaching after a reload. */
    storage: { type: Object as PropType<RunStorage>, default: undefined },
    /** Key used in `storage`. */
    storageKey: { type: String, default: undefined },
    /** Texts to replace, for example to translate the buttons. */
    labels: { type: Object as PropType<Partial<ChatLabels>>, default: undefined },
  },
  setup(props) {
    const { state, send, approve, reject, stop } = useChat({
      client: props.client,
      agentId: props.agentId,
      threadId: props.threadId,
      resourceId: props.resourceId,
      initialMessages: props.initialMessages,
      storage: props.storage,
      storageKey: props.storageKey,
    });
    const draft = ref("");

    const submit = (event?: Event) => {
      event?.preventDefault();
      if (state.value.status !== "ready" || draft.value.trim() === "") return;
      const text = draft.value;
      draft.value = "";
      void send(text);
    };
    const onKeydown = (event: KeyboardEvent) => {
      if (event.key === "Enter" && !event.shiftKey && !event.isComposing) submit(event);
    };

    return () => {
      const labels = resolveLabels(props.labels);
      const { status, turns, pendingApproval, error } = state.value;
      return h("div", { class: "krusta-chat", "data-status": status }, [
        h(
          "ol",
          { class: "krusta-chat__turns", role: "log", "aria-live": "polite" },
          turns.map((turn) => renderTurn(turn, labels)),
        ),
        pendingApproval === undefined
          ? null
          : h("section", { class: "krusta-chat__approval", "aria-label": labels.approvalTitle }, [
              h("p", { class: "krusta-chat__approval-title" }, labels.approvalTitle),
              h("p", { class: "krusta-chat__approval-reason" }, pendingApproval.reason),
              ...(pendingApproval.toolCall === undefined
                ? []
                : [
                    h("code", { class: "krusta-chat__approval-tool" }, pendingApproval.toolCall.name),
                    h("pre", { class: "krusta-chat__arguments" }, formatJson(pendingApproval.toolCall.arguments)),
                  ]),
              h("button", { type: "button", class: "krusta-chat__approve", onClick: () => void approve() }, labels.approve),
              h("button", { type: "button", class: "krusta-chat__reject", onClick: () => void reject() }, labels.reject),
            ]),
        error === undefined ? null : h("p", { class: "krusta-chat__error", role: "alert" }, error.message),
        h("form", { class: "krusta-chat__composer", onSubmit: submit }, [
          h("textarea", {
            name: "message",
            "aria-label": labels.placeholder,
            placeholder: labels.placeholder,
            rows: 2,
            value: draft.value,
            onInput: (event: Event) => {
              draft.value = (event.target as HTMLTextAreaElement).value;
            },
            onKeydown,
          }),
          status === "streaming"
            ? h("button", { type: "button", class: "krusta-chat__stop", onClick: () => void stop() }, labels.stop)
            : h(
                "button",
                { type: "submit", class: "krusta-chat__send", disabled: status !== "ready" || draft.value.trim() === "" },
                labels.send,
              ),
        ]),
      ]);
    };
  },
});
