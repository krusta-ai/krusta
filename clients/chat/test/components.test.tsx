// @vitest-environment happy-dom
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { flushSync, mount, unmount } from "svelte";
import { createApp, h, nextTick } from "vue";
import { afterEach, describe, expect, it } from "vitest";
import type { ChatOptions } from "../src/index.js";
import { KrustaChat as ReactChat } from "../src/react.js";
import { KrustaChat as SvelteChat } from "../src/svelte/index.js";
import { KrustaChat as VueChat } from "../src/vue.js";
import { env, fakeClient, finished, flush, suspended } from "./helpers.js";

// Each framework mounts the same component into `root` and returns how to settle and unmount.
interface Mounted {
  settle(): Promise<void>;
  unmount(): void;
}
type Mount = (root: HTMLElement, props: ChatOptions & { labels?: Record<string, string> }) => Mounted;

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const frameworks: Record<string, Mount> = {
  react(root, props) {
    const reactRoot = createRoot(root);
    act(() => reactRoot.render(createElement(ReactChat, props)));
    return {
      settle: () => act(flush) as Promise<void>,
      unmount: () => act(() => reactRoot.unmount()),
    };
  },
  vue(root, props) {
    const app = createApp({ render: () => h(VueChat, props) });
    app.mount(root);
    return {
      settle: async () => {
        await flush();
        await nextTick();
      },
      unmount: () => app.unmount(),
    };
  },
  svelte(root, props) {
    const component = mount(SvelteChat, { target: root, props });
    flushSync();
    return {
      settle: async () => {
        await flush();
        flushSync();
      },
      unmount: () => void unmount(component),
    };
  },
};

/** Types into the message box and submits the form. */
function type(root: HTMLElement, text: string) {
  const box = root.querySelector("textarea");
  if (!box) throw new Error("no textarea");
  // The prototype setter, as a browser does: React tracks values set on the element itself.
  Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")?.set?.call(box, text);
  box.dispatchEvent(new Event("input", { bubbles: true }));
}

function click(root: HTMLElement, selector: string) {
  const button = root.querySelector<HTMLButtonElement>(selector);
  if (!button) throw new Error(`no ${selector}`);
  button.click();
}

let cleanup: (() => void) | undefined;
afterEach(() => {
  cleanup?.();
  cleanup = undefined;
  document.body.innerHTML = "";
});

describe.each(Object.entries(frameworks))("%s KrustaChat", (_name, mountChat) => {
  const setup = (streams: Parameters<typeof fakeClient>[0], extra: Partial<ChatOptions> & { labels?: Record<string, string> } = {}) => {
    const root = document.createElement("div");
    document.body.append(root);
    const { client, calls } = fakeClient(streams);
    const mounted = mountChat(root, { client, agentId: "support", ...extra });
    cleanup = mounted.unmount;
    return { root, calls, settle: mounted.settle };
  };

  it("shows the history, sends a message and streams the answer", async () => {
    const { root, calls, settle } = setup([[env(0, "run_started"), env(1, "text_delta", { text: "Hello!" }), finished(2)]], {
      initialMessages: [{ id: "m1", role: "user", content: [{ type: "text", text: "earlier" }], created_at: 0 } as never],
    });
    expect(root.querySelector('[data-role="user"]')?.textContent).toContain("earlier");

    type(root, "Hi");
    await settle();
    click(root, ".krusta-chat__send");
    await settle();

    expect(calls[0]?.method).toBe("streamRun");
    const turns = root.querySelectorAll(".krusta-chat__turn");
    expect(turns).toHaveLength(3);
    expect(turns[1]?.textContent).toContain("Hi");
    expect(turns[2]?.getAttribute("data-status")).toBe("completed");
    expect(turns[2]?.textContent).toContain("Hello!");
    expect(root.querySelector("textarea")?.value).toBe("");
  });

  it("asks for approval of a tool call and resumes the run", async () => {
    const { root, calls, settle } = setup(
      [[env(0, "run_started"), suspended(1)], [env(2, "text_delta", { text: "Refunded" }), finished(3)]],
      { labels: { approve: "Aprovar" } },
    );
    type(root, "refund");
    await settle();
    click(root, ".krusta-chat__send");
    await settle();

    const approval = root.querySelector(".krusta-chat__approval");
    expect(approval?.textContent).toContain("approve refund");
    expect(approval?.querySelector(".krusta-chat__approval-tool")?.textContent).toBe("refund");
    expect(approval?.querySelector(".krusta-chat__arguments")?.textContent).toContain('"amount": 10');
    expect(root.querySelector(".krusta-chat__approve")?.textContent).toBe("Aprovar");

    click(root, ".krusta-chat__approve");
    await settle();

    expect(calls[1]).toMatchObject({ method: "resumeRun", args: ["run-1", { payload: { approved: true } }] });
    expect(root.querySelector(".krusta-chat__approval")).toBeNull();
    expect(root.querySelector('.krusta-chat__suspended[data-decision="approved"]')).not.toBeNull();
    expect(root.textContent).toContain("Refunded");
  });

  it("renders model output as text, never as HTML", async () => {
    const evil = '<img src="x" onerror="alert(1)">';
    const { root, settle } = setup([
      [
        env(0, "run_started"),
        env(1, "text_delta", { text: evil }),
        env(2, "tool_call", { call_id: "c", name: evil, arguments: evil }),
        finished(3),
      ],
    ]);
    type(root, "hi");
    await settle();
    click(root, ".krusta-chat__send");
    await settle();
    expect(root.querySelector("img")).toBeNull();
    expect(root.textContent).toContain(evil);
  });

  it("shows every call the run waits on", async () => {
    const calls = [
      { call_id: "c1", name: "refund", arguments: { amount: 10 } },
      // Ids are not guaranteed unique: a repeated one must not break rendering.
      { call_id: "c1", name: "email", arguments: { to: "ana" } },
    ];
    const { root, settle } = setup([[env(0, "run_started"), suspended(1, { calls })]]);
    type(root, "refund");
    await settle();
    click(root, ".krusta-chat__send");
    await settle();
    const approval = root.querySelector(".krusta-chat__approval");
    const tools = [...(approval?.querySelectorAll(".krusta-chat__approval-tool") ?? [])].map((el) => el.textContent);
    expect(tools).toEqual(["refund", "email"]);
    const args = [...(approval?.querySelectorAll(".krusta-chat__arguments") ?? [])].map((el) => el.textContent);
    expect(args[0]).toContain('"amount": 10');
    expect(args[1]).toContain('"to": "ana"');
  });

  it("renders the approval box as text, never as HTML", async () => {
    const evil = '<img src="x" onerror="alert(1)">';
    const { root, settle } = setup([
      [env(0, "suspended", { reason: evil, payload: { calls: [{ call_id: "c", name: evil, arguments: evil }] } })],
    ]);
    type(root, "hi");
    await settle();
    click(root, ".krusta-chat__send");
    await settle();
    expect(root.querySelector(".krusta-chat__approval")?.textContent).toContain(evil);
    expect(root.querySelector("img")).toBeNull();
  });
});

describe("react useChat", () => {
  it("reattaches once under StrictMode, without a duplicate turn", async () => {
    const { StrictMode } = await import("react");
    const { memoryStorage } = await import("./helpers.js");
    const storage = memoryStorage();
    storage.setItem("krusta-chat:support:t", "run-1");
    // StrictMode mounts, unmounts (detach) and mounts again: only the second mount streams.
    const { client, calls } = fakeClient([[env(0, "run_started"), env(1, "text_delta", { text: "back" }), finished(2)]]);
    const root = document.createElement("div");
    document.body.append(root);
    const reactRoot = createRoot(root);
    act(() => reactRoot.render(createElement(StrictMode, null, createElement(ReactChat, { client, agentId: "support", threadId: "t", storage }))));
    cleanup = () => act(() => reactRoot.unmount());
    await act(flush);
    expect(calls.filter((c) => c.method === "streamRunEvents")).toHaveLength(1);
    const turns = root.querySelectorAll(".krusta-chat__turn");
    expect(turns).toHaveLength(1);
    expect(turns[0]?.textContent).toBe("back");
  });
});
