/**
 * End-to-end tests of the high-level client against the dev server (or KRUSTA_E2E_URL).
 * Run with `npm run test:e2e`.
 */
import { describe, expect, it } from "vitest";
import { client } from "./context.js";

describe("e2e", () => {
  const krusta = client();
  const input = (text: string) => ({
    messages: [{ role: "user" as const, content: [{ type: "text" as const, text }] }],
  });

  it("health", async () => {
    const health = await krusta.health();
    expect(health.wire_version).toBe("v1");
  });

  it("listAgents", async () => {
    const agents = await krusta.listAgents();
    expect(agents.map((a) => a.id)).toContain("echo");
  });

  it("createRun", async () => {
    const result = await krusta.createRun("echo", input("Say hi."));
    expect(result.run.status).toBe("completed");
    expect(result.messages.map((m) => m.content)).toContainEqual([{ type: "text", text: "Say hi." }]);
  });

  it("streamRun", async () => {
    const seqs: number[] = [];
    let text = "";
    let last: string | undefined;
    for await (const event of krusta.streamRun("echo", input("hello"))) {
      seqs.push(event.seq);
      if (event.type === "text_delta") text += event.text;
      last = event.type;
    }
    expect(seqs).toEqual(seqs.map((_, i) => i));
    expect(text).toBe("hello");
    expect(last).toBe("run_finished");
  });

  it("suspends, resumes and finishes", async () => {
    const events = [];
    for await (const event of krusta.streamRun("echo", input("suspend"))) events.push(event);
    const suspended = events.at(-1)!;
    expect(suspended.type).toBe("suspended");

    const run = await krusta.resumeRun(suspended.run_id, { payload: { approved: true } });
    expect(run.id).toBe(suspended.run_id);
    const rest = [];
    for await (const event of krusta.streamRunEvents(run.id, { lastEventId: suspended.seq })) rest.push(event);
    expect(rest[0]!.seq).toBe(suspended.seq + 1);
    expect(rest.at(-1)!.type).toBe("run_finished");
    expect((await krusta.getRun(run.id)).status).toBe("completed");
  });
});
