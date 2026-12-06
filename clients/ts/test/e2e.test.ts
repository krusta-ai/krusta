/**
 * End-to-end tests against a running Krusta server. Skipped unless KRUSTA_E2E_URL is set:
 *
 *   KRUSTA_E2E_URL=http://localhost:4111 KRUSTA_E2E_TOKEN=... KRUSTA_E2E_AGENT=echo npm test
 */
import { describe, expect, it } from "vitest";
import { createKrustaClient } from "../src/index.js";

declare const process: { env: Record<string, string | undefined> };

const url = process.env.KRUSTA_E2E_URL;
const token = process.env.KRUSTA_E2E_TOKEN;
const agentFromEnv = process.env.KRUSTA_E2E_AGENT;

describe.skipIf(!url)("e2e against KRUSTA_E2E_URL", () => {
  const krusta = createKrustaClient({ baseUrl: url ?? "", token });
  const input = { messages: [{ role: "user" as const, content: [{ type: "text" as const, text: "Say hi." }] }] };

  const agentId = async (): Promise<string> => {
    if (agentFromEnv) return agentFromEnv;
    const agents = await krusta.listAgents();
    expect(agents.length).toBeGreaterThan(0);
    return agents[0]!.id;
  };

  it("health", async () => {
    const health = await krusta.health();
    expect(health.wire_version).toBe("v1");
  });

  it("listAgents", async () => {
    const agents = await krusta.listAgents();
    expect(Array.isArray(agents)).toBe(true);
  });

  it("createRun", async () => {
    const result = await krusta.createRun(await agentId(), input);
    expect(["completed", "suspended", "failed"]).toContain(result.run.status);
    expect(Array.isArray(result.messages)).toBe(true);
  }, 60_000);

  it("streamRun", async () => {
    const seqs: number[] = [];
    let last: string | undefined;
    for await (const event of krusta.streamRun(await agentId(), input)) {
      seqs.push(event.seq);
      last = event.type;
    }
    expect(seqs).toEqual(seqs.map((_, i) => seqs[0]! + i));
    expect(["run_finished", "suspended"]).toContain(last);
  }, 60_000);
});
