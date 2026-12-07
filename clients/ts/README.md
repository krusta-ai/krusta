# @krusta/client

TypeScript client for the Krusta HTTP API v1 (`spec/openapi/v1.yaml`). Types are generated
from the spec with `openapi-typescript`; calls go through `openapi-fetch`; streaming uses a
small hand-written Server-Sent Events parser that resumes dropped connections.

Works in any runtime with `fetch` and web streams: Node 20+, Deno, Bun, browsers.

## Usage

```ts
import { createKrustaClient, KrustaError } from "@krusta/client";

const krusta = createKrustaClient({
  baseUrl: "http://localhost:4111",
  token: process.env.KRUSTA_TOKEN, // optional: sent as `Authorization: Bearer <token>`
  // fetch: customFetch,           // optional: defaults to globalThis.fetch
});

await krusta.health(); // { status: "ok", wire_version: "v1" }
const agents = await krusta.listAgents();

const messages = [{ role: "user" as const, content: [{ type: "text" as const, text: "Hi!" }] }];

// Wait for the run to finish (or suspend).
const { run, messages: produced } = await krusta.createRun("support", { messages });

// Or stream its events.
for await (const event of krusta.streamRun("support", { messages, resource_id: "user-1" })) {
  switch (event.type) {
    case "text_delta":
      process.stdout.write(event.text);
      break;
    case "suspended":
      console.log("waiting for approval:", event.payload);
      break;
    case "run_finished":
      console.log("\n", event.status, event.usage);
      break;
    default:
      // Open enum: newer servers may send event types this client does not know.
      break;
  }
}
```

### Streams and resume

`streamRun` and `streamRunEvents` return an `AsyncIterable<EventEnvelope>` that ends after
a `run_finished` or `suspended` event. The run starts when iteration starts. Every envelope
carries `run_id` and `seq` (0, 1, 2, ... without gaps).

If the connection drops before the end, the client reconnects to
`GET /v1/runs/{run_id}/events` with `Last-Event-ID: <last seq>` (the run id comes from the
`Krusta-Run-Id` header or the first event) and skips anything already delivered, so the
consumer sees every event exactly once. Reconnections back off exponentially and are
retried on network errors, 408, 429 and 5xx; the budget resets on every new event:

```ts
createKrustaClient({ baseUrl, reconnect: { maxRetries: 5, initialDelayMs: 250, maxDelayMs: 5000 } });
```

To attach to a run later (another tab, after a resume):

```ts
await krusta.resumeRun(runId, { payload: { approved: true } });
for await (const event of krusta.streamRunEvents(runId, { lastEventId: lastSeenSeq })) { ... }
```

Pass `signal` (an `AbortSignal`) to any method to cancel the request, stream and reconnects.
Breaking out of a `for await` loop closes the connection.

### Errors

Every method throws `KrustaError` with `code` (the wire `ErrorCode`; codes unknown to this
version become `unknown`), `message` and HTTP `status`. `status` is `0` when the failure
did not come from an HTTP response (a stream that could not be resumed, or a protocol
violation). Network failures of non-streaming calls are thrown as-is by `fetch`.

```ts
try {
  await krusta.getThread("t-1");
} catch (error) {
  if (error instanceof KrustaError && error.code === "not_found") { ... }
}
```

### Other methods

`getRun`, `cancelRun`, `listThreads(resourceId, { limit, cursor })`, `getThread`,
`deleteThread`, `listMessages(threadId, { limit, cursor })`, `listTraces({ agentId, status,
runId, threadId, start, end, limit, cursor })` (conditions on the root span), `getTrace`,
`queryTraces({ filter, limit, cursor })`, `querySpans({ filter, limit, cursor })` and
`aggregateTraces(query)` (the last three need the tenant's owner when authentication is on).
Paginated calls return `{ items, next_cursor? }`. Trace times are
nanoseconds as decimal strings (they exceed 2^53); use `BigInt(span.start_time_unix_nano)`
for arithmetic. `krusta.raw` is the underlying typed `openapi-fetch` client.

## Development

```sh
npm ci
npm run generate         # regenerate src/generated/v1.ts from ../../spec/openapi/v1.yaml
npm run check-generated  # fail if src/generated/v1.ts is stale (CI)
npm run build            # tsc -> dist/
npm test                 # typecheck + unit tests (mocked fetch)
npm run test:e2e         # end-to-end and contract tests against the dev server (needs cargo)
```

`npm run test:e2e` starts `cargo run -p krusta-server --example dev_server` (agent `echo`,
token `dev-token`, one preloaded trace, three preloaded experiments), runs `test/e2e/`
against it and stops it. To use a server you started yourself, set `KRUSTA_E2E_URL` (and
`KRUSTA_E2E_TOKEN`, default `dev-token`); it must be the dev server, since the tests rely on
its agent, trace and experiments.

`test/e2e/contract.test.ts` calls every operation of `spec/openapi/v1.yaml` through this
client and validates every response (status, headers, JSON body, each SSE event) against
the spec and `spec/schemas/` with Ajv (JSON Schema 2020-12). It fails when an operation is
never answered with 2xx, or a protected one never with 401.

`src/generated/v1.ts` is generated: never edit it. `scripts/generate.mjs` drops the JSON
Schema `$defs` keyword, which `openapi-typescript` would otherwise emit as a required
property of every object type.
