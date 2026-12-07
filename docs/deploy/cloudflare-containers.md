# Krusta Studio on Cloudflare Containers

[Cloudflare Containers](https://developers.cloudflare.com/containers/) run an image next to
a Worker: the Worker receives the request and forwards it to a container started by a
Durable Object. This guide runs the Krusta image (see [docker.md](docker.md)) that way.
The Containers API changes often: check the linked pages before you copy the code.

You need a Cloudflare account with Containers, Node.js, Wrangler and Docker running
locally (Wrangler builds the image from the Dockerfile and pushes it to your account's
registry). Cloudflare runs `linux/amd64` images.

This guide uses the default scheduling policy: a top-level `image` in `wrangler.jsonc` and
`start()` without an `image` option. Newer Cloudflare examples use
`"scheduling_policy": "durable_object"` with named `images`; that form also needs
`start({ image: this.ctx.container.images.<name>, ... })`. Do not mix the two.

## Project

```text
krusta-studio-worker/
  Dockerfile         # FROM ghcr.io/krusta-ai/krusta:<version>
  wrangler.jsonc
  src/index.ts
```

`Dockerfile` reuses a published image (replace `<version>` with a release), so Wrangler only pushes it:

```dockerfile
# A published release tag.
FROM ghcr.io/krusta-ai/krusta:<version>
```

`wrangler.jsonc` declares the container and its Durable Object
([configuration reference](https://developers.cloudflare.com/workers/wrangler/configuration/#containers)):

```jsonc
{
  "name": "krusta-studio",
  "main": "src/index.ts",
  "compatibility_date": "2026-12-01",
  "observability": { "enabled": true },
  "containers": [{ "class_name": "Studio", "image": "./Dockerfile", "max_instances": 1 }],
  "durable_objects": { "bindings": [{ "name": "STUDIO", "class_name": "Studio" }] },
  "exports": { "Studio": { "type": "durable-object", "storage": "sqlite" } },
  "vars": { "KRUSTA_SERVER": "https://agents.example.com" }
}
```

`src/index.ts` starts the container with the server URL, waits for port 4200 and forwards
every request to it, with the
[Durable Object container API](https://developers.cloudflare.com/containers/api/durable-object-container/):

```ts
import { DurableObject } from "cloudflare:workers";

interface Env {
  STUDIO: DurableObjectNamespace<Studio>;
  KRUSTA_SERVER: string;
}

const PORT = 4200;

export class Studio extends DurableObject<Env> {
  private ready: Promise<void> | undefined;

  async fetch(request: Request): Promise<Response> {
    // Start once and reuse the result while the container runs; start again after it
    // stops (inactivity) or after a failed start.
    if (!this.ctx.container!.running) this.ready = undefined;
    this.ready ??= this.start().catch((error) => {
      this.ready = undefined;
      throw error;
    });
    await this.ready;
    const url = new URL(request.url);
    return this.ctx.container!.getTcpPort(PORT).fetch(
      new Request(`http://container${url.pathname}${url.search}`, request),
    );
  }

  private async start(): Promise<void> {
    const container = this.ctx.container!;
    if (!container.running) {
      // The Studio is static files: the browser calls the Krusta servers itself, so the
      // container needs no Internet access.
      container.start({
        entrypoint: ["/usr/local/bin/krusta", "studio", "--addr", `0.0.0.0:${PORT}`, "--server", this.env.KRUSTA_SERVER],
        enableInternet: false,
      });
    }
    // Also after the Durable Object restarts while its container keeps running.
    await container.setInactivityTimeout(30 * 60 * 1000);
    for (let attempt = 0; attempt < 100; attempt++) {
      try {
        const response = await container.getTcpPort(PORT).fetch("http://container/");
        if (response.ok) return;
      } catch {
        // Not listening yet.
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error(`Krusta Studio did not start on port ${PORT}`);
  }
}

export default {
  fetch(request: Request, env: Env): Promise<Response> {
    // One Studio for everyone: it holds no state.
    return env.STUDIO.getByName("studio").fetch(request);
  },
} satisfies ExportedHandler<Env>;
```

Deploy with `npx wrangler deploy`; the first deploy takes a few minutes while Cloudflare
provisions the image. Then allow the Worker's origin
(`https://krusta-studio.<subdomain>.workers.dev`) in the CORS settings of every server in
`KRUSTA_SERVER`.

To protect the Studio itself, put it behind
[Cloudflare Access](https://developers.cloudflare.com/cloudflare-one/policies/access/); the
servers keep their own bearer tokens, which Studio asks for in Settings.
