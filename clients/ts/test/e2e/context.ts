/// <reference types="vite/client" />
/** Values provided by `global-setup.mjs`, and a client for the server under test. */
import { inject } from "vitest";
import { createKrustaClient, type KrustaClientOptions } from "../../src/index.js";

declare module "vitest" {
  export interface ProvidedContext {
    /** Base URL of the server under test. */
    e2eUrl: string;
    /** Its bearer token. */
    e2eToken: string;
  }
}

export const url = inject("e2eUrl");
export const token = inject("e2eToken");

/** A client of the server under test, authenticated unless `token` is overridden. */
export function client(options: Partial<KrustaClientOptions> = {}) {
  return createKrustaClient({ baseUrl: url, token, ...options });
}
