// Lets `tsc` type the `.svelte` import of `index.ts`. The component itself is compiled by
// the app's Svelte toolchain and checked by the test suite.
declare module "*.svelte" {
  import type { Component } from "svelte";
  import type { ChatOptions } from "../chat.js";
  import type { ChatLabels } from "../view.js";
  const component: Component<ChatOptions & { labels?: Partial<ChatLabels> }>;
  export default component;
}
