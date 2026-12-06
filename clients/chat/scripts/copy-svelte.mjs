// Copies the Svelte component next to the compiled bindings: `tsc` does not handle
// `.svelte` files, and apps compile them with their own Svelte toolchain. Its relative
// imports (`../chat.js`, `../view.js`) resolve to the compiled modules in `dist/`.
import { copyFileSync, mkdirSync, writeFileSync } from "node:fs";

mkdirSync("dist/svelte", { recursive: true });
copyFileSync("src/svelte/KrustaChat.svelte", "dist/svelte/KrustaChat.svelte");
writeFileSync(
  "dist/svelte/KrustaChat.svelte.d.ts",
  `import type { Component } from "svelte";
import type { ChatOptions } from "../chat.js";
import type { ChatLabels } from "../view.js";
/** A complete chat: transcript, tool approval and message box. */
declare const KrustaChat: Component<ChatOptions & { labels?: Partial<ChatLabels> }>;
export default KrustaChat;
`,
);
