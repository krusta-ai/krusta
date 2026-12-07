import { getServer } from "@/api/client";
import { serverKey } from "./servers";

const KEY = "krusta.studio.lastAgent";

/** The agent last opened in the playground on the server in use, if any. */
export function getLastAgent(): string | null {
  return window.localStorage.getItem(serverKey(KEY, getServer()));
}

/** Remembers the agent opened in the playground, for the sidebar's Playground link. */
export function setLastAgent(agentId: string): void {
  window.localStorage.setItem(serverKey(KEY, getServer()), agentId);
}
