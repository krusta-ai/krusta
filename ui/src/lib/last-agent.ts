const KEY = "krusta.studio.lastAgent";

/** The agent last opened in the playground, if any. */
export function getLastAgent(): string | null {
  return window.localStorage.getItem(KEY);
}

/** Remembers the agent opened in the playground, for the sidebar's Playground link. */
export function setLastAgent(agentId: string): void {
  window.localStorage.setItem(KEY, agentId);
}
