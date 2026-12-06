/**
 * Copies `text` to the clipboard. Resolves to `false`, never rejects, when the clipboard is
 * not available (for example on plain HTTP from another host) or the browser refuses.
 */
export async function copyText(text: string): Promise<boolean> {
  // Both are typed as always present, but `navigator` is missing outside browsers and
  // `navigator.clipboard` outside secure contexts.
  const navigator = globalThis.navigator as Navigator | undefined;
  const clipboard: Clipboard | undefined = navigator?.clipboard;
  if (clipboard === undefined) return false;
  try {
    await clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}
