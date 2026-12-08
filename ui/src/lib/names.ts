/**
 * The characters of a name, as an HTML `pattern` (which the browser anchors at both
 * ends): 1 to 64 letters, digits, `-` or `_`.
 */
export const NAME_PATTERN = "[A-Za-z0-9_\\-]{1,64}";

const NAME = new RegExp(`^${NAME_PATTERN}$`, "v");

/**
 * Whether `text` is a name the server takes: the rule of `DatasetName`, `ScorerName`
 * and `ToolName`, 1 to 64 ASCII letters, digits, `-` or `_`.
 */
export function isName(text: string): boolean {
  return NAME.test(text);
}
