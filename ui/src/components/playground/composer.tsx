import { ArrowUp, Wrench } from "lucide-react";
import type { KeyboardEvent, SyntheticEvent } from "react";

/** The message box: Enter sends, Shift+Enter adds a line; Stop while a run streams. */
export function Composer({
  agentId,
  value,
  onChange,
  onSubmit,
  busy,
  canStop,
  onStop,
  toolCount,
  onShowTools,
}: {
  agentId: string;
  value: string;
  onChange: (value: string) => void;
  onSubmit: (e?: SyntheticEvent) => void;
  busy: boolean;
  /** The run id is known, so the run can be cancelled. */
  canStop: boolean;
  onStop: () => void;
  toolCount: number | undefined;
  onShowTools: () => void;
}) {
  const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) onSubmit(e);
  };
  return (
    <form
      onSubmit={onSubmit}
      className="flex flex-col gap-2 rounded-[14px] border border-input bg-[#121214] pt-2.5 pr-2.5 pb-2 pl-3.5 focus-within:border-[#3a3a40]"
    >
      <textarea
        aria-label="Message"
        placeholder={`Message ${agentId}…`}
        value={value}
        rows={2}
        className="resize-none border-0 bg-transparent py-1 text-sm text-foreground outline-none placeholder:text-subtle focus-visible:outline-none"
        onChange={(e) => {
          onChange(e.target.value);
        }}
        onKeyDown={onKeyDown}
      />
      <div className="flex items-center gap-1.5">
        {toolCount !== undefined && (
          <button
            type="button"
            onClick={onShowTools}
            className="inline-flex h-[30px] items-center gap-1.5 rounded-lg border border-[#26262b] px-2.5 text-xs text-muted-foreground hover:bg-accent hover:text-foreground"
          >
            <Wrench className="size-3" aria-hidden />
            {toolCount === 1 ? "1 tool" : `${toolCount} tools`}
          </button>
        )}
        <span className="grow" />
        <span className="text-[11px] text-subtle">Shift ⏎ new line</span>
        {busy ? (
          <button
            type="button"
            aria-label="Stop"
            title="Stop the run"
            onClick={onStop}
            disabled={!canStop}
            className="grid size-8 place-items-center rounded-full bg-foreground text-background disabled:opacity-50"
          >
            <svg width="12" height="12" viewBox="0 0 24 24" aria-hidden>
              <rect x="5" y="5" width="14" height="14" rx="2" fill="currentColor" />
            </svg>
          </button>
        ) : (
          <button
            type="submit"
            aria-label="Send"
            title="Send (Enter)"
            disabled={value.trim() === ""}
            className="grid size-8 place-items-center rounded-full bg-foreground text-background disabled:opacity-40"
          >
            <ArrowUp className="size-4" strokeWidth={2.4} aria-hidden />
          </button>
        )}
      </div>
    </form>
  );
}
