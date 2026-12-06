import { Bot, Check, ChevronRight, Filter, Plus, X, type LucideIcon } from "lucide-react";
import { DropdownMenu } from "radix-ui";
import type { ReactNode } from "react";
import { Button } from "@/components/ui/button";
import { STATUS_TYPES, type StatusType } from "@/lib/traces";

/** An active filter: `Field | operator | value | ×`. */
export function FilterPill({
  icon: Icon,
  field,
  operator,
  value,
  onRemove,
}: {
  icon: LucideIcon;
  field: string;
  operator: string;
  value: ReactNode;
  onRemove: () => void;
}) {
  const cell = "inline-flex h-[30px] items-center gap-1.5 border-r border-border px-2.5";
  return (
    <span className="inline-flex items-center overflow-hidden rounded-lg border border-input bg-surface text-[12.5px]">
      <span className={`${cell} text-soft`}>
        <Icon className="size-[13px] text-subtle" aria-hidden />
        {field}
      </span>
      <span className={`${cell} text-subtle`}>{operator}</span>
      <span className={`${cell} text-foreground`}>{value}</span>
      <button
        type="button"
        aria-label={`Remove ${field.toLowerCase()} filter`}
        onClick={onRemove}
        className="grid size-[30px] place-items-center text-subtle hover:text-foreground"
      >
        <X className="size-3" aria-hidden />
      </button>
    </span>
  );
}

const menu =
  "z-50 min-w-44 rounded-lg border border-input bg-surface p-1 text-[13px] text-foreground shadow-lg shadow-black/40";
const item =
  "flex h-8 cursor-default items-center gap-2 rounded-md px-2 outline-none select-none data-[highlighted]:bg-accent data-[state=open]:bg-accent";

/** The "Add filter" menu: pick an agent (server-side) or toggle statuses (client-side). */
export function AddFilterMenu({
  agents,
  agent,
  onAgent,
  statuses,
  onToggleStatus,
}: {
  agents: readonly string[];
  agent: string | undefined;
  onAgent: (agent: string) => void;
  statuses: ReadonlySet<StatusType>;
  onToggleStatus: (status: StatusType) => void;
}) {
  return (
    <DropdownMenu.Root>
      <DropdownMenu.Trigger asChild>
        <Button variant="ghost">
          <Plus aria-hidden />
          Add filter
        </Button>
      </DropdownMenu.Trigger>
      <DropdownMenu.Portal>
        <DropdownMenu.Content align="start" sideOffset={4} className={menu}>
          <DropdownMenu.Sub>
            <DropdownMenu.SubTrigger className={item}>
              <Bot className="size-3.5 text-subtle" aria-hidden />
              <span className="grow">Agent</span>
              <ChevronRight className="size-3.5 text-subtle" aria-hidden />
            </DropdownMenu.SubTrigger>
            <DropdownMenu.Portal>
              <DropdownMenu.SubContent sideOffset={6} className={menu}>
                {agents.length === 0 && <div className="px-2 py-1.5 text-subtle">No agents</div>}
                {agents.map((id) => (
                  <DropdownMenu.Item
                    key={id}
                    className={item}
                    onSelect={() => {
                      onAgent(id);
                    }}
                  >
                    <span className="w-3.5">{id === agent && <Check className="size-3.5" aria-hidden />}</span>
                    {id}
                  </DropdownMenu.Item>
                ))}
              </DropdownMenu.SubContent>
            </DropdownMenu.Portal>
          </DropdownMenu.Sub>
          <DropdownMenu.Sub>
            <DropdownMenu.SubTrigger className={item}>
              <Filter className="size-3.5 text-subtle" aria-hidden />
              <span className="grow">Status</span>
              <ChevronRight className="size-3.5 text-subtle" aria-hidden />
            </DropdownMenu.SubTrigger>
            <DropdownMenu.Portal>
              <DropdownMenu.SubContent sideOffset={6} className={menu}>
                {STATUS_TYPES.map((status) => (
                  <DropdownMenu.CheckboxItem
                    key={status}
                    className={item}
                    checked={statuses.has(status)}
                    onCheckedChange={() => {
                      onToggleStatus(status);
                    }}
                    onSelect={(e) => {
                      e.preventDefault();
                    }}
                  >
                    <span className="w-3.5">
                      <DropdownMenu.ItemIndicator>
                        <Check className="size-3.5" aria-hidden />
                      </DropdownMenu.ItemIndicator>
                    </span>
                    {status}
                  </DropdownMenu.CheckboxItem>
                ))}
              </DropdownMenu.SubContent>
            </DropdownMenu.Portal>
          </DropdownMenu.Sub>
        </DropdownMenu.Content>
      </DropdownMenu.Portal>
    </DropdownMenu.Root>
  );
}
