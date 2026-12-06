import { cva, type VariantProps } from "class-variance-authority";
import type { ComponentProps } from "react";
import { cn } from "@/lib/utils";

const badgeVariants = cva(
  "inline-flex items-center gap-1.5 whitespace-nowrap rounded-md px-1.5 text-[11.5px] font-medium leading-5",
  {
    variants: {
      tone: {
        ok: "bg-ok/12 text-ok",
        warn: "bg-warn/13 text-warn",
        error: "bg-error/13 text-error",
        info: "bg-info/15 text-info",
        brand: "bg-primary/15 text-ember-soft",
        muted: "bg-accent text-muted-foreground",
      },
    },
    defaultVariants: { tone: "muted" },
  },
);

/** A small status label. With `dot` it starts with a colored dot (pulsing when `live`). */
export function Badge({
  className,
  tone,
  dot = false,
  live = false,
  children,
  ...props
}: ComponentProps<"span"> & VariantProps<typeof badgeVariants> & { dot?: boolean; live?: boolean }) {
  return (
    <span className={cn(badgeVariants({ tone }), className)} {...props}>
      {dot && <span className={cn("size-1.5 rounded-full bg-current", live && "animate-pulse")} aria-hidden />}
      {children}
    </span>
  );
}

/** A monospace chip for tool names, ids and models. */
export function Chip({ className, ...props }: ComponentProps<"span">) {
  return (
    <span
      className={cn(
        "inline-block rounded-[5px] border border-[#26262b] bg-muted px-1.5 font-mono text-[11px] leading-5 text-soft",
        className,
      )}
      {...props}
    />
  );
}
