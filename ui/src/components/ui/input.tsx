import type { ComponentProps } from "react";
import { cn } from "@/lib/utils";

const field =
  "w-full rounded-lg border border-input bg-surface px-2.5 text-[13px] text-foreground placeholder:text-subtle focus:border-ring focus:outline-none disabled:opacity-50";

/** A text input. */
export function Input({ className, ...props }: ComponentProps<"input">) {
  return <input className={cn(field, "h-8", className)} {...props} />;
}

/** A multi-line text input. */
export function Textarea({ className, ...props }: ComponentProps<"textarea">) {
  return <textarea className={cn(field, "py-2 leading-relaxed", className)} {...props} />;
}

/** A drop-down list. */
export function Select({ className, ...props }: ComponentProps<"select">) {
  return <select className={cn(field, "h-8", className)} {...props} />;
}
