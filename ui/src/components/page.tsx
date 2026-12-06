import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

/** The bar at the top of every page: breadcrumb on the left, actions on the right. */
export function TopBar({ crumbs, children }: { crumbs: ReactNode; children?: ReactNode }) {
  return (
    <header className="flex min-h-14 flex-wrap items-center gap-2 border-b border-border px-6 py-2.5">
      <nav aria-label="Breadcrumb" className="flex grow items-center gap-2 text-muted-foreground [&>*:last-child]:font-medium [&>*:last-child]:text-foreground">
        {crumbs}
      </nav>
      {children}
    </header>
  );
}

/** A breadcrumb separator. */
export function CrumbSep() {
  return (
    <span className="text-faint" aria-hidden>
      /
    </span>
  );
}

/** Page title, subtitle and actions, below the top bar. */
export function PageTitle({
  title,
  subtitle,
  children,
}: {
  title: ReactNode;
  subtitle?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-end justify-between gap-3">
      <div className="min-w-0">
        <h1 className="text-[22px] font-semibold tracking-[-0.02em]">{title}</h1>
        {subtitle && <p className="mt-1 text-subtle">{subtitle}</p>}
      </div>
      {children && <div className="flex flex-wrap items-center gap-2">{children}</div>}
    </div>
  );
}

/** Padded page body. */
export function PageBody({ className, children }: { className?: string; children: ReactNode }) {
  return <div className={cn("flex min-w-0 grow flex-col gap-5 p-6", className)}>{children}</div>;
}

/** A dashed box for "nothing here yet". */
export function EmptyState({ title, children }: { title: ReactNode; children?: ReactNode }) {
  return (
    <div className="flex flex-col items-center gap-1.5 rounded-xl border border-dashed border-input px-6 py-10 text-center">
      <p className="font-medium">{title}</p>
      {children && <div className="max-w-md text-subtle">{children}</div>}
    </div>
  );
}
