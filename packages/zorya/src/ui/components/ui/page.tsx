// ---------------------------------------------------------------------------
// Page — shared top-level wrapper for every dashboard page.
//
// Centralizes max-width, horizontal centering, top/side/bottom padding, and
// the page-in animation so every page reads at the same width and the
// content doesn't visibly jump when switching tabs in the sidebar.
//
// Some pages (e.g. error states) want a tighter `space-y` rhythm or none at
// all — pass `space="none"` to opt out of the default vertical gap.
//
// PageHeader is the matching title block: an eyebrow naming the area, the
// title, inline meta (counts, refresh cadence), a description, and the
// page's actions. It stacks on narrow screens and sits in one row from `lg`.
// ---------------------------------------------------------------------------

import type { ComponentChildren } from "preact";

export interface PageProps {
  children: ComponentChildren;
  /** Vertical spacing between direct children. `default` = space-y-5. */
  space?: "default" | "none";
  /** Extra classes applied to the wrapper. */
  className?: string;
}

export interface PageHeaderProps {
  title: string;
  /** Short area label above the title (e.g. "Operations"). */
  eyebrow?: string;
  description?: ComponentChildren;
  /** Inline facts beside the title: counts, refresh cadence. */
  meta?: ComponentChildren;
  /** Buttons and controls, right-aligned from `lg`. */
  actions?: ComponentChildren;
}

const SPACE_CLASS: Record<NonNullable<PageProps["space"]>, string> = {
  default: "space-y-5",
  none: "",
};

export function Page({ children, space = "default", className = "" }: PageProps) {
  return (
    <div
      class={`anim-page py-6 px-4 md:px-7 xl:px-9 xl:py-8 max-w-[1480px] mx-auto ${SPACE_CLASS[space]} ${className}`}
    >
      {children}
    </div>
  );
}

export function PageHeader({ title, eyebrow, description, meta, actions }: PageHeaderProps) {
  return (
    <div class="flex flex-col gap-3 border-b border-base-content/10 pb-4 lg:flex-row lg:items-center md:justify-between">
      <div class="min-w-0">
        {eyebrow && <div class="mb-1.5 text-xs font-medium text-base-content/60">{eyebrow}</div>}
        <div class="flex flex-wrap items-center gap-x-3 gap-y-1">
          <h2 class="text-[26px] font-semibold tracking-tight leading-tight">{title}</h2>
          {meta && (
            <div class="flex flex-wrap items-center gap-2 text-xs text-base-content/55">{meta}</div>
          )}
        </div>
        {description && (
          <div class="mt-1.5 max-w-3xl text-[13px] text-base-content/65">{description}</div>
        )}
      </div>
      {actions && <div class="flex shrink-0 flex-wrap items-center gap-2">{actions}</div>}
    </div>
  );
}

/** Thin vertical rule between `PageHeader` meta items. */
export function MetaDivider() {
  return <span class="h-3 w-px bg-base-content/15" />;
}

/** The strip of search and filter controls under a `PageHeader`. */
export function PageToolbar({ children }: { children: ComponentChildren }) {
  return (
    <div class="flex flex-col gap-3 md:flex-row md:items-center md:justify-between">{children}</div>
  );
}
