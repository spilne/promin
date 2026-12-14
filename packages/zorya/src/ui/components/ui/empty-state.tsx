import type { ComponentChildren } from "preact";

interface EmptyStateProps {
  /** Short message. */
  message: string;
  /** Optional subtitle / hint text below the message. */
  hint?: string;
  /** Optional action (e.g. a button). */
  children?: ComponentChildren;
  /** Tailwind vertical padding class. Default "py-8". */
  pad?: string;
}

export function EmptyState({ message, hint, children, pad = "py-8" }: EmptyStateProps) {
  return (
    <div class={`flex flex-col items-center text-center text-base-content/55 ${pad}`}>
      <svg
        aria-hidden="true"
        class="mb-3 h-7 w-7 text-base-content/50"
        viewBox="0 0 24 24"
        fill="none"
        stroke="currentColor"
        stroke-width="1.5"
        stroke-linejoin="round"
      >
        <path d="M3 13 6 5h12l3 8v6H3zM3 13h5l2 3h4l2-3h5" />
      </svg>
      <div class="text-sm font-medium text-base-content/70">{message}</div>
      {hint && <div class="mt-1 max-w-md text-xs text-base-content/45">{hint}</div>}
      {children && <div class="mt-3 flex justify-center">{children}</div>}
    </div>
  );
}
