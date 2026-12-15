import { prompt } from "../../lib/dialogs.ts";
import { NamespaceSwitcher } from "./namespace-switcher.tsx";

interface SidebarProps {
  route: string;
  onNavigate: (path: string) => void;
}

interface NavItem {
  path: string;
  label: string;
  icon: string;
  disabled?: boolean;
}

// Each path uses the same 24px grid in both sidebar layouts.
const SECTIONS: Array<{ title?: string; items: NavItem[] }> = [
  {
    title: "Workflows",
    items: [
      { path: "/", label: "Runs", icon: "M3 12h4l3-8 4 16 3-8h4" },
      { path: "/workflows", label: "Workflows", icon: "M3 3h7v6H3zM14 15h7v6h-7zM6 9v9h8" },
      {
        path: "/builder",
        label: "Builder",
        icon: "M4 4h6v6H4zM14 14h6v6h-6zM4 14h6v6H4zM17 3v8m-4-4h8",
      },
      {
        path: "/schedules",
        label: "Schedules",
        icon: "M3 5h18v16H3zM3 10h18M8 3v4m8-4v4M7 14h2m4 0h2m-8 3h2",
      },
      {
        path: "/signals",
        label: "Signals",
        icon: "M12 11a1 1 0 1 0 0 2 1 1 0 1 0 0-2M8 8a6 6 0 0 0 0 8m8-8a6 6 0 0 1 0 8M5 5a10 10 0 0 0 0 14M19 5a10 10 0 0 1 0 14",
      },
      { path: "/workers", label: "Workers", icon: "M3 4h18v6H3zM3 14h18v6H3zM7 7h1m-1 10h1" },
    ],
  },
  {
    title: "Agents",
    items: [
      {
        path: "/agents",
        label: "Registry",
        icon: "M12 3v4M5 7h14a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2M9 12v3m6-3v3",
      },
      {
        path: "/roles",
        label: "Roles",
        icon: "M15 8a4 4 0 1 1-8 0 4 4 0 0 1 8 0M3 20a8 6 0 0 1 16 0M18 5q5 3 0 6m1 4q3 1 3 5",
      },
      {
        path: "/instances",
        label: "Instances",
        icon: "M12 3 2 8l10 5 10-5zM2 12l10 5 10-5M2 16l10 5 10-5",
      },
      {
        path: "/tools",
        label: "Tools",
        icon: "M21 7a6 6 0 0 1-8 7L6 21a2.1 2.1 0 0 1-3-3l7-7a6 6 0 0 1 7-8l-4 4 4 4z",
      },
      {
        path: "/mcp-endpoints",
        label: "MCP endpoints",
        icon: "M8 3v5m8-5v5M5 8h14v3a7 7 0 0 1-14 0zM12 18v3",
      },
      { path: "/skills", label: "Skills", icon: "M14 2 4 14h7l-1 8 10-12h-7z" },
      { path: "/fragments", label: "Fragments", icon: "M8 6 2 12l6 6m8-12 6 6-6 6M14 4l-4 16" },
      {
        path: "/dags",
        label: "DAGs",
        icon: "M9 3h6v5H9zM2 16h6v5H2zM16 16h6v5h-6zM12 8v4M5 16v-4h14v4",
      },
      { path: "/evals", label: "Evals", icon: "M9 3h6v4H9zM9 5H5v16h14V5h-4M8 14l3 3 5-6" },
      {
        path: "/knowledge",
        label: "Knowledge",
        icon: "M3 4q6-1 9 2 3-3 9-2v15q-6-1-9 2-3-3-9-2zM12 6v15",
      },
    ],
  },
  {
    title: "Settings",
    items: [
      {
        path: "/secrets",
        label: "Secrets",
        icon: "M7 10V7a5 5 0 0 1 10 0v3M4 10h16v11H4zM12 14v3",
      },
    ],
  },
  {
    title: "Coming soon",
    items: [
      {
        path: "/alerts",
        label: "Alerts",
        icon: "M4 17h16l-2-4V9a6 6 0 0 0-12 0v4zM10 20q2 2 4 0",
        disabled: true,
      },
    ],
  },
];

/**
 * The navigation rail. Below `lg` it collapses to icons (labels move to
 * tooltips) so the page keeps its width on small screens; it stays pinned
 * while the page scrolls.
 */
export function Sidebar({ route, onNavigate }: SidebarProps) {
  return (
    <aside class="sticky top-0 h-screen w-16 shrink-0 border-r border-base-content/10 bg-base-300 flex flex-col lg:w-56 z-20">
      <div class="flex flex-col items-center pt-5 pb-2 lg:items-start lg:px-5">
        <picture>
          <source media="(min-width: 1024px)" srcSet="/brand/promin.svg#reverse" />
          <img src="/brand/promin-mark.svg" alt="Promin" class="w-9 lg:w-32" />
        </picture>
        <div class="hidden lg:flex items-center gap-2 mt-2 text-xs font-medium">
          Zorya <span class="text-base-content/60">Control plane</span>
        </div>
      </div>

      <NamespaceSwitcher />

      <nav class="flex-1 py-3 space-y-4 overflow-y-auto">
        {SECTIONS.map((section) => (
          <div>
            {section.title && (
              <div class="hidden px-5 mb-1.5 font-mono text-[10px] uppercase tracking-[0.13em] text-base-content/60 lg:block">
                {section.title}
              </div>
            )}
            <ul class="px-2 space-y-0.5">
              {section.items.map((item) => {
                const active = !item.disabled && isActive(route, item.path);
                return (
                  <li>
                    {item.disabled ? (
                      <span
                        class="opacity-40 cursor-not-allowed flex items-center justify-center gap-3 rounded-sm px-3 py-1.5 text-[13px] lg:justify-start"
                        title={item.label}
                      >
                        <NavIcon path={item.icon} />
                        <span class="hidden lg:inline">{item.label}</span>
                      </span>
                    ) : (
                      <a
                        href={item.path}
                        onClick={(e) => {
                          e.preventDefault();
                          onNavigate(item.path);
                        }}
                        title={item.label}
                        aria-current={active ? "page" : undefined}
                        class={`flex items-center justify-center gap-3 rounded-sm px-3 py-1.5 text-[13px] leading-5 transition-colors lg:justify-start ${
                          active
                            ? "bg-primary/10 text-primary font-semibold shadow-[inset_3px_0_currentColor]"
                            : "text-base-content/75 hover:bg-base-100 hover:text-base-content"
                        }`}
                      >
                        <NavIcon path={item.icon} />
                        <span class="hidden lg:inline">{item.label}</span>
                      </a>
                    )}
                  </li>
                );
              })}
            </ul>
          </div>
        ))}
      </nav>

      <div class="px-2 py-3 border-t border-base-content/10">
        <ApiKeyButton />
      </div>
    </aside>
  );
}

function NavIcon({ path }: { path: string }) {
  return (
    <svg
      aria-hidden="true"
      class="h-4 w-4 shrink-0"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      stroke-width="1.7"
      stroke-linecap="round"
      stroke-linejoin="round"
    >
      <path d={path} />
    </svg>
  );
}

function isActive(route: string, path: string): boolean {
  if (path === "/") return route === "/" || route.startsWith("/runs");
  return route.startsWith(path);
}

function ApiKeyButton() {
  const setKey = async () => {
    const current = localStorage.getItem("zorya_api_key") ?? "";
    const next = await prompt({
      title: "API key",
      label: "Bearer token",
      initial: current,
      placeholder: "leave blank to clear",
    });
    if (next === null) return;
    if (next) localStorage.setItem("zorya_api_key", next);
    else localStorage.removeItem("zorya_api_key");
    location.reload();
  };
  const hasKey = !!localStorage.getItem("zorya_api_key");
  return (
    <button
      class="btn btn-ghost btn-sm w-full justify-center gap-2 lg:justify-start"
      onClick={setKey}
      title={hasKey ? "API key: set" : "API key: none"}
    >
      <span
        class={`w-2 h-2 shrink-0 rounded-full ${hasKey ? "bg-success" : "bg-base-content/30"}`}
      />
      <span class="hidden text-sm lg:inline">API key</span>
      <span class="ml-auto hidden text-[10px] uppercase text-base-content/40 lg:inline">
        {hasKey ? "set" : "none"}
      </span>
    </button>
  );
}
