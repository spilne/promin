import type * as preact from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { useFetch } from "../../hooks/use-fetch.ts";
import { useNamespace } from "../../hooks/use-namespace.ts";
import {
  api,
  instancesApi,
  type AgentInstanceDto,
  type GuardrailStatus,
} from "../../api/client.ts";
import type {
  Message,
  RegisteredAgent,
  ThreadSummary,
} from "../../../server/routes/agents/agent-gateway-deps.ts";
import { Page } from "../ui/page.tsx";
import { Skeleton } from "../ui/skeleton.tsx";
import { formatRelative } from "../../lib/format.ts";
import { appendGuardrailStatus, guardrailStatusLabel } from "../../lib/guardrail-status.ts";
import { toast } from "../../lib/dialogs.ts";
import { Markdown } from "../../lib/markdown.tsx";
import { MemoryInspector } from "./memory-inspector.tsx";
import { AgentConfigDrawer } from "./agent-config-drawer.tsx";
import { AgentTraceModal } from "./agent-trace-modal.tsx";
import { ThreadBudgetBadge } from "./thread-budget-badge.tsx";
import { LiveScoreSummary } from "../evals/live-score-summary.tsx";
import { systemToolsFor, SystemToolChips } from "./system-tools.tsx";
import {
  describeContent,
  inlineRoleDefinition,
  textPart,
  type MediaPart,
  type MessageContent,
} from "@promin/agent/browser";
import {
  ATTACHMENT_ACCEPT,
  AttachmentList,
  BlobNamespace,
  MAX_ATTACHMENT_BYTES,
  MessageContentView,
  attachmentBytes,
  uploadAttachment,
} from "./message-content.tsx";

interface AgentDetailProps {
  id: string;
  onBack: () => void;
  /** Navigate to another agent's detail — used after a clone. */
  onOpenAgent?: (id: string) => void;
  /** Open this thread (e.g. from a live score's link). */
  initialThread?: string;
  /** Open as this resource (the thread's owner). */
  initialResourceId?: string;
}

// Local-only persistence: only the resource (owner / user) id lives in
// localStorage. Namespace comes from the global sidebar switcher
// (`useNamespace`) so the entire dashboard scopes consistently and the
// agent page doesn't fight the global selector with its own input.
const RESOURCE_KEY = "zorya_agent_resource";
const ACTIVE_THREAD_KEY = "zorya_agent_active_thread";

export interface Tenant {
  namespaceId: string;
  resourceId: string;
}

function loadResourceId(): string {
  return localStorage.getItem(RESOURCE_KEY) ?? "alice";
}

function saveResourceId(id: string) {
  localStorage.setItem(RESOURCE_KEY, id);
}

export function AgentDetail({
  id,
  onBack,
  onOpenAgent,
  initialThread,
  initialResourceId,
}: AgentDetailProps) {
  // Namespace comes from the global sidebar switcher; only resourceId is
  // page-local state. Default to "default" when no namespace is selected
  // so the agent API still has something to scope by — same convention
  // the rest of the dashboard uses.
  const [globalNamespace] = useNamespace();
  const [resourceId, setResourceId] = useState<string>(() => initialResourceId ?? loadResourceId());
  const tenant = useMemo<Tenant>(
    () => ({ namespaceId: globalNamespace || "default", resourceId }),
    [globalNamespace, resourceId],
  );
  const setTenant = (t: Tenant) => setResourceId(t.resourceId);
  const [activeThread, setActiveThread] = useState<string | null>(
    () => initialThread ?? localStorage.getItem(`${ACTIVE_THREAD_KEY}:${id}`),
  );
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [configOpen, setConfigOpen] = useState(false);
  const [traceOpen, setTraceOpen] = useState(false);

  // Persist resource id + active thread (namespace already persists in
  // the global useNamespace store).
  useEffect(() => saveResourceId(resourceId), [resourceId]);
  useEffect(() => {
    if (activeThread) localStorage.setItem(`${ACTIVE_THREAD_KEY}:${id}`, activeThread);
    else localStorage.removeItem(`${ACTIVE_THREAD_KEY}:${id}`);
  }, [activeThread, id]);

  const { data: agent, error, refresh: refreshAgent } = useFetch(() => api.getAgent(id), [id]);

  // Reconciliation health for this recipe — surfaces broken tool refs as
  // a badge alongside the model + capabilities. Fetched lazily; missing
  // health endpoint or empty report yields an empty `missingTools` array.
  const { data: health } = useFetch(() => api.getToolCatalogHealth(), [], 0);
  const missingTools = useMemo(() => {
    if (!health || !agent) return [];
    const entry = health.recipes.find(
      (r) => r.recipeId === agent.id && r.version === agent.version,
    );
    return entry?.missing ?? [];
  }, [health, agent]);

  const { data: threadsResp, refresh: refreshThreads } = useFetch(
    () => api.listAgentThreads(id, tenant),
    [id, tenant.namespaceId, tenant.resourceId],
    15_000,
  );

  if (error) {
    return (
      <Page space="none">
        <div class="alert alert-error">{error.message}</div>
      </Page>
    );
  }

  const threads = threadsResp?.threads ?? [];

  const page = (
    <Page space="none">
      <div class="flex flex-col gap-3">
        <div class="flex items-start justify-between gap-3">
          <div class="flex min-w-0 items-start gap-3">
            <button class="btn btn-sm btn-ghost shrink-0" onClick={onBack}>
              ← Agents
            </button>
            <div class="min-w-0">
              <h2 class="text-xl font-semibold font-mono break-all">{id}</h2>
              {agent && (
                <div class="mt-1">
                  <AgentMetaBadges agent={agent} missingTools={missingTools} />
                </div>
              )}
              {agent && agent.backend.type === "local" && (
                <div class="mt-1">
                  <SystemToolChips
                    tools={systemToolsFor({
                      skillCount: inlineRoleDefinition(agent.backend.role)?.skills?.length ?? 0,
                      knowledge: agent.backend.knowledge ?? [],
                      hasNetwork: agent.backend.network !== undefined,
                    })}
                  />
                </div>
              )}
              {agent?.metadata.description && (
                <p class="text-xs text-base-content/60 mt-1">{agent.metadata.description}</p>
              )}
              {agent?.backend.type === "local" && agent.backend.liveScoring !== undefined && (
                <div class="mt-1">
                  <LiveScoreSummary agentId={id} namespaceId={tenant.namespaceId} />
                </div>
              )}
            </div>
          </div>
          <div class="flex shrink-0 items-center gap-3">
            <button
              class="btn btn-md btn-square btn-ghost text-2xl"
              onClick={() => setConfigOpen(true)}
              aria-label="Manage agent"
              title="Manage this agent — view recipe and run Edit / Clone / Secrets / Versions / Export TS"
            >
              ⚙
            </button>
          </div>
        </div>

        <IdentityBar agentId={id} tenant={tenant} onChange={setTenant} />

        <div class="grid grid-cols-1 md:grid-cols-[260px_1fr] gap-4 min-h-[60vh]">
          <ThreadSidebar
            agentId={id}
            tenant={tenant}
            threads={threads}
            activeThread={activeThread}
            onSelect={setActiveThread}
            onNew={(threadId) => {
              setActiveThread(threadId);
              refreshThreads();
            }}
            onRenamed={refreshThreads}
          />
          {activeThread ? (
            <ChatPane
              key={`${id}:${activeThread}:${tenant.namespaceId}:${tenant.resourceId}`}
              agentId={id}
              threadId={activeThread}
              tenant={tenant}
              onTurnComplete={refreshThreads}
              onInspect={() => setInspectorOpen(true)}
              onTrace={() => setTraceOpen(true)}
              onArchived={() => {
                setActiveThread(null);
                refreshThreads();
              }}
            />
          ) : (
            <div class="card bg-base-100 shadow flex items-center justify-center text-center text-base-content/50 p-8">
              <div>
                <p class="text-lg mb-2">No thread selected</p>
                <p class="text-sm">
                  Pick a thread from the sidebar or start a new one to begin chatting.
                </p>
                <button class="btn btn-xs btn-ghost mt-3" onClick={() => setInspectorOpen(true)}>
                  Browse tenant memory →
                </button>
              </div>
            </div>
          )}
        </div>
      </div>

      {inspectorOpen && (
        <MemoryInspector
          agentId={id}
          namespaceId={tenant.namespaceId}
          resourceId={tenant.resourceId || undefined}
          initialThreadId={activeThread ?? undefined}
          onClose={() => setInspectorOpen(false)}
        />
      )}

      {configOpen && (
        <AgentConfigDrawer
          agent={agent}
          onClose={() => setConfigOpen(false)}
          tenant={tenant}
          namespaceId={tenant.namespaceId}
          onSaved={() => refreshAgent()}
          onSavedAndTest={() => {
            refreshAgent();
            // Fresh client-generated thread id matches the ThreadSidebar
            // pattern; no server pre-create needed (first message creates
            // the thread row).
            const threadId = `chat-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}`;
            setActiveThread(threadId);
            refreshThreads();
          }}
          onCloned={(newId) => {
            setConfigOpen(false);
            onOpenAgent?.(newId);
          }}
        />
      )}
      {traceOpen && agent && activeThread && (
        <AgentTraceModal
          agentId={id}
          threadId={activeThread}
          namespaceId={tenant.namespaceId}
          {...(tenant.resourceId && { resourceId: tenant.resourceId })}
          onClose={() => setTraceOpen(false)}
        />
      )}
    </Page>
  );
  // Blob attachments in the chat, trace and memory views resolve in the
  // tenant's namespace.
  return <BlobNamespace.Provider value={tenant.namespaceId}>{page}</BlobNamespace.Provider>;
}

function AgentMetaBadges({
  agent,
  missingTools,
}: {
  agent: RegisteredAgent;
  missingTools?: ReadonlyArray<string>;
}) {
  const model =
    agent.backend.type === "local"
      ? `${agent.backend.model.provider}/${agent.backend.model.id}`
      : agent.backend.type;
  const skills =
    agent.backend.type === "local" ? (inlineRoleDefinition(agent.backend.role)?.skills ?? []) : [];
  const isDisabled = !agent.enabled;
  return (
    <div class="flex gap-1 flex-wrap items-center">
      {isDisabled && (
        <span
          class="badge badge-sm badge-error"
          title="Recipe is disabled. Invocations return 410."
        >
          DISABLED
        </span>
      )}
      <span class="badge badge-sm badge-outline font-mono">v{agent.version}</span>
      <span class="badge badge-sm badge-outline font-mono">{model}</span>
      {agent.metadata.capabilities.map((c) => (
        <span class="badge badge-sm badge-info badge-outline">{c}</span>
      ))}
      {agent.metadata.tags.map((t) => (
        <span class="badge badge-sm badge-ghost">{t}</span>
      ))}
      {skills.length > 0 && (
        <span
          class="badge badge-sm badge-secondary badge-outline"
          title={`Loadable skills: ${skills.map((s) => s.id).join(", ")}`}
        >
          🧩 {skills.length} skill{skills.length > 1 ? "s" : ""}
        </span>
      )}
      {missingTools && missingTools.length > 0 && (
        <span
          class="badge badge-sm badge-warning"
          title={`Recipe references tools that aren't wired: ${missingTools.join(", ")}`}
        >
          ⚠ {missingTools.length} broken tool
          {missingTools.length > 1 ? "s" : ""}
        </span>
      )}
    </div>
  );
}

// Detects whether a resourceId was produced by composeAgentInstanceId
// (contains "::" separator). Used to pick the initial UI mode.
function looksLikeInstanceId(resourceId: string) {
  return resourceId.includes("::");
}

function IdentityBar({
  agentId,
  tenant,
  onChange,
}: {
  agentId: string;
  tenant: Tenant;
  onChange: (t: Tenant) => void;
}) {
  const [instances, setInstances] = useState<AgentInstanceDto[]>([]);
  const [rawMode, setRawMode] = useState(() => !looksLikeInstanceId(tenant.resourceId));
  const [showNew, setShowNew] = useState(false);
  const [newOwner, setNewOwner] = useState("");
  const [creating, setCreating] = useState(false);

  useEffect(() => {
    instancesApi
      .listForAgent(agentId, { namespaceId: tenant.namespaceId, limit: 50 })
      .then((r) => {
        setInstances(r.instances);
        // Auto-switch to instance mode when the stored resourceId matches a loaded instance.
        if (r.instances.some((i) => i.id === tenant.resourceId)) setRawMode(false);
      })
      .catch(() => {});
  }, [agentId, tenant.namespaceId]);

  const selectedInstance = instances.find((i) => i.id === tenant.resourceId);

  const createInstance = async () => {
    const owner = newOwner.trim();
    if (!owner) return;
    setCreating(true);
    try {
      const { instance } = await instancesApi.resolveOrCreate(agentId, {
        namespaceId: tenant.namespaceId,
        ownerId: owner,
      });
      setInstances((prev) => [...prev.filter((i) => i.id !== instance.id), instance]);
      onChange({ ...tenant, resourceId: instance.id });
      setShowNew(false);
      setNewOwner("");
      setRawMode(false);
    } catch (err) {
      toast(`Failed to create instance: ${err instanceof Error ? err.message : String(err)}`, {
        variant: "error",
      });
    } finally {
      setCreating(false);
    }
  };

  return (
    <div class="card bg-base-200 px-3 py-2 flex flex-row gap-3 items-center text-xs flex-wrap">
      <span class="text-base-content/60">Tenant scope</span>
      <span class="flex items-center gap-1">
        <span class="text-base-content/60">namespace</span>
        <span class="badge badge-sm badge-ghost font-mono">{tenant.namespaceId}</span>
        <span class="text-base-content/30 text-[10px]">(sidebar)</span>
      </span>

      {rawMode ? (
        <label class="flex items-center gap-1">
          <span class="text-base-content/60">resourceId</span>
          <input
            class="input input-bordered input-xs font-mono w-36"
            value={tenant.resourceId}
            onInput={(e) =>
              onChange({
                ...tenant,
                resourceId: (e.target as HTMLInputElement).value,
              })
            }
          />
          <button
            class="btn btn-xs btn-ghost text-base-content/40"
            onClick={() => setRawMode(false)}
          >
            instances ↗
          </button>
        </label>
      ) : (
        <div class="flex items-center gap-1 flex-wrap">
          <span class="text-base-content/60">identity</span>
          <select
            class="select select-bordered select-xs font-mono max-w-[180px]"
            value={tenant.resourceId}
            onChange={(e) => {
              const val = (e.target as HTMLSelectElement).value;
              if (val === "__new__") {
                setShowNew(true);
                return;
              }
              onChange({ ...tenant, resourceId: val });
            }}
          >
            {instances.map((i) => (
              <option key={i.id} value={i.id}>
                {i.displayName ?? i.ownerId}
              </option>
            ))}
            {instances.length === 0 && (
              <option value={tenant.resourceId} disabled>
                {tenant.resourceId || "(no instances yet)"}
              </option>
            )}
            <option value="__new__">+ New instance…</option>
          </select>
          {selectedInstance && (
            <span class="font-mono text-[10px] text-base-content/30 truncate max-w-[160px]">
              {selectedInstance.id}
            </span>
          )}
          <button
            class="btn btn-xs btn-ghost text-base-content/40"
            onClick={() => setRawMode(true)}
          >
            raw ↗
          </button>
        </div>
      )}

      {showNew && (
        <div class="flex items-center gap-1">
          <input
            class="input input-bordered input-xs font-mono w-28"
            placeholder="owner id"
            value={newOwner}
            // eslint-disable-next-line jsx-a11y/no-autofocus
            autoFocus
            onInput={(e) => setNewOwner((e.target as HTMLInputElement).value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") void createInstance();
              if (e.key === "Escape") {
                setShowNew(false);
                setNewOwner("");
              }
            }}
          />
          <button
            class="btn btn-xs btn-primary"
            disabled={creating || !newOwner.trim()}
            onClick={createInstance}
          >
            {creating ? "…" : "Create"}
          </button>
          <button
            class="btn btn-xs btn-ghost"
            onClick={() => {
              setShowNew(false);
              setNewOwner("");
            }}
          >
            ✕
          </button>
        </div>
      )}
    </div>
  );
}

function ThreadSidebar({
  agentId,
  tenant,
  threads,
  activeThread,
  onSelect,
  onNew,
  onRenamed,
}: {
  agentId: string;
  tenant: Tenant;
  threads: ThreadSummary[];
  activeThread: string | null;
  onSelect: (id: string) => void;
  onNew: (id: string) => void;
  onRenamed: () => void;
}) {
  const [newId, setNewId] = useState("");
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState("");

  const startNew = () => {
    const trimmed = newId.trim();
    const id = trimmed || `chat-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}`;
    setNewId("");
    onNew(id);
  };

  const beginRename = (t: ThreadSummary) => {
    setRenamingId(t.id);
    const current = t.title ?? "";
    setRenameDraft(current);
  };

  const commitRename = async (t: ThreadSummary) => {
    const next = renameDraft.trim();
    setRenamingId(null);
    const current = t.title ?? "";
    if (next === current) return;
    try {
      await api.renameAgentThread(agentId, t.id, {
        namespaceId: tenant.namespaceId,
        resourceId: tenant.resourceId || undefined,
        title: next || null,
      });
      onRenamed();
    } catch (err) {
      toast(`Rename failed: ${err instanceof Error ? err.message : String(err)}`, {
        variant: "error",
      });
    }
  };

  return (
    <aside class="card bg-base-100 shadow overflow-hidden flex flex-col">
      <div class="px-3 py-2 border-b border-base-content/10 flex items-center justify-between">
        <span class="font-semibold text-sm">Threads</span>
        <span class="text-xs text-base-content/50 font-mono">{threads.length}</span>
      </div>
      <div class="px-3 py-2 border-b border-base-content/10 flex gap-1">
        <input
          class="input input-bordered input-xs flex-1 font-mono"
          placeholder="thread id (auto if blank)"
          value={newId}
          onInput={(e) => setNewId((e.target as HTMLInputElement).value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") startNew();
          }}
        />
        <button class="btn btn-xs btn-primary" onClick={startNew}>
          + New
        </button>
      </div>
      <ul class="menu menu-sm flex-1 overflow-y-auto p-1">
        {threads.length === 0 && (
          <li class="px-3 py-4 text-xs text-base-content/40 text-center">
            No threads for {tenant.namespaceId}/{tenant.resourceId}.
          </li>
        )}
        {threads.map((t) => {
          const title = t.title ?? "";
          const isRenaming = renamingId === t.id;
          return (
            <li>
              <div
                class={`flex flex-col items-start gap-0 px-2 py-1 rounded cursor-pointer hover:bg-base-200 ${
                  activeThread === t.id ? "bg-base-200" : ""
                }`}
                onClick={() => !isRenaming && onSelect(t.id)}
              >
                {isRenaming ? (
                  // Inline rename: enter to commit, escape to cancel,
                  // blur acts as commit too so click-away saves the edit.
                  <input
                    class="input input-bordered input-xs w-full"
                    value={renameDraft}
                    autoFocus
                    onClick={(e) => e.stopPropagation()}
                    onInput={(e) => setRenameDraft((e.target as HTMLInputElement).value)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") void commitRename(t);
                      if (e.key === "Escape") setRenamingId(null);
                    }}
                    onBlur={() => void commitRename(t)}
                    placeholder="thread title"
                  />
                ) : (
                  <div class="flex items-center gap-1 w-full">
                    <span
                      class={`text-xs truncate flex-1 ${title ? "" : "font-mono text-base-content/70"}`}
                      title={t.id}
                    >
                      {title || t.id}
                    </span>
                    <button
                      class="btn btn-square btn-ghost btn-xs opacity-0 group-hover:opacity-100"
                      style={{ opacity: 0.6 }}
                      onClick={(e) => {
                        e.stopPropagation();
                        beginRename(t);
                      }}
                      title="Rename"
                      aria-label="Rename"
                    >
                      <svg
                        xmlns="http://www.w3.org/2000/svg"
                        width="11"
                        height="11"
                        viewBox="0 0 24 24"
                        fill="none"
                        stroke="currentColor"
                        stroke-width="2"
                        stroke-linecap="round"
                        stroke-linejoin="round"
                      >
                        <path d="M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7" />
                        <path d="M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z" />
                      </svg>
                    </button>
                  </div>
                )}
                {!isRenaming && (
                  <span class="text-[10px] text-base-content/50">
                    {title ? <span class="font-mono mr-1">{t.id}</span> : null}
                    {t.messageCount} msg · {formatRelative(new Date(t.lastActiveAt).toISOString())}
                  </span>
                )}
              </div>
            </li>
          );
        })}
      </ul>
      <div class="px-3 py-1 border-t border-base-content/10 text-[10px] text-base-content/40 font-mono truncate">
        agent: {agentId}
      </div>
    </aside>
  );
}

interface PendingAssistant {
  text: string;
  done: boolean;
  guardrails?: Array<GuardrailStatus>;
  error?: string;
  usage?: {
    inputTokens: number;
    outputTokens: number;
    cacheReadTokens?: number;
    cacheWriteTokens?: number;
  };
}

export function ChatPane({
  agentId,
  threadId,
  tenant,
  onTurnComplete,
  onInspect,
  onTrace,
  onArchived,
}: {
  agentId: string;
  threadId: string;
  tenant: Tenant;
  onTurnComplete: () => void;
  onInspect: () => void;
  /** Optional — when absent, the Trace button is hidden (e.g. draft-test modal). */
  onTrace?: () => void;
  onArchived: () => void;
}) {
  const {
    data: messagesResp,
    loading,
    error,
    refresh: refreshMessages,
  } = useFetch<{ threadId: string; messages: Message[] } | { messages: Message[] }>(
    () =>
      api
        .listAgentThreadMessages(agentId, threadId, tenant)
        // 404 is expected for brand-new threads — treat as empty.
        .catch(() => ({ threadId, messages: [] as Message[] })),
    [agentId, threadId, tenant.namespaceId, tenant.resourceId],
  );

  const messages = (messagesResp?.messages ?? []) as Message[];
  const [draft, setDraft] = useState("");
  // Images / files attached to the next message.
  const [attachments, setAttachments] = useState<MediaPart[]>([]);
  // An attachment upload is in flight; Send waits for it.
  const [uploading, setUploading] = useState(false);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const [pending, setPending] = useState<PendingAssistant | null>(null);
  // Keep the last completed turn's policy decisions visible after its
  // transient streaming bubble is replaced by persisted messages.
  const [recentGuardrails, setRecentGuardrails] = useState<GuardrailStatus[]>([]);
  // Optimistic user-message bubble — rendered the moment the user hits
  // Send, BEFORE the gateway has persisted it. Cleared as soon as the
  // refreshed history shows the same content as the last user message
  // (see useEffect below). This makes the UI feel responsive even
  // though the SSE round-trip takes a beat.
  const [pendingUser, setPendingUser] = useState<MessageContent | null>(null);
  // Inline approval state — set when the agent suspended on a tool call
  // that requires approval. The banner renders right inside the chat
  // scroll area; resolving it (Approve / Reject) re-opens the SSE
  // stream against the resume endpoint and the new deltas splice into
  // the same `pending` bubble.
  const [pendingApproval, setPendingApproval] = useState<{
    toolCallId: string;
    toolName: string;
  } | null>(null);
  // A turn suspended on an approval outlives this page: on open (and
  // reopen), ask the pending-approval index so the banner comes back.
  useEffect(() => {
    let cancelled = false;
    api
      .listAgentThreadApprovals(agentId, threadId, tenant)
      .then(({ approvals }) => {
        const first = approvals[0];
        if (cancelled || !first) return;
        setPendingApproval({
          toolCallId: first.toolCallId,
          toolName: first.toolName,
        });
      })
      // A brand-new thread answers 404 — nothing pending.
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, [agentId, threadId, tenant.namespaceId, tenant.resourceId]);
  // Drawer for the per-thread schedule list. Lives at the ChatPane
  // level so the Schedules button in the header can flip it.
  const [schedulesOpen, setSchedulesOpen] = useState(false);
  const abortRef = useRef<{ abort: () => void } | null>(null);
  const streamedDeltasRef = useRef<Array<{ seq: number; text: string }>>([]);
  const scrollRef = useRef<HTMLDivElement>(null);
  // Keep refs so the background poll interval can read the latest values
  // without needing to restart the interval on every render.
  const pendingRef = useRef(pending);
  pendingRef.current = pending;
  const refreshRef = useRef(refreshMessages);
  refreshRef.current = refreshMessages;

  // Background poll — picks up messages written by scheduled ticks while
  // no user-initiated stream is open. Skips when a stream is already
  // active so a concurrent tick can't inject messages into the middle
  // of a live streaming turn.
  useEffect(() => {
    const id = setInterval(() => {
      if (!pendingRef.current) refreshRef.current();
    }, 5_000);
    return () => clearInterval(id);
  }, []);

  // Drop the optimistic user bubble once the persisted history contains
  // the same text — keeps a brief render window where both would show
  // and produce a duplicate.
  useEffect(() => {
    if (!pendingUser) return;
    for (let i = messages.length - 1; i >= 0; i--) {
      const m = messages[i];
      if (m?.role !== "user") continue;
      if (describeContent(m.content) === describeContent(pendingUser)) setPendingUser(null);
      return;
    }
  }, [messages, pendingUser]);

  // Auto-scroll to the latest message — on initial load (when `loading`
  // flips false), on every new persisted message, on the optimistic user
  // bubble, and as the assistant response streams in. Deferred one frame
  // so message content (markdown, code blocks) has laid out before we
  // read `scrollHeight` — measuring synchronously lands the scroll short
  // of the true bottom.
  useEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const frame = requestAnimationFrame(() => {
      el.scrollTop = el.scrollHeight;
    });
    return () => cancelAnimationFrame(frame);
  }, [loading, messages.length, pending?.text, pending?.done, pendingUser]);

  /** Shared SSE handlers — used by both the user-task and resume streams. */
  const streamHandlers = (): Parameters<typeof api.streamAgentThread>[3] => ({
    onDelta: (delta, seq) => {
      streamedDeltasRef.current.push({
        seq: seq ?? Number.NEGATIVE_INFINITY,
        text: delta,
      });
      setPending((p) => (p ? { ...p, text: p.text + delta } : p));
    },
    onReset: ({ fromSeq }) => {
      streamedDeltasRef.current = streamedDeltasRef.current.filter((delta) => delta.seq < fromSeq);
      const text = streamedDeltasRef.current.map((delta) => delta.text).join("");
      setPending((p) => (p ? { ...p, text } : p));
    },
    onGuardrailChecked: (status) => {
      setRecentGuardrails((current) => appendGuardrailStatus(current, status));
      setPending((p) =>
        p ? { ...p, guardrails: appendGuardrailStatus(p.guardrails ?? [], status) } : p,
      );
    },
    onApprovalRequested: (info) => {
      setPendingApproval(info);
      // Mark the assistant bubble as "done" so the typing indicator
      // stops and the banner takes the action focus.
      setPending((p) => (p ? { ...p, done: true } : p));
    },
    onSuspended: () => {
      // Suspension confirmation — banner already rendered from the
      // earlier `approval-requested` event, so nothing extra to do.
    },
    onFinish: (info) => {
      setPending((p) => (p ? { ...p, done: true, usage: info.usage } : p));
      setPendingApproval(null);
    },
    onError: (msg) => {
      setPending((p) => (p ? { ...p, error: msg, done: true } : p));
      toast(`Stream error: ${msg}`, { variant: "error" });
    },
  });

  const attach = async (files: FileList | null) => {
    if (!files || files.length === 0) return;
    const picked = [...files];
    // Checked before uploading, so an oversized pick stores nothing.
    const pickedBytes = picked.reduce((sum, file) => sum + file.size, 0);
    if (attachmentBytes(attachments) + pickedBytes > MAX_ATTACHMENT_BYTES) {
      toast(`Attachments are limited to ${MAX_ATTACHMENT_BYTES / 1_048_576} MiB per message`, {
        variant: "error",
      });
      return;
    }
    setUploading(true);
    try {
      // Uploaded to the tenant namespace's blob store; the message then
      // carries refs, not bytes.
      const added = await Promise.all(
        picked.map((file) => uploadAttachment({ file, namespaceId: tenant.namespaceId })),
      );
      setAttachments((current) => [...current, ...added]);
    } catch (err) {
      toast(`Attach failed: ${err instanceof Error ? err.message : String(err)}`, {
        variant: "error",
      });
    } finally {
      setUploading(false);
    }
  };

  const send = () => {
    const text = draft.trim();
    if ((!text && attachments.length === 0) || pending || uploading) return;
    // Plain text stays a string; with attachments the task is parts.
    const task: MessageContent =
      attachments.length === 0 ? text : [...(text ? [textPart(text)] : []), ...attachments];
    setDraft("");
    setAttachments([]);
    setRecentGuardrails([]);
    streamedDeltasRef.current = [];
    setPendingUser(task);
    setPending({ text: "", done: false });

    const stream = api.streamAgentThread(
      agentId,
      threadId,
      { task, namespaceId: tenant.namespaceId, resourceId: tenant.resourceId },
      streamHandlers(),
    );
    abortRef.current = stream;
    stream.done.then(() => {
      refreshMessages();
      onTurnComplete();
      // Clear pending after the persisted history catches up. The
      // useEffect above will drop pendingUser independently once the
      // refresh's data lands. Don't clear pending while an approval
      // banner is up — the resume stream will reuse it.
      setTimeout(() => {
        setPending((p) => (pendingApproval ? p : null));
      }, 250);
    });
  };

  const decideApproval = (approved: boolean) => {
    if (!pendingApproval) return;
    const { toolCallId } = pendingApproval;
    setPendingApproval(null);
    // Reuse the pending bubble — the resume stream will append more
    // deltas from where it left off (typically the assistant follow-up
    // message after the tool result).
    setPending((p) => (p ? { ...p, done: false } : { text: "", done: false }));

    const stream = api.streamThreadApproval(
      agentId,
      threadId,
      {
        toolCallId,
        approved,
        namespaceId: tenant.namespaceId,
        resourceId: tenant.resourceId,
      },
      streamHandlers(),
    );
    abortRef.current = stream;
    stream.done.then(() => {
      refreshMessages();
      onTurnComplete();
      setTimeout(() => {
        setPending((p) => (pendingApproval ? p : null));
      }, 250);
    });
  };

  const cancel = () => {
    // Closing the stream only detaches; the cancel route stops the turn.
    abortRef.current?.abort();
    abortRef.current = null;
    if (pending && !pending.done) {
      api
        .cancelAgentThreadTurn(agentId, threadId, {
          namespaceId: tenant.namespaceId,
          resourceId: tenant.resourceId || undefined,
        })
        .then(() => refreshMessages())
        .catch((err: unknown) =>
          toast(`Cancel failed: ${err instanceof Error ? err.message : String(err)}`, {
            variant: "error",
          }),
        );
    }
    setPending(null);
    setPendingUser(null);
    setPendingApproval(null);
  };

  const archiveThread = async () => {
    try {
      await api.archiveAgentThread(agentId, threadId, {
        namespaceId: tenant.namespaceId,
        resourceId: tenant.resourceId || undefined,
        archivedAt: Date.now(),
      });
      onArchived();
    } catch (err) {
      toast(`Archive failed: ${err instanceof Error ? err.message : String(err)}`, {
        variant: "error",
      });
    }
  };

  return (
    // Fade + slight upward slide on every (agent / thread / tenant) swap.
    // The component is keyed on those upstream so React fully remounts on
    // switch — applying `anim-thread-swap` here means each remount replays
    // the animation. Without it, the new pane snaps in instantly which
    // feels jarring when scrolling through threads.
    <section class="card bg-base-100 shadow flex flex-col min-h-0 anim-thread-swap">
      <div class="px-3 py-2 border-b border-base-content/10 flex items-center justify-between gap-2">
        <span class="font-mono text-sm truncate" title={threadId}>
          {threadId}
        </span>
        <div class="flex items-center gap-1 shrink-0">
          <ThreadBudgetBadge
            agentId={agentId}
            threadId={threadId}
            tenant={tenant}
            refreshKey={messages.length}
          />
          {/* Inspection lenses — both are per-thread, complementary views. */}
          {onTrace && (
            <button
              class="btn btn-xs btn-ghost"
              onClick={onTrace}
              title="Show this thread's execution as a turn-tree (tool calls, results, failures)"
            >
              Trace
            </button>
          )}
          <button
            class="btn btn-xs btn-ghost"
            onClick={onInspect}
            title="Inspect resolved prompt, namespace/resource/thread cascade, working memory, facts, episodes — what the agent saw"
          >
            ⌬ Context
          </button>
          <span class="border-l border-base-content/20 h-4 mx-1" aria-hidden />
          {/* Thread actions. */}
          <button
            class="btn btn-xs btn-ghost"
            onClick={() => setSchedulesOpen(true)}
            title="Schedules created by this thread — view + cancel cron / interval triggers the agent set up"
          >
            ⏱ Schedules
          </button>
          <button class="btn btn-xs btn-ghost" onClick={() => refreshMessages()} title="Refresh">
            ↻
          </button>
          <button
            class="btn btn-xs btn-ghost text-base-content/50 hover:text-error"
            onClick={archiveThread}
            title="Archive this thread — hides it from the sidebar"
          >
            Archive
          </button>
        </div>
      </div>

      <div
        ref={scrollRef}
        class="flex-1 overflow-y-auto px-4 py-3 space-y-3 min-h-[40vh] max-h-[calc(100vh-200px)]"
      >
        {loading && messages.length === 0 && (
          <div class="space-y-2">
            <Skeleton w="w-3/4" h="h-4" />
            <Skeleton w="w-2/3" h="h-4" />
            <Skeleton w="w-1/2" h="h-4" />
          </div>
        )}
        {error && <div class="alert alert-error text-xs">{error.message}</div>}
        {!loading && messages.length === 0 && !pending && (
          <div class="text-center text-base-content/40 text-sm py-8">
            No messages yet — say hi to start the thread.
          </div>
        )}

        {renderConversation(messages)}

        {/* Optimistic echo of the user's most recent send — appears
            instantly so the UI feels responsive while the gateway
            persists the message and starts the LLM. Removed by the
            useEffect above as soon as the same content shows up in
            the refreshed persisted history. */}
        {pendingUser && <UserBubble content={pendingUser} />}

        {pending && (
          <PendingBubble
            text={pending.text}
            done={pending.done}
            error={pending.error}
            usage={pending.usage}
            guardrails={pending.guardrails}
          />
        )}

        {!pending && recentGuardrails.length > 0 && (
          <div class="chat chat-start">
            {recentGuardrails.map((status, index) => (
              <GuardrailStatusRow
                key={`${status.guardrailId}-${status.stage}-${index}`}
                status={status}
              />
            ))}
          </div>
        )}

        {pendingApproval && (
          <InlineApprovalBanner
            toolName={pendingApproval.toolName}
            onApprove={() => decideApproval(true)}
            onReject={() => decideApproval(false)}
          />
        )}
      </div>

      <AttachmentList
        parts={attachments}
        onRemove={(index) => setAttachments(attachments.filter((_, i) => i !== index))}
      />
      <div class="border-t border-base-content/10 px-3 py-2 flex gap-2">
        <input
          ref={fileInputRef}
          type="file"
          accept={ATTACHMENT_ACCEPT}
          multiple
          class="hidden"
          onChange={(e) => {
            const input = e.target as HTMLInputElement;
            void attach(input.files).finally(() => {
              input.value = "";
            });
          }}
        />
        <button
          class="btn btn-sm btn-ghost"
          onClick={() => fileInputRef.current?.click()}
          disabled={!!pending || uploading}
          title="Attach images or PDFs to the next message"
        >
          {uploading ? "Uploading…" : "Attach"}
        </button>
        <textarea
          class="textarea textarea-bordered textarea-sm flex-1 resize-none"
          rows={2}
          placeholder="Type a message…"
          value={draft}
          disabled={!!pending}
          onInput={(e) => setDraft((e.target as HTMLTextAreaElement).value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) {
              e.preventDefault();
              send();
            }
          }}
        />
        {pending ? (
          <button class="btn btn-sm btn-ghost text-error" onClick={cancel}>
            Cancel
          </button>
        ) : (
          <button
            class="btn btn-sm btn-primary"
            onClick={send}
            disabled={uploading || (!draft.trim() && attachments.length === 0)}
          >
            Send
          </button>
        )}
      </div>
      {schedulesOpen && (
        <ThreadSchedulesDrawer
          threadId={threadId}
          tenant={tenant}
          onClose={() => setSchedulesOpen(false)}
        />
      )}
    </section>
  );
}

// Walks the persisted message history and emits a flat list of bubbles +
// inline tool events. Mirrors the Claude.ai / OpenAI pattern: pure tool-
// call assistant messages don't get a chat bubble — they render as a
// compact "Used X tool" pill paired with the matching tool-result message,
// expandable on click. Assistant messages that DO carry text still render
// as a normal bubble; their tool calls (if any) follow as inline events.
function renderConversation(messages: ReadonlyArray<Message>): preact.JSX.Element[] {
  // Index tool results by toolCallId so we can fold each one into its
  // matching call instead of leaking a bare "tool result …" row.
  const resultsByCallId = new Map<string, string>();
  for (const m of messages) {
    if (m.role === "tool") resultsByCallId.set(m.toolCallId, m.content);
  }

  const out: preact.JSX.Element[] = [];
  for (let i = 0; i < messages.length; i++) {
    const m = messages[i]!;
    if (m.role === "system" || m.role === "tool") continue;
    if (m.role === "user") {
      const src = (m.metadata?.source ?? null) as {
        kind: string;
        [k: string]: unknown;
      } | null;
      if (src && src.kind !== "user") {
        // Strip the `[Scheduled trigger …]` / `[Webhook event …]` prefix that
        // frameTask prepended — the metadata carries the structured info.
        const content = describeContent(m.content).replace(/^\[[^\]]+\]\s*/, "");
        out.push(<TriggerEvent key={`u-${i}`} content={content} source={src} />);
      } else {
        out.push(<UserBubble key={`u-${i}`} content={m.content} />);
      }
      continue;
    }
    // assistant
    const text = (m.content ?? "").trim();
    const toolCalls = m.toolCalls ?? [];
    if (text) {
      out.push(<AssistantBubble key={`a-${i}`} text={text} />);
    }
    for (let j = 0; j < toolCalls.length; j++) {
      const call = toolCalls[j]!;
      out.push(
        <ToolEvent
          key={`t-${i}-${j}`}
          name={call.name}
          input={call.input}
          result={resultsByCallId.get(call.id)}
        />,
      );
    }
  }
  return out;
}

function UserBubble({ content }: { content: MessageContent }) {
  return (
    <div class="chat chat-end">
      <div class="chat-header text-xs text-base-content/50">you</div>
      <div class="chat-bubble chat-bubble-primary whitespace-pre-wrap break-words">
        <MessageContentView content={content} />
      </div>
    </div>
  );
}

function TriggerEvent({
  content,
  source,
}: {
  content: string;
  source: { kind: string; [k: string]: unknown };
}) {
  const label =
    source.kind === "scheduled"
      ? "Scheduled trigger"
      : source.kind === "webhook"
        ? `Webhook${source.origin ? ` · ${source.origin}` : ""}`
        : source.kind === "agent"
          ? `Agent · ${source.callerAgentId}`
          : "System trigger";

  const ts =
    typeof source.firedAt === "string"
      ? source.firedAt
      : typeof source.receivedAt === "string"
        ? source.receivedAt
        : null;

  return (
    <div class="flex justify-center my-2">
      <div class="flex flex-col items-center gap-1 w-full max-w-xl">
        <div class="flex items-center gap-1.5 text-xs text-base-content/50 bg-base-200 px-3 py-1 rounded-full border border-base-content/10">
          <svg
            xmlns="http://www.w3.org/2000/svg"
            width="11"
            height="11"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            stroke-width="2"
            stroke-linecap="round"
            stroke-linejoin="round"
          >
            <circle cx="12" cy="12" r="10" />
            <polyline points="12 6 12 12 16 14" />
          </svg>
          <span class="font-medium">{label}</span>
          {ts && <span class="opacity-60">· {new Date(ts).toLocaleString()}</span>}
        </div>
        {content && (
          <div class="bg-base-200/60 border border-base-content/10 rounded-lg px-3 py-2 text-sm text-base-content/80 whitespace-pre-wrap break-words w-full">
            {content}
          </div>
        )}
      </div>
    </div>
  );
}

function AssistantBubble({ text }: { text: string }) {
  return (
    <div class="chat chat-start">
      <div class="chat-header text-xs text-base-content/50">assistant</div>
      <div class="chat-bubble break-words">
        <Markdown text={text} />
      </div>
    </div>
  );
}

function ToolEvent({
  name,
  input,
  result,
}: {
  name: string;
  input: unknown;
  result: string | undefined;
}) {
  const [open, setOpen] = useState(false);
  const summary = compactInput(input);
  const status = result === undefined ? "running" : "done";
  return (
    <details
      class="bg-base-200/60 border border-base-content/10 rounded-md text-xs"
      open={open}
      onToggle={(e) => setOpen((e.target as HTMLDetailsElement).open)}
    >
      <summary class="cursor-pointer select-none px-3 py-1.5 list-none flex items-center gap-2">
        <span
          class={`inline-block w-1.5 h-1.5 rounded-full ${
            status === "running" ? "bg-warning animate-pulse" : "bg-success"
          }`}
        />
        <span class="text-base-content/60">Used</span>
        <span class="font-mono text-base-content/80">{name}</span>
        {summary && (
          <span class="text-base-content/40 font-mono truncate max-w-[40ch]">{summary}</span>
        )}
        <span class="ml-auto text-base-content/40">{open ? "−" : "+"}</span>
      </summary>
      <div class="border-t border-base-content/10 px-3 py-2 space-y-2">
        <div>
          <div class="text-[10px] uppercase tracking-wider text-base-content/40 mb-1">Input</div>
          <pre class="bg-base-300/60 rounded p-2 text-[11px] font-mono whitespace-pre-wrap break-words">
            {formatJson(input)}
          </pre>
        </div>
        <div>
          <div class="text-[10px] uppercase tracking-wider text-base-content/40 mb-1">Output</div>
          <pre class="bg-base-300/60 rounded p-2 text-[11px] font-mono whitespace-pre-wrap break-words">
            {result === undefined ? <em class="opacity-60">(running…)</em> : formatJson(result)}
          </pre>
        </div>
      </div>
    </details>
  );
}

function compactInput(input: unknown): string {
  try {
    const json = JSON.stringify(input);
    if (!json) return "";
    return json.length > 60 ? `${json.slice(0, 57)}…` : json;
  } catch {
    return "";
  }
}

function formatJson(value: unknown): string {
  if (typeof value === "string") {
    // Tool results arrive as strings — try to pretty-print JSON, fall back
    // to the raw string when it isn't structured.
    try {
      return JSON.stringify(JSON.parse(value), null, 2);
    } catch {
      return value;
    }
  }
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

/**
 * Thread-scoped schedule list — modal drawer triggered from the ⏱
 * Schedules button in the chat header. Lists every durable schedule
 * the agent created in this thread and lets the user cancel any of
 * them. Filtered client-side from the namespace-wide schedules list:
 * `metadata.threadId === threadId` AND `metadata.agentTrigger === true`.
 */
function ThreadSchedulesDrawer({
  threadId,
  tenant,
  onClose,
}: {
  threadId: string;
  tenant: Tenant;
  onClose: () => void;
}) {
  // Show cancelled (disabled) schedules alongside active ones. Default
  // off so the common case shows just the live ones; flipping the
  // toggle widens the fetch to include `enabled: false` rows so the
  // user can review or restore prior cancels.
  const [showCancelled, setShowCancelled] = useState(false);

  // Server-side metadata containment filter — pushed to storage so we
  // don't fetch the full namespace just to discard everything except
  // this thread's agent schedules. Same predicate the dispatch helper
  // uses (`agentTrigger` + `threadId`), translated to a JSON-path query
  // on backends with native support. `enabled` filter omitted when the
  // user wants to see cancelled rows too.
  const { data, loading, error, refresh } = useFetch(
    () =>
      api.listSchedules({
        namespace: tenant.namespaceId,
        ...(!showCancelled && { enabled: true }),
        metadata: { agentTrigger: true, threadId },
      }),
    [tenant.namespaceId, threadId, showCancelled],
    15_000,
  );

  const schedules = data?.schedules ?? [];

  // Soft cancel — flip `enabled` to false. The schedule persists so
  // the user can review history or restore it from the same drawer.
  // Hard delete via `api.deleteSchedule` would erase the row and
  // there'd be nothing to put behind a "show cancelled" filter.
  const cancel = async (id: string) => {
    try {
      await api.patchSchedule(id, { enabled: false });
      toast(`Cancelled schedule ${id}`);
      refresh();
    } catch (e) {
      toast(`Failed to cancel: ${(e as Error).message}`, { variant: "error" });
    }
  };
  const restore = async (id: string) => {
    try {
      await api.patchSchedule(id, { enabled: true });
      toast(`Restored schedule ${id}`);
      refresh();
    } catch (e) {
      toast(`Failed to restore: ${(e as Error).message}`, { variant: "error" });
    }
  };

  return (
    <div class="modal modal-open" onClick={onClose}>
      <div class="modal-box max-w-2xl" onClick={(e) => e.stopPropagation()}>
        <div class="flex items-center justify-between mb-3">
          <h3 class="font-semibold text-base">Schedules in this thread</h3>
          <button class="btn btn-xs btn-ghost" onClick={onClose} aria-label="Close">
            ✕
          </button>
        </div>
        <p class="text-xs text-base-content/50 mb-3">
          Cron / interval / RRULE triggers the agent created in{" "}
          <span class="font-mono">{threadId}</span>. Each fire re-invokes the agent in this thread
          with the saved task.
        </p>

        <label class="flex items-center gap-2 text-xs text-base-content/70 mb-3 cursor-pointer w-fit">
          <input
            type="checkbox"
            class="checkbox checkbox-xs"
            checked={showCancelled}
            onChange={(e) => setShowCancelled((e.target as HTMLInputElement).checked)}
          />
          Show cancelled
        </label>

        {error && <div class="alert alert-error text-xs mb-3">{error.message}</div>}
        {loading && !data && (
          <div class="space-y-2">
            <Skeleton w="w-3/4" h="h-4" />
            <Skeleton w="w-1/2" h="h-4" />
          </div>
        )}

        {!loading && schedules.length === 0 && (
          <div class="text-sm text-base-content/50 py-6 text-center">
            {showCancelled
              ? "No schedules in this thread."
              : 'No active schedules. Ask the agent to schedule something — e.g. "Every Monday at 9am summarise active runs".'}
          </div>
        )}

        {schedules.length > 0 && (
          <ul class="divide-y divide-base-content/10">
            {schedules.map((s) => (
              <li
                key={s.id}
                class={`py-2 flex items-start justify-between gap-3 ${
                  s.enabled ? "" : "opacity-60"
                }`}
              >
                <div class="min-w-0 flex-1">
                  <div class="flex items-center gap-2">
                    <div class="text-sm font-medium truncate" title={s.name ?? s.id}>
                      {s.name ?? s.id}
                    </div>
                    {!s.enabled && <span class="badge badge-xs badge-ghost">cancelled</span>}
                  </div>
                  <div class="text-xs text-base-content/60 break-words">
                    {(s.metadata?.["task"] as string) ?? "—"}
                  </div>
                  <div class="text-[11px] text-base-content/40 font-mono mt-1">
                    {scheduleTriggerSummary(s)} ·{" "}
                    {s.enabled
                      ? s.nextRunAt
                        ? `next ${formatRelative(s.nextRunAt)}`
                        : "no next run"
                      : "not firing"}{" "}
                    · id: {s.id}
                  </div>
                </div>
                {s.enabled ? (
                  <button
                    class="btn btn-xs btn-ghost text-error shrink-0"
                    onClick={() => cancel(s.id)}
                  >
                    Cancel
                  </button>
                ) : (
                  <button class="btn btn-xs btn-ghost shrink-0" onClick={() => restore(s.id)}>
                    Restore
                  </button>
                )}
              </li>
            ))}
          </ul>
        )}
      </div>
      <div class="modal-backdrop" onClick={onClose} />
    </div>
  );
}

function scheduleTriggerSummary(s: { cron?: string; intervalMs?: number; rrule?: string }): string {
  if (s.cron) return `cron ${s.cron}`;
  if (s.rrule) return `rrule ${s.rrule}`;
  if (s.intervalMs !== undefined) return `every ${(s.intervalMs / 1000).toLocaleString()}s`;
  return "no trigger";
}

/**
 * Inline approval banner — renders right inside the chat scroll area
 * when the agent suspends on a tool call that requires approval. The
 * user resolves it by clicking Approve / Reject; the chat panel POSTs
 * to the resume endpoint and the resumed turn's deltas splice into
 * the same conversation.
 */
function InlineApprovalBanner({
  toolName,
  onApprove,
  onReject,
}: {
  toolName: string;
  onApprove: () => void;
  onReject: () => void;
}) {
  return (
    <div class="alert border border-warning/40 bg-warning/10 text-sm flex items-center gap-3">
      <span class="text-warning text-base">⚠</span>
      <div class="flex-1">
        <div>
          The agent wants to call <span class="font-mono text-xs">{toolName}</span>. Approve to
          continue.
        </div>
      </div>
      <div class="flex gap-1 shrink-0">
        <button class="btn btn-xs btn-ghost" onClick={onReject}>
          Reject
        </button>
        <button class="btn btn-xs btn-primary" onClick={onApprove}>
          Approve
        </button>
      </div>
    </div>
  );
}

function PendingBubble({
  text,
  done,
  error,
  usage,
  guardrails,
}: {
  text: string;
  done: boolean;
  error?: string;
  usage?: PendingAssistant["usage"];
  guardrails?: PendingAssistant["guardrails"];
}) {
  return (
    <div class="chat chat-start">
      <div class="chat-header text-xs text-base-content/50">
        assistant {!done && <span class="opacity-60">· streaming…</span>}
      </div>
      <div class="chat-bubble break-words">
        {text ? <Markdown text={text} /> : <span class="opacity-50">…</span>}
        {!done && <span class="ml-1 opacity-50 animate-pulse">▍</span>}
      </div>
      {guardrails?.map((status, index) => (
        <GuardrailStatusRow
          key={`${status.guardrailId}-${status.stage}-${index}`}
          status={status}
        />
      ))}
      {error && <div class="chat-footer text-error text-xs mt-1">{error}</div>}
      {usage && <UsageFooter usage={usage} />}
    </div>
  );
}

function GuardrailStatusRow({ status }: { status: GuardrailStatus }) {
  const tone =
    status.action === "block" || (status.action === "error" && status.errorMode !== "allow")
      ? "text-error border-error/30"
      : status.action === "transform"
        ? "text-warning border-warning/30"
        : "text-base-content/60 border-base-content/20";
  return (
    <div class={`chat-footer mt-1 rounded border px-2 py-1 text-[10px] ${tone}`}>
      <span class="font-mono">{guardrailStatusLabel(status)}</span>
    </div>
  );
}

/**
 * Tokens-and-cache footer rendered under an assistant bubble. The cache
 * fields surface prompt-cache observability — non-zero `cacheRead` means
 * the system + tools prefix from a prior turn was still warm at the
 * provider; non-zero `cacheWrite` means we just stored it for next time.
 */
function UsageFooter({ usage }: { usage: NonNullable<PendingAssistant["usage"]> }) {
  const cacheParts: string[] = [];
  if (usage.cacheReadTokens !== undefined && usage.cacheReadTokens > 0) {
    cacheParts.push(`cache read ${usage.cacheReadTokens.toLocaleString()}`);
  }
  if (usage.cacheWriteTokens !== undefined && usage.cacheWriteTokens > 0) {
    cacheParts.push(`cache write ${usage.cacheWriteTokens.toLocaleString()}`);
  }
  return (
    <div class="chat-footer text-[10px] text-base-content/50 mt-1 font-mono">
      ↘ {usage.inputTokens.toLocaleString()} in · {usage.outputTokens.toLocaleString()} out
      {cacheParts.length > 0 && <span class="text-success">{` · ${cacheParts.join(" · ")}`}</span>}
    </div>
  );
}
