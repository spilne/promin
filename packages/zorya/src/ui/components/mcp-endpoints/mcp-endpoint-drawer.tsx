// ---------------------------------------------------------------------------
// McpEndpointDrawer — create or edit an MCP endpoint: its id, title,
// instructions, what it exposes (shared tools, the endpoint's own tools when
// it is file-defined, registered agents and workflows) with optional
// per-binding name / description overrides and version pins, the tenants
// that may use it, and a Connect panel with the URL and ready-to-paste
// client config. Edit mode also shows what the saved version actually
// exposes and why any binding was left out.
// ---------------------------------------------------------------------------

import type { ComponentChildren } from "preact";
import { useEffect, useMemo, useState } from "preact/hooks";
import { api } from "../../api/client.ts";
import type {
  McpEndpointBinding,
  McpEndpointCatalogTool,
  RegisteredMcpEndpoint,
} from "../../../server/routes/mcp-endpoints.ts";
import {
  bindingKey,
  bindingRef,
  exposedNames,
  formatNamespaces,
  parseList,
  parseNamespaces,
  patchBinding as applyBindingPatch,
  type BindingPatch,
} from "../../lib/mcp-endpoint-form.ts";
import { useFetch } from "../../hooks/use-fetch.ts";
import { useNamespace } from "../../hooks/use-namespace.ts";
import { VersionsPanel } from "../ui/versions-panel.tsx";
import { BenchmarkPanel } from "./mcp-endpoint-benchmark.tsx";

interface Props {
  endpoint: RegisteredMcpEndpoint;
  mode: "create" | "edit";
  /** Who publishes the active version: the `mcp/` folder, host code, or nobody (operator). */
  managedBy: "file" | "code" | null;
  onClose: () => void;
  onSaved: () => void;
}

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const TOOL_NAME_PATTERN = /^[A-Za-z0-9_.-]{1,128}$/;

const SKIP_REASONS: Record<string, string> = {
  not_found: "not registered",
  disabled: "disabled",
  requires_approval: "needs approval (enable “trust client approval”)",
  delegated: "sub-agent tools can't run over MCP",
  capability_missing: "elevated tool; add its capability",
  invalid_name: "not a valid MCP tool name",
  name_taken: "another tool already uses this name",
  unsupported: "this server does not run it",
};

export function McpEndpointDrawer({ endpoint, mode, managedBy, onClose, onSaved }: Props) {
  const isCreate = mode === "create";
  const [endpointId, setEndpointId] = useState(endpoint.id);
  const id = isCreate ? endpointId.trim() : endpoint.id;
  const idValid = ID_PATTERN.test(id);

  const [title, setTitle] = useState(endpoint.title ?? "");
  const [description, setDescription] = useState(endpoint.metadata.description ?? "");
  const [instructions, setInstructions] = useState(endpoint.instructions ?? "");
  const [tags, setTags] = useState(endpoint.metadata.tags.join(", "));
  const [namespaces, setNamespaces] = useState(formatNamespaces(endpoint.namespaces));
  const [capabilities, setCapabilities] = useState(endpoint.capabilities.join(", "));
  const [trustClientApproval, setTrustClientApproval] = useState(endpoint.trustClientApproval);
  const [enabled, setEnabled] = useState(endpoint.enabled);
  const [bindings, setBindings] = useState<McpEndpointBinding[]>([...endpoint.tools]);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reloadKey, setReloadKey] = useState(0);

  const { data: catalog } = useFetch(() => api.mcpEndpointCatalog(), [], 0);
  const { data: exposed } = useFetch(
    () => (isCreate ? Promise.resolve(null) : api.listMcpEndpointTools(endpoint.id)),
    [reloadKey],
    0,
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  const ownTools = catalog?.private[id] ?? [];
  const selected = useMemo(() => new Set(bindings.map(bindingKey)), [bindings]);

  const toggle = (binding: McpEndpointBinding) => {
    const key = bindingKey(binding);
    setBindings((prev) =>
      selected.has(key) ? prev.filter((b) => bindingKey(b) !== key) : [...prev, binding],
    );
  };
  const patchBinding = (key: string, patch: BindingPatch) => {
    setBindings((prev) =>
      prev.map((b) => (bindingKey(b) === key ? applyBindingPatch({ binding: b, patch }) : b)),
    );
  };

  const badNames = bindings.filter(
    (b) => b.name !== undefined && exposedNames(b).some((n) => !TOOL_NAME_PATTERN.test(n)),
  );
  const canSave = (!isCreate || idValid) && badNames.length === 0 && !saving;

  const onSubmit = async (e: Event) => {
    e.preventDefault();
    if (!canSave) return;
    setSaving(true);
    setError(null);
    const content = {
      title: title.trim() || null,
      instructions: instructions.trim() || null,
      tools: bindings,
      capabilities: parseList(capabilities),
      namespaces: parseNamespaces(namespaces),
      trustClientApproval,
      metadata: { description: description.trim() || null, tags: parseList(tags) },
    };
    try {
      if (isCreate) {
        await api.createMcpEndpoint({ id, ...content });
      } else {
        await api.updateMcpEndpoint(endpoint.id, {
          ...content,
          expectedVersion: endpoint.version,
          ...(enabled !== endpoint.enabled && { enabled }),
        });
      }
      onSaved();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      setSaving(false);
    }
  };

  return (
    <>
      <div class="fixed inset-0 bg-black/40 z-30 anim-backdrop-in" onClick={onClose} aria-hidden />
      <aside
        class="fixed top-0 right-0 h-screen w-full max-w-2xl bg-base-100 shadow-2xl z-40 flex flex-col anim-drawer-in"
        role="dialog"
        aria-label={isCreate ? "New MCP endpoint" : "Edit MCP endpoint"}
      >
        <header class="flex items-start justify-between gap-2 p-4 border-b border-base-300">
          <div class="min-w-0">
            <div class="text-xs text-base-content/50 uppercase tracking-wider">
              {isCreate ? "New MCP endpoint" : "Edit MCP endpoint"}
            </div>
            <div class="font-mono text-sm truncate">{id || "—"}</div>
            {managedBy !== null && (
              <div class="text-[10px] text-warning mt-0.5">
                Defined {managedBy === "file" ? "in a file" : "in host code"}. Saving here publishes
                a new version; later {managedBy === "file" ? "file" : "code"} changes wait as drafts
                until promoted.
              </div>
            )}
          </div>
          <button
            class="btn btn-sm btn-ghost"
            onClick={onClose}
            aria-label="Close"
            title="Close (Esc)"
          >
            ✕
          </button>
        </header>

        <form class="flex-1 overflow-y-auto p-4 space-y-4" onSubmit={onSubmit}>
          {isCreate && (
            <Field label="Endpoint id">
              <input
                class="input input-bordered input-sm font-mono"
                placeholder="e.g. billing (letters, digits, - and _)"
                value={endpointId}
                onInput={(e) => setEndpointId((e.target as HTMLInputElement).value)}
                autoFocus
              />
              {id.length > 0 && !idValid && (
                <span class="text-[10px] text-error mt-1">
                  1–64 letters, digits, - or _, starting with a letter or digit.
                </span>
              )}
            </Field>
          )}

          <div class="grid grid-cols-2 gap-3">
            <Field label="Title">
              <input
                class="input input-bordered input-sm"
                placeholder="Shown to MCP clients"
                value={title}
                onInput={(e) => setTitle((e.target as HTMLInputElement).value)}
              />
            </Field>
            <Field label="Description">
              <input
                class="input input-bordered input-sm"
                placeholder="Shown in this dashboard"
                value={description}
                onInput={(e) => setDescription((e.target as HTMLInputElement).value)}
              />
            </Field>
          </div>

          <Field label="Instructions" hint="Sent to the client's model when it connects.">
            <textarea
              class="textarea textarea-bordered text-xs leading-relaxed"
              rows={4}
              placeholder="How and when to use these tools"
              value={instructions}
              onInput={(e) => setInstructions((e.target as HTMLTextAreaElement).value)}
            />
          </Field>

          <section class="space-y-2">
            <div class="text-xs text-base-content/60 uppercase tracking-wider">
              Exposes ({bindings.length})
            </div>
            {ownTools.length > 0 && (
              <PickList
                heading="This endpoint's own tools"
                items={ownTools.map((t) => toolItem({ tool: t, isPrivate: true }))}
                selected={selected}
                onToggle={toggle}
              />
            )}
            <PickList
              heading="Shared tools"
              items={(catalog?.shared ?? []).map((t) => toolItem({ tool: t, isPrivate: false }))}
              selected={selected}
              onToggle={toggle}
            />
            <PickList
              heading="Agents (one tool: send a message, get the reply)"
              items={(catalog?.agents ?? []).map((a) => ({
                binding: { kind: "agent", agent: a.id },
                label: a.id,
                description: a.description ?? "",
                badges: a.enabled ? [] : [{ text: "disabled", tone: "error" }],
              }))}
              selected={selected}
              onToggle={toggle}
              empty="No agents."
            />
            <PickList
              heading="Workflows (two tools: start a run, read a run)"
              items={(catalog?.workflows ?? []).map((w) => ({
                binding: { kind: "workflow", workflow: w.name },
                label: w.name,
                description: "",
                badges: [],
              }))}
              selected={selected}
              onToggle={toggle}
              empty="No workflows."
            />
            {bindings.length > 0 && (
              <div class="space-y-1">
                <div class="text-[10px] text-base-content/50">
                  Exposed as (leave blank to keep the default name and description; agents and
                  workflows run their active version unless pinned)
                </div>
                {bindings.map((b) => {
                  const key = bindingKey(b);
                  const ref = bindingRef(b);
                  const nameBad =
                    b.name !== undefined && exposedNames(b).some((n) => !TOOL_NAME_PATTERN.test(n));
                  return (
                    <div class="grid grid-cols-[10rem_9rem_5rem_1fr] gap-2 items-center" key={key}>
                      <span class="font-mono text-xs truncate" title={key}>
                        {ref}
                        {b.kind === "tool" && b.private && (
                          <span class="badge badge-xs badge-ghost ml-1">own</span>
                        )}
                        {b.kind !== "tool" && (
                          <span class="badge badge-xs badge-info ml-1">{b.kind}</span>
                        )}
                      </span>
                      <input
                        class={`input input-bordered input-xs font-mono ${nameBad ? "input-error" : ""}`}
                        placeholder={ref}
                        title={
                          b.kind === "workflow"
                            ? `Also exposes ${b.name || ref}_status to read a run`
                            : undefined
                        }
                        value={b.name ?? ""}
                        onInput={(e) =>
                          patchBinding(key, { name: (e.target as HTMLInputElement).value })
                        }
                      />
                      {b.kind === "tool" ? (
                        <span />
                      ) : (
                        <input
                          class="input input-bordered input-xs font-mono"
                          placeholder="active"
                          title="Pin a version (blank: the active one)"
                          value={b.version ?? ""}
                          onInput={(e) =>
                            patchBinding(key, { version: (e.target as HTMLInputElement).value })
                          }
                        />
                      )}
                      <input
                        class="input input-bordered input-xs"
                        placeholder="description override"
                        value={b.description ?? ""}
                        onInput={(e) =>
                          patchBinding(key, { description: (e.target as HTMLInputElement).value })
                        }
                      />
                    </div>
                  );
                })}
              </div>
            )}
          </section>

          <div class="grid grid-cols-2 gap-3">
            <Field
              label="Namespaces"
              hint="Use * for every namespace. Leave blank to deny all tenants."
            >
              <input
                class="input input-bordered input-sm font-mono"
                placeholder="none"
                value={namespaces}
                onInput={(e) => setNamespaces((e.target as HTMLInputElement).value)}
              />
            </Field>
            <Field label="Capabilities" hint="Unlock elevated tools, as on a role.">
              <input
                class="input input-bordered input-sm font-mono"
                placeholder="none"
                value={capabilities}
                onInput={(e) => setCapabilities((e.target as HTMLInputElement).value)}
              />
            </Field>
          </div>

          <Field label="Tags">
            <input
              class="input input-bordered input-sm font-mono"
              placeholder="none"
              value={tags}
              onInput={(e) => setTags((e.target as HTMLInputElement).value)}
            />
          </Field>

          <label class="flex items-start gap-2 cursor-pointer">
            <input
              type="checkbox"
              class="checkbox checkbox-sm mt-0.5"
              checked={trustClientApproval}
              onChange={(e) => setTrustClientApproval((e.target as HTMLInputElement).checked)}
            />
            <span class="text-xs">
              Trust the client's approval
              <span class="block text-[10px] text-base-content/50">
                Expose tools that need approval and rely on the MCP client's own confirmation
                prompt. Off: those tools are left out.
              </span>
            </span>
          </label>

          {!isCreate && (
            <label class="flex items-center gap-2 cursor-pointer">
              <input
                type="checkbox"
                class="toggle toggle-sm"
                checked={enabled}
                onChange={(e) => setEnabled((e.target as HTMLInputElement).checked)}
              />
              <span class="text-xs">Enabled {enabled ? "" : "(clients get 410 Gone)"}</span>
            </label>
          )}

          {exposed && (
            <section class="space-y-1">
              <div class="text-xs text-base-content/60 uppercase tracking-wider">
                Saved version exposes
              </div>
              {exposed.tools.length === 0 && (
                <div class="text-xs text-base-content/50">No tools.</div>
              )}
              <div class="flex flex-wrap gap-1">
                {exposed.tools.map((t) => (
                  <span class="badge badge-sm badge-outline font-mono" title={t.description}>
                    {t.name}
                  </span>
                ))}
              </div>
              {exposed.skipped.map((s) => (
                <div class="text-[11px] text-warning">
                  {s.kind !== "tool" && `${s.kind} `}
                  <span class="font-mono">{s.ref}</span> left out: {SKIP_REASONS[s.code] ?? s.code}
                </div>
              ))}
            </section>
          )}

          {!isCreate && <ConnectPanel id={endpoint.id} />}

          {!isCreate && <BenchmarkPanel endpointId={endpoint.id} />}

          {!isCreate && (
            <VersionsPanel
              reloadKey={`${endpoint.id}:${reloadKey}`}
              load={() => api.listMcpEndpointVersions(endpoint.id)}
              promote={(body) => api.promoteMcpEndpoint(endpoint.id, body)}
              onPromoted={() => {
                setReloadKey((k) => k + 1);
                onSaved();
              }}
              describe={(v) => `${v.tools.length} exposed`}
            />
          )}

          {error && <div class="alert alert-error text-xs">{error}</div>}
        </form>

        <footer class="flex justify-end gap-2 p-4 border-t border-base-300">
          <button type="button" class="btn btn-sm btn-ghost" onClick={onClose} disabled={saving}>
            Cancel
          </button>
          <button
            type="button"
            class="btn btn-sm btn-primary"
            disabled={!canSave}
            onClick={(e) => void onSubmit(e)}
          >
            {saving ? "Saving…" : isCreate ? "Create" : "Publish"}
          </button>
        </footer>
      </aside>
    </>
  );
}

/** One pickable row: the binding it adds, and how to show it. */
interface PickItem {
  readonly binding: McpEndpointBinding;
  readonly label: string;
  readonly description: string;
  readonly badges: ReadonlyArray<{ text: string; tone: "warning" | "ghost" | "error" }>;
}

function toolItem(params: { tool: McpEndpointCatalogTool; isPrivate: boolean }): PickItem {
  const { tool: t, isPrivate } = params;
  return {
    binding: { kind: "tool", tool: t.name, ...(isPrivate && { private: true }) },
    label: t.name,
    description: t.description,
    badges: [
      ...(t.requireApproval ? [{ text: "approval", tone: "warning" as const }] : []),
      ...(t.kind !== "plain" ? [{ text: t.kind, tone: "ghost" as const }] : []),
      ...(!t.enabled ? [{ text: "disabled", tone: "error" as const }] : []),
    ],
  };
}

const BADGE_TONE = {
  warning: "badge-warning",
  ghost: "badge-ghost",
  error: "badge-error",
} as const;

function PickList(props: {
  heading: string;
  items: ReadonlyArray<PickItem>;
  selected: ReadonlySet<string>;
  onToggle: (binding: McpEndpointBinding) => void;
  empty?: string;
}) {
  const [query, setQuery] = useState("");
  const q = query.trim().toLowerCase();
  const items = q
    ? props.items.filter((i) => `${i.label} ${i.description}`.toLowerCase().includes(q))
    : props.items;
  return (
    <div class="border border-base-300 rounded">
      <div class="flex items-center justify-between gap-2 px-2 py-1 border-b border-base-300">
        <span class="text-[11px] text-base-content/60">{props.heading}</span>
        {props.items.length > 8 && (
          <input
            class="input input-ghost input-xs max-w-40"
            placeholder="filter…"
            value={query}
            onInput={(e) => setQuery((e.target as HTMLInputElement).value)}
          />
        )}
      </div>
      <div class="max-h-48 overflow-y-auto divide-y divide-base-200">
        {items.length === 0 && (
          <div class="text-xs text-base-content/40 px-2 py-2">{props.empty ?? "No tools."}</div>
        )}
        {items.map((item) => (
          <label class="flex items-start gap-2 px-2 py-1 cursor-pointer hover:bg-base-200">
            <input
              type="checkbox"
              class="checkbox checkbox-xs mt-0.5"
              checked={props.selected.has(bindingKey(item.binding))}
              onChange={() => props.onToggle(item.binding)}
            />
            <span class="min-w-0">
              <span class="font-mono text-xs">{item.label}</span>
              {item.badges.map((b) => (
                <span class={`badge badge-xs ${BADGE_TONE[b.tone]} ml-1`}>{b.text}</span>
              ))}
              <span class="block text-[10px] text-base-content/50 truncate">
                {item.description}
              </span>
            </span>
          </label>
        ))}
      </div>
    </div>
  );
}

/** URL and client config for the selected namespace (or a placeholder). */
function ConnectPanel({ id }: { id: string }) {
  const [namespace] = useNamespace();
  const ns = namespace || "<namespace>";
  const url = `${window.location.origin}/ns/${ns}/mcp/${id}`;
  const claude =
    `claude mcp add --transport http ${id} ${url} \\\n` +
    `  --header "Authorization: Bearer <zorya-key>" \\\n` +
    `  --header "X-Zorya-Resource: <resource>"`;
  const cursor = JSON.stringify(
    {
      mcpServers: {
        [id]: {
          url,
          headers: { Authorization: "Bearer <zorya-key>", "X-Zorya-Resource": "<resource>" },
        },
      },
    },
    null,
    2,
  );
  return (
    <section class="space-y-2">
      <div class="text-xs text-base-content/60 uppercase tracking-wider">Connect</div>
      <Snippet label="URL" text={url} />
      <Snippet label="Claude Code" text={claude} />
      <Snippet label="Cursor (mcp.json)" text={cursor} />
      <div class="text-[10px] text-base-content/50">
        {namespace
          ? `Namespace "${namespace}" from the namespace switcher.`
          : "Pick a namespace in the switcher to fill it in."}{" "}
        Operators can also use <span class="font-mono">/mcp/{id}</span> (global scope).
        X-Zorya-Resource is needed only by agents and by tools that act for a resource.
      </div>
    </section>
  );
}

function Snippet({ label, text }: { label: string; text: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <div>
      <div class="flex items-center justify-between">
        <span class="text-[10px] text-base-content/50">{label}</span>
        <button
          type="button"
          class="btn btn-ghost btn-xs"
          onClick={() => {
            void navigator.clipboard.writeText(text).then(() => {
              setCopied(true);
              setTimeout(() => setCopied(false), 1_500);
            });
          }}
        >
          {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre class="bg-base-200 rounded p-2 text-[11px] font-mono whitespace-pre-wrap break-all">
        {text}
      </pre>
    </div>
  );
}

function Field(props: { label: string; hint?: string; children: ComponentChildren }) {
  return (
    <label class="form-control">
      <span class="text-xs text-base-content/60 mb-1 uppercase tracking-wider">{props.label}</span>
      {props.children}
      {props.hint && <span class="text-[10px] text-base-content/40 mt-1">{props.hint}</span>}
    </label>
  );
}
