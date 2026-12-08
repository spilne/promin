export function formatNamespaces(namespaces: readonly string[] | null): string {
  return namespaces === null ? "*" : namespaces.join(", ");
}

export function parseNamespaces(raw: string): string[] | null {
  return raw.trim() === "*" ? null : parseList(raw);
}

export function parseList(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}
