import { parseExplainPayload, type ExplainPlanPayload } from "../types/explain";

export interface ConsoleSession {
  id: string;
}

export interface UploadedFile {
  id: string;
  fileName: string;
  tableName: string;
  command: string;
}

export interface ListedFile {
  fileName: string;
  size: number;
}

/** Options controlling an HTTP `EXPLAIN` request from the Playground. */
export interface ExplainRequestOptions {
  /** Execute the query with `EXPLAIN (ANALYZE, FORMAT JSON)` when true, or static `EXPLAIN (FORMAT JSON)` when false. */
  analyze?: boolean;
  /** Optional target database from the active console prompt. */
  database?: string | null;
  /** Optional abort signal to cancel an in-flight analysis. */
  signal?: AbortSignal;
}

/** Parsed response returned by `runExplainQuery`. */
export interface ExplainQueryResponse {
  payload: ExplainPlanPayload;
  rawJson: string;
  executedSql: string;
}

async function error(response: Response): Promise<never> {
  const message = await response.text();
  throw new Error(message.trim() || `CoordinatorDB request failed (${response.status}).`);
}

async function expectOk(response: Response): Promise<Response> {
  if (!response.ok) return error(response);
  return response;
}

export async function openConsole(id: string | null): Promise<ConsoleSession> {
  const response = await fetch("/play/session", {
    method: "POST",
    headers: id ? { "X-CoordinatorDB-Session": id } : {},
  });
  return (await expectOk(response)).json();
}

export async function closeConsole(id: string): Promise<void> {
  if (!id) return;
  await expectOk(await fetch(`/play/session/${encodeURIComponent(id)}`, { method: "DELETE" }));
}

export async function uploadFile(file: File, name: string): Promise<UploadedFile> {
  const response = await fetch(`/play/files?name=${encodeURIComponent(name)}`, {
    method: "POST",
    headers: { "Content-Type": "application/octet-stream" },
    body: file,
  });
  return (await expectOk(response)).json();
}

export async function listFiles(): Promise<ListedFile[]> {
  const response = await expectOk(await fetch("/play/files"));
  return response.json();
}

export async function dropFile(name: string): Promise<void> {
  await expectOk(await fetch(`/play/files?name=${encodeURIComponent(name)}`, { method: "DELETE" }));
}

export async function dropFiles(): Promise<void> {
  await expectOk(await fetch("/play/files", { method: "DELETE" }));
}

export async function downloadFile(name: string): Promise<Blob> {
  const response = await expectOk(await fetch(`/play/files/content?name=${encodeURIComponent(name)}`));
  return response.blob();
}

/**
 * Strip any leading `EXPLAIN [ANALYZE | (options)]` prefix and trailing semicolons or
 * `FORMAT <name>` output clause so the underlying statement can be wrapped cleanly.
 */
export function stripExplainWrapper(rawSql: string): string {
  let sql = rawSql.trim();
  while (sql.endsWith(";")) {
    sql = sql.slice(0, -1).trimEnd();
  }
  const explainMatch = /^EXPLAIN\b/i.exec(sql);
  if (explainMatch) {
    let pos = explainMatch[0].length;
    while (pos < sql.length && /\s/.test(sql[pos])) pos++;
    if (sql[pos] === "(") {
      let depth = 0;
      let inQuote: string | null = null;
      while (pos < sql.length) {
        const ch = sql[pos];
        if (inQuote) {
          if (ch === inQuote) inQuote = null;
        } else if (ch === "'" || ch === '"') {
          inQuote = ch;
        } else if (ch === "(") {
          depth++;
        } else if (ch === ")") {
          depth--;
          if (depth === 0) {
            pos++;
            break;
          }
        }
        pos++;
      }
      while (pos < sql.length && /\s/.test(sql[pos])) pos++;
    } else {
      const analyzeMatch = /^ANALYZE\b/i.exec(sql.slice(pos));
      if (analyzeMatch) {
        pos += analyzeMatch[0].length;
        while (pos < sql.length && /\s/.test(sql[pos])) pos++;
      }
    }
    sql = sql.slice(pos).trim();
  }
  // Strip any trailing client output format clause so `FORMAT json_lines` is unambiguous.
  sql = sql.replace(/\s+FORMAT\s+[A-Za-z_][A-Za-z0-9_]*\s*$/i, "").trim();
  while (sql.endsWith(";")) {
    sql = sql.slice(0, -1).trimEnd();
  }
  return sql;
}

/** Build the complete `EXPLAIN ... FORMAT json_lines` SQL statement sent over HTTP. */
export function buildExplainSql(rawSql: string, analyze: boolean): string {
  const inner = stripExplainWrapper(rawSql);
  if (!inner) {
    throw new Error("Enter a SQL query to inspect its execution plan.");
  }
  const prefix = analyze ? "EXPLAIN (ANALYZE, FORMAT JSON)" : "EXPLAIN (FORMAT JSON)";
  return `${prefix} ${inner}\nFORMAT json_lines`;
}

/**
 * Execute `EXPLAIN (ANALYZE, FORMAT JSON)` or `EXPLAIN (FORMAT JSON)` against the
 * current CoordinatorDB HTTP endpoint and decode its single-row JSON payload.
 */
export async function runExplainQuery(
  rawSql: string,
  options: ExplainRequestOptions = {},
): Promise<ExplainQueryResponse> {
  const analyze = options.analyze ?? true;
  const executedSql = buildExplainSql(rawSql, analyze);
  const database = options.database?.trim();
  const url = database && database !== "default"
    ? `/?database=${encodeURIComponent(database)}`
    : "/";
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "text/plain; charset=utf-8" },
    body: executedSql,
    signal: options.signal,
  });
  await expectOk(response);
  const body = (await response.text()).trim();
  if (!body) {
    throw new Error("Server returned an empty explain response.");
  }
  const firstLine = body.split(/\r?\n/).find((line) => line.trim().length > 0) ?? body;
  let rawJson: string;
  try {
    const parsed: unknown = JSON.parse(firstLine);
    if (
      parsed &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      typeof (parsed as Record<string, unknown>).explain === "string"
    ) {
      rawJson = (parsed as { explain: string }).explain;
    } else if (
      parsed &&
      typeof parsed === "object" &&
      !Array.isArray(parsed) &&
      typeof (parsed as Record<string, unknown>).mode === "string"
    ) {
      rawJson = firstLine;
    } else {
      throw new Error("Explain output did not contain an \"explain\" column.");
    }
  } catch (err) {
    if (err instanceof Error && err.message.startsWith("Explain output")) throw err;
    throw new Error(
      `Could not decode HTTP explain response: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
  const payload = parseExplainPayload(rawJson);
  return {
    payload,
    rawJson: JSON.stringify(payload, null, 2),
    executedSql,
  };
}
