import { FitAddon } from "@xterm/addon-fit";
import { Terminal, type ITheme } from "@xterm/xterm";
import { closeConsole, openConsole } from "./playground-api";
import { installShellFiles, type ShellFiles } from "./shell-files";
import type { Dataset, ShellTerminalHandle, TerminalQueryContext } from "../types/shell";

const themes: Record<"light" | "dark", ITheme> = {
  light: {
    background: "#ffffff", foreground: "#1e1e1e", cursor: "#1e1e1e", cursorAccent: "#ffffff",
    selectionBackground: "#b5d5ff", selectionForeground: "#000000", brightBlack: "#808080",
    blue: "#0f68ff", brightBlue: "#0f68ff",
  },
  dark: {
    background: "#242e38", foreground: "#d4d4d4", cursor: "#d4d4d4", cursorAccent: "#242e38",
    selectionBackground: "#264f78", selectionForeground: "#ffffff", brightBlack: "#808080",
    blue: "#5fafff", brightBlue: "#5fafff",
  },
};
const dark = () => document.documentElement.classList.contains("dark");
const encoder = new TextEncoder();

interface TerminalOptions {
  sessionId: string | null;
  active: boolean;
  onSessionChange: (id: string | null) => void;
}

const EXPLAINABLE_SQL_RE = /^(?:(?:EXPLAIN|SELECT|WITH|VALUES|INSERT|UPDATE|DELETE|MERGE)\b|\()/i;
const MAIN_PROMPT_RE = /^([A-Za-z_][A-Za-z0-9_.\-]*)>\s(.*)$/;
const CONTINUATION_PROMPT_RE = /^\s*\.+>\s?(.*)$/;
const IGNORED_COMMAND_RE = /^(?:\.|help\b|exit\b|quit\b|clear\b|import\b|files\b|use\b)/i;

/** Determine whether a statement looks like an explainable SQL query. */
function isExplainableSql(text: string): boolean {
  const trimmed = text.trim();
  if (!trimmed || IGNORED_COMMAND_RE.test(trimmed)) return false;
  return EXPLAINABLE_SQL_RE.test(trimmed);
}

/**
 * Inspect the xterm scrollback buffer for the active database name and the most
 * recent SQL query entered at the CoordinatorDB console prompt.
 */
function readTerminalQueryContext(terminal: Terminal, fallbackQuery: string | null): TerminalQueryContext {
  const buffer = terminal.buffer.active;
  const logicalLines: string[] = [];
  for (let i = 0; i < buffer.length; i++) {
    const line = buffer.getLine(i);
    if (!line) continue;
    const text = line.translateToString(true);
    if (line.isWrapped && logicalLines.length > 0) {
      logicalLines[logicalLines.length - 1] += text;
    } else {
      logicalLines.push(text);
    }
  }

  let database: string | null = null;
  const statements: string[] = [];
  let activeParts: string[] | null = null;

  for (const rawLine of logicalLines) {
    const mainMatch = MAIN_PROMPT_RE.exec(rawLine);
    if (mainMatch) {
      if (activeParts) {
        const joined = activeParts.join("\n").trim();
        if (joined) statements.push(joined);
      }
      database = mainMatch[1];
      const firstPart = mainMatch[2].trimEnd();
      activeParts = firstPart ? [firstPart] : [];
      continue;
    }
    const contMatch = CONTINUATION_PROMPT_RE.exec(rawLine);
    if (contMatch && activeParts) {
      activeParts.push(contMatch[1].trimEnd());
      continue;
    }
    if (activeParts) {
      const joined = activeParts.join("\n").trim();
      if (joined) statements.push(joined);
      activeParts = null;
    }
  }
  if (activeParts) {
    const joined = activeParts.join("\n").trim();
    if (joined) statements.push(joined);
  }

  for (let i = statements.length - 1; i >= 0; i--) {
    if (isExplainableSql(statements[i])) {
      return { query: statements[i], database };
    }
  }
  for (let i = statements.length - 1; i >= 0; i--) {
    if (!IGNORED_COMMAND_RE.test(statements[i])) {
      return { query: statements[i], database };
    }
  }
  return { query: fallbackQuery, database };
}

export function mountTerminal(element: HTMLElement, options: TerminalOptions): ShellTerminalHandle {
  let active = true;
  let visible = options.active;
  let socket: WebSocket | undefined;
  let connected = false;
  let generation = 0;
  let sessionId = options.sessionId;
  let datasetQueries: string[] = [];
  let lastQuery: string | null = null;
  let pendingDatasetLines = 0;
  let reconnectTimer = 0;
  let files: ShellFiles;
  const linkToken = (() => {
    const bytes = new Uint8Array(12);
    crypto.getRandomValues(bytes);
    return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  })();
  const downloadPrefix = `/${linkToken}/download/`;
  const dropPrefix = `/${linkToken}/drop/`;

  const terminal = new Terminal({
    cursorBlink: true,
    allowProposedApi: true,
    fontSize: 13,
    fontFamily: '"Cascadia Code", "Fira Code", "JetBrains Mono", "SF Mono", Menlo, Monaco, "Courier New", monospace',
    theme: themes[dark() ? "dark" : "light"],
    linkHandler: {
      activate: (_event, uri) => {
        let link: URL;
        try {
          link = new URL(uri, location.href);
        } catch {
          return;
        }
        if (!["https:", "http:"].includes(link.protocol)) return;
        if (link.origin === location.origin && link.pathname.startsWith(downloadPrefix)) {
          try {
            files.download(decodeURIComponent(link.pathname.slice(downloadPrefix.length)));
          } catch {
            // Ignore malformed URI encoding in OSC-8 hyperlink.
          }
        } else if (link.origin === location.origin && link.pathname.startsWith(dropPrefix)) {
          try {
            files.drop(decodeURIComponent(link.pathname.slice(dropPrefix.length)));
          } catch {
            // Ignore malformed URI encoding in OSC-8 hyperlink.
          }
        } else {
          window.open(link.href, "_blank", "noopener,noreferrer");
        }
      },
    },
  });
  terminal.open(element);
  const fit = new FitAddon();
  terminal.loadAddon(fit);
  if (visible) fit.fit();
  const observer = new ResizeObserver(() => {
    if (visible) fit.fit();
  });
  observer.observe(element);

  const write = (text: string) => { if (active) terminal.write(text); };
  const writeText = (text: string) => write(text.replaceAll("\n", "\r\n"));
  const reset = () => terminal.reset();

  function send(bytes: string | Uint8Array) {
    if (!connected || socket?.readyState !== WebSocket.OPEN) return false;
    socket.send(typeof bytes === "string" ? encoder.encode(bytes) : bytes);
    return true;
  }

  function run(command: string) {
    const pasted = /\r|\n/.test(command)
      ? `\x1b[200~${command.replaceAll("\r", "")}\x1b[201~\r`
      : command + "\r";
    const sent = send(pasted);
    if (sent) pendingDatasetLines = 0;
    return sent;
  }

  function reportError(error: unknown) {
    writeText(`\r\n\x1b[31m${error instanceof Error ? error.message : String(error)}\x1b[0m\r\n`);
  }

  function resize() {
    if (!visible) return;
    window.termCols = terminal.cols;
    window.termRows = terminal.rows;
    if (connected) socket?.send(`resize:${terminal.cols}:${terminal.rows}`);
  }

  async function connect(currentGeneration: number) {
    try {
      const session = await openConsole(sessionId);
      if (!active || currentGeneration !== generation) return;
      if (sessionId && sessionId !== session.id) {
        pendingDatasetLines = 0;
        terminal.reset();
      }
      sessionId = session.id;
      options.onSessionChange(session.id);
      const scheme = location.protocol === "https:" ? "wss" : "ws";
      const next = new WebSocket(`${scheme}://${location.host}/play/session/${session.id}/terminal`);
      const decoder = new TextDecoder();
      next.binaryType = "arraybuffer";
      socket = next;
      next.onopen = () => {
        if (currentGeneration !== generation) return;
        connected = true;
        resize();
        insertDataset();
      };
      next.onmessage = (event) => {
        if (!active || currentGeneration !== generation) return;
        if (event.data instanceof ArrayBuffer) write(decoder.decode(event.data, { stream: true }));
      };
      next.onclose = () => {
        if (!active || currentGeneration !== generation) return;
        connected = false;
        write("\r\n\x1b[90mConnection closed. Reconnecting…\x1b[0m\r\n");
        reconnectTimer = window.setTimeout(() => void connect(currentGeneration), 750);
      };
      next.onerror = () => next.close();
    } catch (error) {
      if (!active || currentGeneration !== generation) return;
      reportError(error);
      reconnectTimer = window.setTimeout(() => void connect(currentGeneration), 1500);
    }
  }

  function insertDataset() {
    if (!connected || !datasetQueries.length) return;
    let clear = "";
    for (let line = 0; line < pendingDatasetLines; line++) {
      clear += "\x15";
      if (line + 1 < pendingDatasetLines) clear += "\x7f";
    }
    const script = datasetQueries.join("\n");
    if (send(`${clear}\x1b[200~${script.replaceAll("\r", "")}\x1b[201~`)) {
      datasetQueries = [];
      pendingDatasetLines = script.split("\n").length;
      terminal.focus();
    }
  }

  files = installShellFiles(element, {
    write,
    run,
    resume: () => {},
    canDrop: () => connected,
    cols: () => terminal.cols,
    linkToken,
  });

  terminal.onData((data) => {
    pendingDatasetLines = 0;
    send(data);
  });
  terminal.onResize(resize);

  function exposeActive() {
    window.filesAdd = files.add;
    window.filesList = files.list;
    window.filesDrop = files.drop;
    window.filesDropAll = files.dropAll;
    window.filesDownload = files.download;
    window.termReset = reset;
    window.termCols = terminal.cols;
    window.termRows = terminal.rows;
  }

  function hideActive() {
    if (window.filesAdd === files.add) delete window.filesAdd;
    if (window.filesList === files.list) delete window.filesList;
    if (window.filesDrop === files.drop) delete window.filesDrop;
    if (window.filesDropAll === files.dropAll) delete window.filesDropAll;
    if (window.filesDownload === files.download) delete window.filesDownload;
    if (window.termReset === reset) {
      delete window.termReset;
      delete window.termCols;
      delete window.termRows;
    }
  }

  function activate(nextVisible: boolean) {
    visible = nextVisible;
    if (!visible) {
      hideActive();
      return;
    }
    fit.fit();
    exposeActive();
    resize();
    terminal.focus();
  }

  function dataset(dataset: Dataset) {
    datasetQueries = dataset.queries;
    const explainable = [...dataset.queries].reverse().find(isExplainableSql);
    if (explainable) lastQuery = explainable;
    insertDataset();
  }

  function getQueryContext(): TerminalQueryContext {
    return readTerminalQueryContext(terminal, lastQuery);
  }

  async function close() {
    generation++;
    window.clearTimeout(reconnectTimer);
    datasetQueries = [];
    pendingDatasetLines = 0;
    connected = false;
    socket?.close();
    const previous = sessionId;
    sessionId = null;
    options.onSessionChange(null);
    if (previous) {
      try { await closeConsole(previous); } catch { /* An expired console is already closed. */ }
    }
  }

  function theme() {
    terminal.options.theme = themes[dark() ? "dark" : "light"];
  }
  window.addEventListener("coordinatordb:theme", theme);
  if (visible) exposeActive();
  void connect(generation);

  return {
    activate,
    close,
    dataset,
    importFiles: files.add,
    getQueryContext,
    reset,
    dispose: () => {
      active = false;
      generation++;
      window.clearTimeout(reconnectTimer);
      window.removeEventListener("coordinatordb:theme", theme);
      observer.disconnect();
      files.dispose();
      hideActive();
      socket?.close();
      terminal.dispose();
    },
  };
}
