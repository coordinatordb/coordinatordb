import { useCallback, useEffect, useRef, useState, type KeyboardEvent } from "react";
import { ExplainPlanModal } from "./ExplainPlanModal";
import { CloseIcon, PlusIcon } from "./icons";
import { closeConsole } from "../lib/playground-api";
import type { Dataset, ShellTerminalHandle, TerminalQueryContext } from "../types/shell";
import styles from "./ShellTerminal.module.css";

interface ConsoleTab {
  id: string;
  title: string;
  sessionId: string | null;
}

interface Workspace {
  tabs: ConsoleTab[];
  activeId: string | null;
  nextNumber: number;
}

const WORKSPACE_KEY = "coordinatordb-tabs-v1";
let tabSequence = 0;

function createTab(number: number, sessionId: string | null = null): ConsoleTab {
  tabSequence++;
  return {
    id: `console-${Date.now().toString(36)}-${tabSequence.toString(36)}`,
    title: `Console ${number}`,
    sessionId,
  };
}

function readWorkspace(): Workspace {
  let legacySession: string | null = null;
  try {
    legacySession = sessionStorage.getItem("coordinatordb-session");
    const stored = JSON.parse(sessionStorage.getItem(WORKSPACE_KEY) ?? "null");
    if (
      stored && Array.isArray(stored.tabs) && typeof stored.nextNumber === "number" &&
      stored.tabs.every((tab: unknown) =>
        tab && typeof tab === "object" &&
        typeof (tab as ConsoleTab).id === "string" && (tab as ConsoleTab).id &&
        typeof (tab as ConsoleTab).title === "string" && (tab as ConsoleTab).title &&
        (typeof (tab as ConsoleTab).sessionId === "string" || (tab as ConsoleTab).sessionId === null)
      )
    ) {
      const tabs = stored.tabs as ConsoleTab[];
      return {
        tabs,
        activeId: tabs.some((tab) => tab.id === stored.activeId) ? stored.activeId : tabs[0]?.id ?? null,
        nextNumber: Math.max(1, Math.floor(stored.nextNumber)),
      };
    }
  } catch {
    // A fresh console remains available when storage is unavailable or malformed.
  }
  const tab = createTab(1, legacySession);
  return { tabs: [tab], activeId: tab.id, nextNumber: 2 };
}

interface TerminalPanelProps {
  tab: ConsoleTab;
  active: boolean;
  onHandle: (id: string, handle: ShellTerminalHandle | null) => void;
  onSessionChange: (id: string, sessionId: string | null) => void;
}

function TerminalPanel({ tab, active, onHandle, onSessionChange }: TerminalPanelProps) {
  const host = useRef<HTMLDivElement>(null);
  const handle = useRef<ShellTerminalHandle | null>(null);
  const activeRef = useRef(active);

  useEffect(() => {
    activeRef.current = active;
    handle.current?.activate(active);
  }, [active]);

  useEffect(() => {
    const element = host.current;
    if (!element) return;
    let mounted = true;
    import("../lib/shell-terminal").then(({ mountTerminal }) => {
      if (!mounted) return;
      const terminal = mountTerminal(element, {
        sessionId: tab.sessionId,
        active: activeRef.current,
        onSessionChange: (sessionId) => onSessionChange(tab.id, sessionId),
      });
      handle.current = terminal;
      onHandle(tab.id, terminal);
      terminal.activate(activeRef.current);
    }).catch((error: Error) => {
      if (mounted) element.textContent = error.message;
    });
    return () => {
      mounted = false;
      onHandle(tab.id, null);
      handle.current?.dispose();
      handle.current = null;
    };
  }, []);

  return (
    <div
      id={`console-panel-${tab.id}`}
      ref={host}
      role="tabpanel"
      aria-labelledby={`console-tab-${tab.id}`}
      aria-label={`${tab.title} SQL terminal`}
      aria-hidden={!active}
      data-active={active}
      className={styles.terminal}
    />
  );
}

export function ShellTerminal() {
  const [workspace, setWorkspace] = useState<Workspace>(readWorkspace);
  const [explainOpen, setExplainOpen] = useState(false);
  const [explainContext, setExplainContext] = useState<TerminalQueryContext>({
    query: null,
    database: null,
  });
  const handles = useRef(new Map<string, ShellTerminalHandle>());
  const activeId = useRef(workspace.activeId);
  const currentWorkspace = useRef(workspace);
  activeId.current = workspace.activeId;
  currentWorkspace.current = workspace;

  const addTab = useCallback(() => {
    setWorkspace((current) => {
      const tab = createTab(current.nextNumber);
      return {
        tabs: [...current.tabs, tab],
        activeId: tab.id,
        nextNumber: current.nextNumber + 1,
      };
    });
  }, []);

  const closeTab = useCallback((id: string) => {
    const tab = currentWorkspace.current.tabs.find((tab) => tab.id === id);
    const handle = handles.current.get(id);
    setWorkspace((current) => {
      const index = current.tabs.findIndex((tab) => tab.id === id);
      if (index < 0) return current;
      const tabs = current.tabs.filter((tab) => tab.id !== id);
      return {
        ...current,
        tabs,
        activeId: current.activeId === id ? tabs[Math.min(index, tabs.length - 1)]?.id ?? null : current.activeId,
      };
    });
    if (handle) void handle.close();
    else if (tab?.sessionId) void closeConsole(tab.sessionId).catch(() => {});
  }, []);

  const registerHandle = useCallback((id: string, handle: ShellTerminalHandle | null) => {
    if (handle) handles.current.set(id, handle);
    else handles.current.delete(id);
  }, []);

  const changeSession = useCallback((id: string, sessionId: string | null) => {
    setWorkspace((current) => ({
      ...current,
      tabs: current.tabs.map((tab) => tab.id === id ? { ...tab, sessionId } : tab),
    }));
  }, []);

  useEffect(() => {
    try {
      sessionStorage.setItem(WORKSPACE_KEY, JSON.stringify(workspace));
      sessionStorage.removeItem("coordinatordb-session");
    } catch {
      // Tabs still work for this page when storage is unavailable.
    }
  }, [workspace]);

  const closeExplain = useCallback(() => {
    setExplainOpen(false);
    if (activeId.current) {
      handles.current.get(activeId.current)?.activate(true);
    }
  }, []);

  useEffect(() => {
    const dataset = (event: CustomEvent<Dataset>) => {
      if (activeId.current) handles.current.get(activeId.current)?.dataset(event.detail);
    };
    const importFiles = () => {
      if (activeId.current) handles.current.get(activeId.current)?.importFiles();
    };
    const openExplain = () => {
      const ctx = activeId.current
        ? handles.current.get(activeId.current)?.getQueryContext() ?? { query: null, database: null }
        : { query: null, database: null };
      setExplainContext(ctx);
      setExplainOpen(true);
    };
    window.addEventListener("coordinatordb:new", addTab);
    window.addEventListener("coordinatordb:dataset", dataset);
    window.addEventListener("coordinatordb:import", importFiles);
    window.addEventListener("coordinatordb:explain", openExplain);
    return () => {
      window.removeEventListener("coordinatordb:new", addTab);
      window.removeEventListener("coordinatordb:dataset", dataset);
      window.removeEventListener("coordinatordb:import", importFiles);
      window.removeEventListener("coordinatordb:explain", openExplain);
    };
  }, [addTab]);

  function navigateTabs(event: KeyboardEvent<HTMLDivElement>) {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    const target = (event.target as HTMLElement).closest("[data-console-tab]");
    const index = workspace.tabs.findIndex((tab) => tab.id === target?.getAttribute("data-console-tab"));
    if (index < 0) return;
    event.preventDefault();
    const nextIndex = event.key === "Home" ? 0
      : event.key === "End" ? workspace.tabs.length - 1
      : event.key === "ArrowLeft" ? (index + workspace.tabs.length - 1) % workspace.tabs.length
      : (index + 1) % workspace.tabs.length;
    const next = workspace.tabs[nextIndex];
    setWorkspace((current) => ({ ...current, activeId: next.id }));
    document.getElementById(`console-tab-${next.id}`)?.focus();
  }

  return (
    <main id="terminal" className={styles.workspace} aria-label="CoordinatorDB Playground">
      <div className={styles.tabs}>
        <div
          className={styles.tabList}
          role="tablist"
          aria-label="Consoles"
          aria-orientation="horizontal"
          onKeyDown={navigateTabs}
        >
          {workspace.tabs.map((tab) => {
            const active = tab.id === workspace.activeId;
            return (
              <div className={styles.tab} data-active={active} key={tab.id}>
                <button
                  id={`console-tab-${tab.id}`}
                  type="button"
                  role="tab"
                  aria-selected={active}
                  aria-controls={`console-panel-${tab.id}`}
                  tabIndex={active ? 0 : -1}
                  data-console-tab={tab.id}
                  className={styles.tabButton}
                  onClick={() => setWorkspace((current) => ({ ...current, activeId: tab.id }))}
                >
                  {tab.title}
                </button>
                <button
                  type="button"
                  className={styles.close}
                  aria-label={`Close ${tab.title}`}
                  title={`Close ${tab.title}`}
                  onClick={() => closeTab(tab.id)}
                >
                  <CloseIcon />
                </button>
              </div>
            );
          })}
        </div>
        <button type="button" className={styles.add} aria-label="New console" title="New console" onClick={addTab}>
          <PlusIcon />
        </button>
      </div>
      <div className={styles.panels}>
        {workspace.tabs.map((tab) => (
          <TerminalPanel
            key={tab.id}
            tab={tab}
            active={tab.id === workspace.activeId}
            onHandle={registerHandle}
            onSessionChange={changeSession}
          />
        ))}
        {!workspace.tabs.length && (
          <div className={styles.empty}>
            <p>No consoles open.</p>
            <button type="button" onClick={addTab}>New console</button>
          </div>
        )}
      </div>
      <ExplainPlanModal
        open={explainOpen}
        initialQuery={explainContext.query ?? ""}
        database={explainContext.database}
        onClose={closeExplain}
      />
    </main>
  );
}
