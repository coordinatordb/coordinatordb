export interface Dataset {
  label: string;
  queries: string[];
}

/** Most recent SQL query and active database observed in a Playground console tab. */
export interface TerminalQueryContext {
  query: string | null;
  database: string | null;
}

export interface ShellTerminalHandle {
  activate: (active: boolean) => void;
  close: () => Promise<void>;
  dataset: (dataset: Dataset) => void;
  importFiles: () => void;
  getQueryContext: () => TerminalQueryContext;
  reset: () => void;
  dispose: () => void;
}

export interface ShellFileHost {
  write: (text: string) => void;
  run: (command: string) => boolean;
  resume: () => void;
  canDrop: () => boolean;
  cols: () => number;
  linkToken: string;
}

declare global {
  interface Window {
    filesAdd?: () => void;
    filesList?: () => void;
    filesDrop?: (name: string) => void;
    filesDropAll?: () => void;
    filesDownload?: (name: string) => void;
    termReset?: () => void;
    termCols?: number;
    termRows?: number;
  }

  interface WindowEventMap {
    "coordinatordb:new": Event;
    "coordinatordb:dataset": CustomEvent<Dataset>;
    "coordinatordb:import": Event;
    "coordinatordb:explain": Event;
    "coordinatordb:theme": Event;
  }
}
