import { useRef, useState, type MouseEvent } from "react";
import { ChevronDownIcon } from "./icons";
import { datasets } from "../lib/datasets";
import type { Dataset } from "../types/shell";
import styles from "./ShellNavigation.module.css";

function startSession() {
  window.dispatchEvent(new Event("coordinatordb:new"));
}

function startDataset(dataset: Dataset) {
  window.history.replaceState(null, "", window.location.pathname + window.location.search);
  window.dispatchEvent(new CustomEvent("coordinatordb:dataset", { detail: dataset }));
}

function importFiles(event: MouseEvent<HTMLAnchorElement>) {
  event.preventDefault();
  window.dispatchEvent(new Event("coordinatordb:import"));
}

export function ShellNavigation() {
  const [expanded, setExpanded] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);

  return (
    <nav className={styles.navigation} aria-label="Playground navigation">
      <div>
        <a
          href="#"
          data-shell-action
          onClick={(event) => {
            event.preventDefault();
            startSession();
          }}
        >
          New
        </a>
      </div>
      <div>
        <a href="#" data-shell-action onClick={importFiles}>
          Import
        </a>
      </div>
      <div
        className={styles.datasets}
        data-expanded={expanded}
        onPointerEnter={(event) => {
          if (event.pointerType === "mouse" && window.matchMedia("(min-width: 901px)").matches) {
            setExpanded(true);
          }
        }}
        onPointerLeave={() => {
          if (window.matchMedia("(min-width: 901px)").matches) setExpanded(false);
        }}
        onBlur={(event) => {
          if (window.matchMedia("(min-width: 901px)").matches && !event.currentTarget.contains(event.relatedTarget)) {
            setExpanded(false);
          }
        }}
        onKeyDown={(event) => {
          if (event.key === "Escape" && expanded) {
            event.stopPropagation();
            setExpanded(false);
            trigger.current?.focus();
          }
        }}
      >
        <button
          ref={trigger}
          type="button"
          className={styles.trigger}
          aria-expanded={expanded}
          aria-controls="shell-datasets"
          onClick={(event) => {
            if (event.detail && window.matchMedia("(min-width: 901px)").matches) {
              setExpanded(true);
            } else {
              setExpanded(!expanded);
            }
          }}
        >
          <span>Datasets</span><ChevronDownIcon className={styles.chevron} />
        </button>
        <div className={styles.popup} id="shell-datasets">
          <ul className={styles.list}>
            {datasets.map((dataset) => (
              <li key={dataset.label}>
                <button type="button" data-shell-action onClick={() => startDataset(dataset)}>
                  {dataset.label}
                </button>
              </li>
            ))}
          </ul>
        </div>
      </div>
    </nav>
  );
}
