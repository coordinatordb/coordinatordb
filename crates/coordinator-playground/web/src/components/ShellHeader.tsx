import logo from "../../assets/images/coordinatordb.png";
import { useState, type MouseEvent, type ReactNode } from "react";
import { MoonIcon, PlanTreeIcon, SunIcon } from "./icons";
import styles from "./ShellHeader.module.css";

let themeTimer: number;
function toggleTheme() {
  window.clearTimeout(themeTimer);
  document.documentElement.classList.add("switching-theme");
  themeTimer = window.setTimeout(() => document.documentElement.classList.remove("switching-theme"), 300);
  const dark = document.documentElement.classList.toggle("dark");
  try {
    localStorage.setItem("mode", dark ? "dark" : "light");
  } catch {
    // The active tab can still change themes when storage is unavailable.
  }
  window.dispatchEvent(new Event("coordinatordb:theme"));
}

export function ShellHeader({ children }: { children: ReactNode }) {
  const [menuOpen, setMenuOpen] = useState(false);

  function closeAfterAction(event: MouseEvent<HTMLElement>) {
    if (event.target instanceof Element && event.target.closest("[data-shell-action]")) {
      setMenuOpen(false);
    }
  }

  return (
    <header className={styles.header} data-menu-open={menuOpen} onClick={closeAfterAction}>
      <div className={styles.row}>
        <a href="/play" className={styles.brand} aria-label="CoordinatorDB Playground" onClick={(event) => {
          event.preventDefault();
          window.location.hash = "";
          window.dispatchEvent(new Event("coordinatordb:new"));
        }}>
          <img src={logo} alt="" width={25} height={25} />
          <span><strong>CoordinatorDB</strong> Playground</span>
        </a>
        {children}
        <div className={styles.options}>
          <button
            type="button"
            className={styles.explain}
            aria-label="Open Explain Plan Explorer"
            title="Inspect query execution plan (EXPLAIN ANALYZE)"
            data-shell-action
            onClick={() => window.dispatchEvent(new Event("coordinatordb:explain"))}
          >
            <PlanTreeIcon />
            <span>Explain Plan</span>
          </button>
          <button type="button" className={styles.theme} aria-label="Toggle color theme" onClick={toggleTheme}>
            <MoonIcon className={styles.moon} />
            <SunIcon className={styles.sun} />
          </button>
          <button
            type="button"
            className={styles.menu}
            aria-label="Menu"
            aria-expanded={menuOpen}
            onClick={() => setMenuOpen((open) => !open)}
          >
            <span className={styles.hamburgerBox} aria-hidden="true">
              <span className={styles.hamburgerLines} />
            </span>
          </button>
        </div>
      </div>
    </header>
  );
}
