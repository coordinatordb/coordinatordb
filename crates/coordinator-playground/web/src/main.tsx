import "./style.css";
import { createRoot } from "react-dom/client";
import { ShellHeader } from "./components/ShellHeader";
import { ShellNavigation } from "./components/ShellNavigation";
import { ShellTerminal } from "./components/ShellTerminal";

let mode: string | null = null;
try {
  mode = localStorage.getItem("mode");
} catch {
  // Use the system preference when storage is unavailable.
}
const dark = mode ? mode === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
document.documentElement.classList.toggle("dark", dark);
document.documentElement.classList.toggle("embed", new URLSearchParams(location.search).has("embed"));

createRoot(document.getElementById("root")!).render(
  <>
    <ShellHeader><ShellNavigation /></ShellHeader>
    <ShellTerminal />
  </>,
);
