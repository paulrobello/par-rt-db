import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App } from "./App";
import { startVersionWatch, startupVersionCheck, stripVersionFromUrl } from "./lib/versionWatch";
import "./styles/tokens.css";
import "./styles/base.css";

const root = document.getElementById("root");
if (!root) throw new Error("#root missing");

createRoot(root).render(
  <StrictMode>
    <App />
  </StrictMode>,
);

// Version check (production only): strip a leftover ?v=, then check /version.json once at
// startup — a mismatch navigates to the new build — and keep polling for the reload chip.
void (async () => {
  stripVersionFromUrl();
  if (!(await startupVersionCheck())) startVersionWatch(document.body);
})();
