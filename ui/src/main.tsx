import { useState } from "react";
import { createRoot } from "react-dom/client";
import "@fontsource/space-grotesk/latin-500.css";
import "@fontsource/space-grotesk/latin-700.css";
import "@fontsource/jetbrains-mono/latin-400.css";
import "@fontsource/jetbrains-mono/latin-600.css";
import "@fontsource/jetbrains-mono/latin-700.css";
import "./ui/theme.css";
import { LiveRun } from "./ui/live/LiveRun";
import { startLiveWiring } from "./ui/live/wiring";
import { RunPicker } from "./ui/picker/RunPicker";
import { runStore } from "./store/run";
import { Compare } from "./ui/history/History";
import { ProfileScreen } from "./ui/profile/ProfileScreen";
import { createLedger } from "./api/ledger";
import { Accounts, accountInUrl } from "./ui/accounts/Accounts";
import { ProductView } from "./ui/accounts/ProductView";

type Screen = "live" | "history" | "profile" | "accounts" | "product";

const ledger = createLedger();

function App() {
  // `?account=<n>` opens that account
  const [screen, setScreen] = useState<Screen>(accountInUrl() === null ? "live" : "accounts");
  const nav = (s: Screen, label: string) => (
    <button type="button" aria-current={screen === s ? "page" : undefined} onClick={() => setScreen(s)}>{label}</button>
  );
  return (
    <div className="app">
      <nav className="topnav" aria-label="Screens">{nav("live", "Live")}{nav("history", "Compare")}{nav("profile", "Profile")}{nav("accounts", "Accounts")}{nav("product", "Account type")}</nav>
      {screen === "live" ? <LiveRun panel={<RunPicker pinned={followed} />} /> : screen === "history" ? <Compare /> : screen === "profile" ? <ProfileScreen />
        : screen === "accounts" ? <Accounts ledger={ledger} /> : <ProductView ledger={ledger} />}
    </div>
  );
}

// `?run=<id>` follows an existing run (also how `bun run dev --replay` is watched); following a run writes it back
const followed = new URLSearchParams(location.search).get("run");
if (followed) runStore.getState().follow(followed);
startLiveWiring();
createRoot(document.getElementById("root")!).render(<App />);
