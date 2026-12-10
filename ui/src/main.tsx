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
import { ControlPanel } from "./ui/control/ControlPanel";
import { runStore } from "./store/run";
import { History } from "./ui/history/History";
import { ProfileScreen } from "./ui/profile/ProfileScreen";

type Screen = "live" | "history" | "profile";

function App() {
  const [screen, setScreen] = useState<Screen>("live");
  const nav = (s: Screen, label: string) => (
    <button type="button" aria-current={screen === s ? "page" : undefined} onClick={() => setScreen(s)}>{label}</button>
  );
  return (
    <div className="app">
      <nav className="topnav" aria-label="Screens">{nav("live", "Live")}{nav("history", "History")}{nav("profile", "Profile")}</nav>
      {screen === "live" ? <LiveRun panel={<ControlPanel />} /> : screen === "history" ? <History /> : <ProfileScreen />}
    </div>
  );
}

// `?run=<id>` follows an existing run (also how `bun run dev --replay` is watched); Start in the control panel follows its run too
const followed = new URLSearchParams(location.search).get("run");
if (followed) runStore.getState().follow(followed);
startLiveWiring();
createRoot(document.getElementById("root")!).render(<App />);
