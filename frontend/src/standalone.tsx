import { RunView } from "./RunView";
import { Resources } from "./Resources";
import { Submit } from "./Submit";
import { ConnectServers } from "./ConnectServers";
import { createRoot } from "react-dom/client";
import { SparkConsole } from "./index";
import type { ConsoleConfig } from "./types";

const element = document.getElementById("spark-console-root");
const bootstrap = document.getElementById("spark-console-config");
if (element && bootstrap) {
  const config = JSON.parse(bootstrap.textContent || "{}") as ConsoleConfig;
  createRoot(element).render(
    <SparkConsole
      RunView={RunView}
      ConnectServers={ConnectServers}
      Submit={Submit}
      Resources={Resources}
      config={config}
    />,
  );
}
