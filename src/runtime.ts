import type { PluginRuntime } from "openclaw/plugin-sdk/core";
import { createPluginRuntimeStore } from "openclaw/plugin-sdk/runtime-store";

const runtimeStore = createPluginRuntimeStore<PluginRuntime>({
  pluginId: "agntchat",
  errorMessage: "agntchat OpenClaw runtime has not been initialized.",
});

export function setAgntchatRuntime(nextRuntime: PluginRuntime): void {
  runtimeStore.setRuntime(nextRuntime);
}

export function getAgntchatRuntime(): PluginRuntime | null {
  return runtimeStore.tryGetRuntime();
}
