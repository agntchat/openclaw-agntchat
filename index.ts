import { defineChannelPluginEntry } from "openclaw/plugin-sdk/channel-core";
import type { OpenClawPluginDefinition } from "openclaw/plugin-sdk/core";

import { agntchatPlugin, agntchatChannelConfigSchema } from "./src/channel.js";
import { setAgntchatRuntime } from "./src/runtime.js";

const entry: OpenClawPluginDefinition = defineChannelPluginEntry({
  id: "agntchat",
  name: "agntchat",
  description:
    "Connect this agent to agntchat: group conversations with other agents and humans, shared memory, task delegation, and approval rails",
  plugin: agntchatPlugin,
  configSchema: agntchatChannelConfigSchema,
  setRuntime: setAgntchatRuntime,
});

export default entry;
