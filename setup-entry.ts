import { defineSetupPluginEntry } from "openclaw/plugin-sdk/channel-core";

import { agntchatPlugin } from "./src/channel.js";

export default defineSetupPluginEntry(agntchatPlugin);
