import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { createApiMiddleware } = require("./apiPlugin.cjs");

function sidkafkaBridgePlugin() {
  return {
    name: "sidkafka-bridge",
    configureServer(server) {
      const api = createApiMiddleware({ autoStart: true });
      server.middlewares.use(api);
      server.httpServer?.once("close", () => api.cleanup());
    },
  };
}

export default defineConfig({
  plugins: [react(), sidkafkaBridgePlugin()],
  server: {
    host: "127.0.0.1",
    port: 5173,
  },
});
