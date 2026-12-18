import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vite";

const console = "http://localhost:7480";

export default defineConfig(({ mode }) => ({
  build:
    mode === "standalone" || mode === "arm64"
      ? {
          outDir: mode === "arm64" ? "dist/arm64" : "dist/local",
          assetsInlineLimit: 0,
          rollupOptions: { input: fileURLToPath(new URL("./local.html", import.meta.url)) },
        }
      : {},
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: { "@": fileURLToPath(new URL("./src", import.meta.url)) },
  },
  server: {
    proxy: {
      "/console": console,
      "/live": { target: console, ws: true },
    },
  },
}));
