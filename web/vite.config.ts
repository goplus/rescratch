import { defineConfig, loadEnv } from "vite";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";

export default defineConfig(({ mode }) => ({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      "^/internal/v1/partner/public/": loadEnv(mode, process.cwd(), "ARCHIVE_").ARCHIVE_BROWSE_TARGET || process.env.ARCHIVE_PROXY_TARGET || "http://127.0.0.1:8092",
      "^/internal/v1/partner/": process.env.ARCHIVE_PROXY_TARGET || "http://127.0.0.1:8092",
      "/api": process.env.API_PROXY_TARGET || "http://127.0.0.1:8080",
    },
  },
}));
