import { defineConfig } from "vite";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      "^/internal/v1/partner/": process.env.ARCHIVE_PROXY_TARGET || "http://127.0.0.1:8092",
      "/api": process.env.API_PROXY_TARGET || "http://127.0.0.1:8080",
    },
  },
});
