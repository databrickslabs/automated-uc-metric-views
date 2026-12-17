import path from "path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// If the Databricks App is served under a subpath, build with:
//   VITE_APP_BASE=/o/<workspace-id>/apps/<app-name>/ npm run build
export default defineConfig({
  base: process.env.VITE_APP_BASE ?? "/",
  plugins: [react()],
  resolve: {
    alias: {
      "@": path.resolve(__dirname, "./src"),
    },
  },
  server: {
    proxy: {
      "/api": {
        target: "http://localhost:8080",
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: "dist",
    sourcemap: false,
  },
});
