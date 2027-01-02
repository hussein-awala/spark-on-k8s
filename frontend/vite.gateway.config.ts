import { defineConfig } from "vite";

export default defineConfig({
  root: "src/gateway",
  base: "/static/",
  build: {
    outDir: "../../../integrations/gateway/src/spark_on_k8s_gateway/static",
    emptyOutDir: true,
    assetsDir: "",
    license: { fileName: "licenses.md" },
  },
});
