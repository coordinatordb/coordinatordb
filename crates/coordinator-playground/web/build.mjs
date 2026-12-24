import { build, context } from "esbuild";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { connect } from "node:net";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL(".", import.meta.url));
const dist = join(root, "dist");
const development = process.argv.includes("--dev");
const licenses = ["react", "react-dom", "scheduler", "@xterm/xterm", "@xterm/addon-fit"]
  .map((name) => `node_modules/${name}/LICENSE`);
const notices = await Promise.all(licenses.map((file) => readFile(join(root, file), "utf8")));

const iconPath = join(root, "assets/images/favicon-32x32.png");
const options = {
  absWorkingDir: root,
  entryPoints: { app: "src/main.tsx", index: "src/index.html" },
  outdir: dist,
  bundle: true,
  platform: "browser",
  format: "iife",
  target: "es2022",
  minify: !development,
  write: false,
  legalComments: "inline",
  banner: { js: `/*!\n${[...new Set(notices)].join("\n")}\n*/` },
  define: { "process.env.NODE_ENV": JSON.stringify(development ? "development" : "production") },
  inject: development ? ["./live-reload.js"] : [],
  loader: { ".png": "dataurl", ".woff2": "dataurl" },
  plugins: [{
    name: "shell-html",
    setup(builder) {
      builder.onLoad({ filter: /\.html$/ }, async ({ path }) => {
        const [template, icon] = await Promise.all([readFile(path, "utf8"), readFile(iconPath)]);
        const html = template.replace("{{favicon}}", `data:image/png;base64,${icon.toString("base64")}`);
        return {
          contents: development
            ? html.replace("/play/style.css", "./app.css").replace("/play/app.js", "./app.js")
            : html,
          loader: "copy",
          watchFiles: [path, iconPath],
        };
      });
    },
  }],
};

if (development) {
  const builder = await context({ ...options, logLevel: "warning" });
  await builder.watch();
  const assets = await builder.serve({ host: "127.0.0.1", port: 4175 });
  const database = new URL(process.env.COORDINATORDB_HTTP || "http://127.0.0.1:24702");
  const assetOrigin = `http://127.0.0.1:${assets.port}`;
  const forward = (incoming, outgoing, origin, pathname) => {
    const target = new URL(origin);
    const upstream = request({
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port,
      method: incoming.method,
      path: pathname + (incoming.url.includes("?") ? "?" + incoming.url.split("?").at(-1) : ""),
      headers: { ...incoming.headers, host: target.host },
    }, (answer) => {
      outgoing.writeHead(answer.statusCode, answer.headers);
      answer.pipe(outgoing);
    });
    upstream.on("error", (error) => {
      if (!outgoing.headersSent) outgoing.writeHead(502);
      outgoing.end(error.message);
    });
    incoming.pipe(upstream);
  };
  const server = createServer((incoming, outgoing) => {
    const pathname = new URL(incoming.url, "http://localhost").pathname;
    if (
      pathname.startsWith("/play/session") ||
      pathname.startsWith("/play/files") ||
      (incoming.method === "POST" && pathname === "/")
    ) {
      forward(incoming, outgoing, database, pathname);
      return;
    }
    const assetPath = pathname === "/" || pathname === "/play" || pathname === "/play/"
      ? "/index.html"
      : pathname === "/play/app.js" ? "/app.js"
      : pathname === "/play/style.css" ? "/app.css"
      : pathname;
    forward(incoming, outgoing, assetOrigin, assetPath);
  });
  server.on("upgrade", (incoming, socket, head) => {
    const target = new URL(database);
    const upstream = connect(Number(target.port), target.hostname, () => {
      upstream.write(`${incoming.method} ${incoming.url} HTTP/1.1\r\n`);
      for (const [name, value] of Object.entries({ ...incoming.headers, host: target.host })) {
        upstream.write(`${name}: ${value}\r\n`);
      }
      upstream.write("\r\n");
      if (head.length) upstream.write(head);
      upstream.pipe(socket).pipe(upstream);
    });
    upstream.on("error", () => socket.destroy());
  });
  await new Promise((resolve) => server.listen(4174, "127.0.0.1", resolve));
  console.log(`CoordinatorDB Playground: http://127.0.0.1:4174/play (database: ${database.origin})`);
} else {
  const bundle = await build(options);
  const files = new Map(bundle.outputFiles.map((file) => [basename(file.path), file.contents]));
  if (files.size !== 3 || !["app.js", "app.css", "index.html"].every((name) => files.has(name))) {
    throw new Error("Expected one HTML file, one JavaScript bundle, and one stylesheet.");
  }
  await rm(dist, { force: true, recursive: true });
  await mkdir(dist);
  await Promise.all([
    writeFile(join(dist, "index.html"), files.get("index.html")),
    writeFile(join(dist, "app.js"), files.get("app.js")),
    writeFile(join(dist, "style.css"), files.get("app.css")),
  ]);
}
