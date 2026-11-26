/**
 * Permanent ERP UI store on disk (ui_cache/), managed by Local Bridge.
 * Includes App Router fallback routing for dynamic Next.js chunks.
 */

"use strict";

const fs = require("fs");
const path = require("path");
const http = require("http");
const https = require("https");

const UI_CACHE_DIR = path.join(__dirname, "ui_cache");
const UI_CACHE_STAGING = path.join(__dirname, "ui_cache_staging");
const UI_CACHE_PREV = path.join(__dirname, "ui_cache_prev");

/** Every static App Router page the ERP navigates to (must match real page routes). */
const UI_ROUTES = [
  "/",
  "/login",
  "/dashboard",
  "/stock",
  "/sales",
  "/sales/new",
  "/sales/returns",
  "/sales/returns/new",
  "/sales/draft-print",
  "/purchase",
  "/purchase/new",
  "/purchase/returns",
  "/purchase/returns/new",
  "/items",
  "/units",
  "/parties",
  "/payments",
  "/payments/new",
  "/expenses",
  "/import",
  "/import/items",
  "/import/items/with-expiry",
  "/import/items/no-expiry",
  "/import/parties",
  "/import/units",
  "/import/purchase-invoices",
  "/import/sales-invoices",
  "/import/direct-stock",
  "/reports",
  "/reports/pl",
  "/reports/stock-sales-analysis",
  "/reports/stock-reconciliation",
  "/reports/gstr",
  "/reports/expiry",
  "/reports/reorder",
  "/reports/outstanding",
  "/reports/party-accounts",
  "/settings",
  "/settings/users",
  "/print/test",
  "/manifest.json",
  "/sw.js",
  "/icons/icon.svg",
  "/icons/icon-192.png",
  "/icons/icon-512.png",
  "/logo-nectar-login.png",
  "/logo-nectar.png",
  "/favicon.ico",
];

// Detail screens with an id in the URL. Cache ONE template per pattern.
// Only real page.tsx routes — phantoms cause thin sync / wrong shells.
const DYNAMIC_PLACEHOLDER = "__id__";

function patternToTemplatePath(pattern) {
  return pattern.replace(/:[^/]+/g, DYNAMIC_PLACEHOLDER);
}

/** Must pass integrity gate (counter daily + cold detail URLs). */
const UI_DYNAMIC_ROUTES_REQUIRED = [
  "/sales/:id",
  "/sales/returns/:id",
  "/purchase/:id",
  "/purchase/returns/:id",
  "/payments/:id",
  "/stock/:itemId/history",
];

/** Best-effort — print opens from in-app links; cloud fetch often flaky for /…/print. */
const UI_DYNAMIC_ROUTES_OPTIONAL = [
  "/sales/:id/print",
  "/purchase/:id/print",
  "/sales/returns/:id/print",
  "/purchase/returns/:id/print",
];

const UI_DYNAMIC_ROUTES = [
  ...UI_DYNAMIC_ROUTES_REQUIRED,
  ...UI_DYNAMIC_ROUTES_OPTIONAL,
];

/** All HTML page shells — Install Autostart must land every one (no soft miss). */
const REQUIRED_SHELLS = UI_ROUTES.filter(
  (p) => p.startsWith("/") && !p.includes(".") && p !== "/"
);

/** Detail URLs need these templates for cold full-page opens (bookmarks). */
const REQUIRED_DYNAMIC_SHELLS = UI_DYNAMIC_ROUTES_REQUIRED.map(
  patternToTemplatePath
);

const KNOWN_PAGE_PATHS = new Set(
  [
    ...UI_ROUTES,
    ...UI_DYNAMIC_ROUTES.map((p) => patternToTemplatePath(p)),
  ].filter((p) => p.startsWith("/") && !p.includes("."))
);

/** True if path matches a dynamic pattern (even when template file is missing). */
function matchesDynamicPattern(urlPathname) {
  let p = urlPathname.split("?")[0] || "/";
  if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);
  const segs = p.split("/").filter(Boolean);
  for (const pattern of UI_DYNAMIC_ROUTES) {
    const pSegs = pattern.split("/").filter(Boolean);
    if (pSegs.length !== segs.length) continue;
    let ok = true;
    for (let i = 0; i < pSegs.length; i += 1) {
      if (pSegs[i].startsWith(":")) {
        if (!/^[\w\-.~%]+$/.test(segs[i])) {
          ok = false;
          break;
        }
        if (dynamicIdSegmentReserved(pattern, segs[i])) {
          ok = false;
          break;
        }
      } else if (pSegs[i] !== segs[i]) {
        ok = false;
        break;
      }
    }
    if (ok) return true;
  }
  return false;
}

const DEFAULT_OFFLINE_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Pharma ERP — First sync needed</title>
  <style>
    body{font-family:system-ui,Segoe UI,sans-serif;margin:0;min-height:100vh;display:grid;place-items:center;background:#f8fafc;color:#0f172a;padding:1.5rem}
    main{max-width:28rem;line-height:1.5}
    h1{font-size:1.25rem;margin:0 0 .75rem}
    p{margin:0 0 .75rem;color:#334155}
    ol{margin:0;padding-left:1.25rem;color:#334155}
    a{color:#2563eb}
  </style>
</head>
<body>
  <main>
    <h1>First-time UI sync needed</h1>
    <p>This only happens once on a new PC. Local Bridge must download the app screens into its permanent local store.</p>
    <ol>
      <li>Set APP_ORIGIN in .env (your cloud ERP URL).</li>
      <li>Connect to the internet with Local Bridge running.</li>
      <li>Open this page again and sign in — wait for sync to finish.</li>
    </ol>
    <p>After that, this local link works after every reboot — online or offline — without using the browser cache.</p>
    <p><a href="/dashboard">Retry</a> · <a href="/login">Login</a></p>
  </main>
</body>
</html>`;

function rimraf(dir) {
  if (!fs.existsSync(dir)) return;
  fs.rmSync(dir, { recursive: true, force: true });
}

function ensureUiCacheDir() {
  if (!fs.existsSync(UI_CACHE_DIR)) {
    fs.mkdirSync(UI_CACHE_DIR, { recursive: true });
  }
  const offlinePath = path.join(UI_CACHE_DIR, "offline.html");
  if (!fs.existsSync(offlinePath)) {
    fs.writeFileSync(offlinePath, DEFAULT_OFFLINE_HTML, "utf8");
  }
}

function normalizeAppOrigin(origin) {
  if (!origin) return "";
  const raw = String(origin).trim();
  try {
    return new URL(raw).origin;
  } catch {
    return raw.replace(/\/$/, "");
  }
}

function ensureParentDir(filePath) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
}

function cacheFilePath(rootDir, urlPath) {
  let p = urlPath.split("?")[0].split("#")[0] || "/";
  if (!p.startsWith("/")) p = `/${p}`;
  if (p === "/") return path.join(rootDir, "index.html");
  const rel = p.replace(/^\/+/, "").replace(/\.\./g, "");
  return path.join(rootDir, rel);
}

function httpGetBuffer(url, redirectsLeft = 5, opts = {}) {
  const allowLoginRedirect = opts.allowLoginRedirect === true;
  return new Promise((resolve, reject) => {
    const lib = url.startsWith("https") ? https : http;
    const req = lib.get(
      url,
      {
        headers: {
          "User-Agent": "PharmaLocalBridge-UICache/1.0",
          Accept: "*/*",
        },
        timeout: 30000,
      },
      (res) => {
        if (
          res.statusCode >= 300 &&
          res.statusCode < 400 &&
          res.headers.location &&
          redirectsLeft > 0
        ) {
          const next = new URL(res.headers.location, url);
          const from = new URL(url);
          if (
            !allowLoginRedirect &&
            next.pathname.startsWith("/login") &&
            !from.pathname.startsWith("/login") &&
            from.pathname !== "/"
          ) {
            res.resume();
            resolve({
              status: res.statusCode || 0,
              headers: res.headers,
              body: Buffer.alloc(0),
              redirectedToLogin: true,
            });
            return;
          }
          res.resume();
          resolve(httpGetBuffer(next.toString(), redirectsLeft - 1, opts));
          return;
        }
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => {
          resolve({
            status: res.statusCode || 0,
            headers: res.headers,
            body: Buffer.concat(chunks),
          });
        });
      }
    );
    req.on("error", reject);
    req.on("timeout", () => {
      req.destroy();
      reject(new Error(`Timeout fetching ${url}`));
    });
  });
}

/**
 * Webpack lazy chunks (e.g. 1935.0f6f092b77944aaf.js) are NOT referenced in the HTML.
 * The webpack runtime builds their URLs from two object maps:
 *   "static/chunks/" + ({id:"name"}[e] || e) + "." + ({id:"hash"})[e] + ".js"
 * The FIRST object (if two exist) maps id -> name, the LAST maps id -> hash.
 * Parse them by position (NOT by what the value looks like: names can be hex too).
 */
function extractWebpackChunkPaths(text) {
  const out = [];
  if (text.indexOf("static/chunks/") === -1 && text.indexOf("static/css/") === -1) {
    return out;
  }

  const parseObj = (s) => {
    const o = {};
    const re = /["']?([\w.\-\/]+)["']?\s*:\s*["']([^"']*)["']/g;
    let m;
    while ((m = re.exec(s))) o[m[1]] = m[2];
    return o;
  };

  const collect = (re, build) => {
    let m;
    while ((m = re.exec(text))) {
      const objs = m[1].match(/\{[^{}]*\}/g) || [];
      if (objs.length === 0) continue;
      const hashes = parseObj(objs[objs.length - 1]);
      const names = objs.length > 1 ? parseObj(objs[0]) : {};
      for (const id of Object.keys(hashes)) {
        for (const p of build(id, hashes[id], names[id])) out.push(p);
      }
    }
  };

  // JS chunks: "static/chunks/"+ ... +".js"
  collect(/["']static\/chunks\/["']\s*\+([\s\S]{0,300000}?)\+\s*["']\.js["']/g, (id, hash, name) =>
    name
      ? [`/_next/static/chunks/${name}.${hash}.js`, `/_next/static/chunks/${name}-${hash}.js`]
      : [`/_next/static/chunks/${id}.${hash}.js`]
  );
  // CSS chunks: "static/css/"+ ... +".css"
  collect(/["']static\/css\/["']\s*\+([\s\S]{0,300000}?)\+\s*["']\.css["']/g, (id, hash) => [
    `/_next/static/css/${hash}.css`,
  ]);

  return out;
}

function extractAssetPaths(buffer, appOrigin) {
  const text = buffer.toString("utf8");
  const found = new Set();
  
  const patterns = [
    /(?:src|href)=["'](\/_next\/[^"']+)["']/gi,
    /(?:src|href)=["'](\/icons\/[^"']+)["']/gi,
    /["'](\/_next\/static\/[^"'\s\\]+)\\?["']/gi,
    /["'](\/_next\/static\/media\/[^"'\s\\]+)\\?["']/gi, // Captures static media (.woff2, .png, .svg)
    /["'](static\/chunks\/[^"'\s\\]+\.[a-z0-9]+(?:\.js|\.css))\\?["']/gi,
  ];

  for (const re of patterns) {
    let m;
    while ((m = re.exec(text))) {
      let p = m[1];
      if (!p) continue;
      p = p.replace(/\\+$/, "");
      if (p.startsWith("/_next/image")) continue; // optimizer URL; we cache the source image instead
      if (p.startsWith("static/")) p = `/_next/${p}`;
      if (p.startsWith("/_next/") || p.startsWith("/icons/")) {
        found.add(p.split("#")[0]);
      }
    }
  }
  // Next <Image> renders /_next/image?url=%2Flogo.png&w=..; cache the ORIGINAL image it points at
  const imgRe = /\/_next\/image\?url=([^&"'\s\\]+)/gi;
  let im;
  while ((im = imgRe.exec(text))) {
    try {
      const src = decodeURIComponent(im[1].replace(/&amp;.*$/, ""));
      if (src.startsWith("/") && !src.startsWith("//")) {
        found.add(src.split("#")[0].split("?")[0]);
      }
    } catch {
      // ignore bad url
    }
  }
  for (const p of extractWebpackChunkPaths(text)) found.add(p);
  return Array.from(found);
}

function rewriteAppOriginToRelative(buffer, appOrigin) {
  let text = buffer.toString("utf8");
  const escaped = appOrigin.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  text = text.replace(new RegExp(escaped, "g"), "");
  return Buffer.from(text, "utf8");
}

function countNextStaticFiles(rootDir) {
  const nextDir = path.join(rootDir, "_next");
  if (!fs.existsSync(nextDir)) return 0;
  let count = 0;
  const walk = (dir) => {
    for (const name of fs.readdirSync(dir)) {
      const full = path.join(dir, name);
      const st = fs.statSync(full);
      if (st.isDirectory()) walk(full);
      else count += 1;
    }
  };
  try {
    walk(nextDir);
  } catch {
    return 0;
  }
  return count;
}

function resolveUiFileIn(rootDir, urlPathname) {
  let p = urlPathname.split("?")[0] || "/";
  if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);

  const candidates = [];
  if (p === "/" || p === "") {
    candidates.push(path.join(rootDir, "index.html"));
  } else {
    const rel = p.replace(/^\/+/, "").replace(/\.\./g, "");
    candidates.push(path.join(rootDir, rel));
    candidates.push(path.join(rootDir, `${rel}.html`));
    candidates.push(path.join(rootDir, rel, "index.html"));
  }

  for (const file of candidates) {
    try {
      if (fs.existsSync(file) && fs.statSync(file).isFile()) return file;
    } catch {
      // ignore
    }
  }
  return null;
}

function hasUsableUiCache(rootDir = UI_CACHE_DIR) {
  if (!fs.existsSync(rootDir)) return false;
  const hasShell =
    fs.existsSync(path.join(rootDir, "login.html")) ||
    fs.existsSync(path.join(rootDir, "login", "index.html")) ||
    fs.existsSync(path.join(rootDir, "dashboard.html")) ||
    fs.existsSync(path.join(rootDir, "dashboard", "index.html")) ||
    fs.existsSync(path.join(rootDir, "index.html"));
  if (!hasShell) return false;
  return countNextStaticFiles(rootDir) >= 3;
}

function missingRequiredShells(rootDir) {
  return REQUIRED_SHELLS.filter((route) => !resolveUiFileIn(rootDir, route));
}

function missingRequiredDynamicShells(rootDir) {
  return REQUIRED_DYNAMIC_SHELLS.filter(
    (route) => !resolveUiFileIn(rootDir, route)
  );
}

const MIN_NEXT_STATIC_FILES = 20;

/** Shells that must exist for counter daily work (sync fails closed if missing). */
const CRITICAL_SHELLS = [
  "/login",
  "/dashboard",
  "/sales",
  "/sales/new",
  "/purchase",
  "/purchase/new",
  "/payments/new",
];

function collectBuildIdsFromCache(rootDir) {
  const ids = new Set();
  const walkHtml = (dir, out = []) => {
    if (!fs.existsSync(dir) || out.length > 60) return out;
    for (const name of fs.readdirSync(dir)) {
      const full = path.join(dir, name);
      let st;
      try {
        st = fs.statSync(full);
      } catch {
        continue;
      }
      if (st.isDirectory()) {
        if (name === "_next" || name === "node_modules") continue;
        walkHtml(full, out);
      } else if (name.endsWith(".html")) {
        out.push(full);
      }
    }
    return out;
  };
  for (const htmlFile of walkHtml(rootDir)) {
    try {
      const text = fs.readFileSync(htmlFile, "utf8");
      const re = /\/_next\/static\/([A-Za-z0-9_-]{8,})\//g;
      let m;
      while ((m = re.exec(text))) {
        const id = m[1];
        if (id !== "chunks" && id !== "css" && id !== "media") ids.add(id);
      }
    } catch {
      // ignore
    }
  }
  const fromDisk = discoverBuildIdFromStaging(rootDir);
  if (fromDisk) ids.add(fromDisk);
  return ids;
}

function listMissingReferencedAssets(rootDir, routePaths) {
  const missing = new Set();
  for (const route of routePaths) {
    const file = resolveUiFileIn(rootDir, route);
    if (!file) continue;
    let text;
    try {
      text = fs.readFileSync(file, "utf8");
    } catch {
      continue;
    }
    for (const assetPath of extractPathsFromAnyText(text)) {
      if (!assetPath.startsWith("/_next/")) continue;
      if (!resolveUiFileIn(rootDir, assetPath)) missing.add(assetPath);
    }
  }
  return Array.from(missing);
}

/**
 * Full integrity gate before publishing ui_cache (shells, dynamic templates,
 * chunk count, single build id, HTML-referenced assets on disk).
 */
function validateUiCacheIntegrity(rootDir = UI_CACHE_DIR) {
  const errors = [];
  if (!hasUsableUiCache(rootDir)) {
    errors.push("missing login/dashboard shell or _next folder");
    return { ok: false, errors, missingAssets: [], buildIds: [] };
  }

  const missShell = missingRequiredShells(rootDir);
  if (missShell.length > 0) {
    errors.push(
      `missing page shells (${missShell.length}): ${missShell.slice(0, 6).join(", ")}${missShell.length > 6 ? "…" : ""}`
    );
  }

  const missDyn = missingRequiredDynamicShells(rootDir);
  if (missDyn.length > 0) {
    errors.push(`missing dynamic templates: ${missDyn.join(", ")}`);
  }

  for (const route of CRITICAL_SHELLS) {
    if (!resolveUiFileIn(rootDir, route)) {
      errors.push(`critical shell missing: ${route}`);
    }
  }

  const nextCount = countNextStaticFiles(rootDir);
  if (nextCount < MIN_NEXT_STATIC_FILES) {
    errors.push(
      `too few _next static files (${nextCount} < ${MIN_NEXT_STATIC_FILES})`
    );
  }

  const buildIds = collectBuildIdsFromCache(rootDir);
  if (buildIds.size > 1) {
    errors.push(
      `mixed Next.js build IDs in cache: ${Array.from(buildIds).join(", ")}`
    );
  }

  const scanRoutes = [
    ...new Set([...REQUIRED_SHELLS, ...REQUIRED_DYNAMIC_SHELLS, ...CRITICAL_SHELLS]),
  ];
  const missingAssets = listMissingReferencedAssets(rootDir, scanRoutes);
  if (missingAssets.length > 0) {
    errors.push(
      `${missingAssets.length} JS/CSS chunk path(s) referenced in HTML but not cached`
    );
  }

  return {
    ok: errors.length === 0,
    errors,
    missingAssets: missingAssets.slice(0, 40),
    buildIds: Array.from(buildIds),
  };
}

function hasHardcoreUiCache(rootDir = UI_CACHE_DIR) {
  return validateUiCacheIntegrity(rootDir).ok;
}

function getUiCacheReadiness(rootDir = UI_CACHE_DIR) {
  const validation = validateUiCacheIntegrity(rootDir);
  return {
    usable: hasUsableUiCache(rootDir),
    hardcore: validation.ok,
    ready: validation.ok,
    errors: validation.errors,
    missingAssets: validation.missingAssets,
    buildIds: validation.buildIds,
  };
}

function extractPathsFromAnyText(text) {
  const found = new Set();
  if (!text) return [];
  const patterns = [
    /["'](\/_next\/static\/[^"'\s\\]+)["']/g,
    /["'](\/_next\/static\/[^"'\s\\]+)\\?["']/g,
    /["'](static\/chunks\/[^"'\s\\]+\.[a-z0-9]+(?:\.js|\.css))["']/g,
  ];
  for (const re of patterns) {
    let m;
    while ((m = re.exec(text))) {
      let p = m[1];
      if (!p) continue;
      p = p.replace(/\\+$/, "");
      if (p.startsWith("static/")) p = `/_next/${p}`;
      if (p.startsWith("/_next/")) found.add(p.split("#")[0].split("?")[0]);
    }
  }
  for (const p of extractWebpackChunkPaths(text)) found.add(p);
  return Array.from(found);
}

function discoverBuildIdFromStaging(rootDir) {
  const nextStatic = path.join(rootDir, "_next", "static");
  if (fs.existsSync(nextStatic)) {
    try {
      for (const name of fs.readdirSync(nextStatic)) {
        if (
          name &&
          name !== "chunks" &&
          name !== "css" &&
          name !== "media" &&
          !name.startsWith(".")
        ) {
          const buildManifest = path.join(
            nextStatic,
            name,
            "_buildManifest.js"
          );
          if (fs.existsSync(buildManifest)) return name;
        }
      }
    } catch {
      // ignore
    }
  }
  // Scan HTML shells for /_next/static/<buildId>/
  const walkHtml = (dir, out = []) => {
    if (!fs.existsSync(dir) || out.length > 40) return out;
    for (const name of fs.readdirSync(dir)) {
      const full = path.join(dir, name);
      let st;
      try {
        st = fs.statSync(full);
      } catch {
        continue;
      }
      if (st.isDirectory()) {
        if (name === "_next" || name === "node_modules") continue;
        walkHtml(full, out);
      } else if (name.endsWith(".html")) {
        out.push(full);
      }
    }
    return out;
  };
  for (const htmlFile of walkHtml(rootDir)) {
    try {
      const text = fs.readFileSync(htmlFile, "utf8");
      const m = text.match(/\/_next\/static\/([A-Za-z0-9_-]{8,})\/_/);
      if (m) return m[1];
      const m2 = text.match(/\/_next\/static\/([A-Za-z0-9_-]{8,})\//);
      if (m2 && m2[1] !== "chunks" && m2[1] !== "css" && m2[1] !== "media") {
        return m2[1];
      }
    } catch {
      // ignore
    }
  }
  return null;
}

function collectManifestSeedPaths(rootDir) {
  const seeds = [];
  const buildId = discoverBuildIdFromStaging(rootDir);
  if (buildId) {
    seeds.push(`/_next/static/${buildId}/_buildManifest.js`);
    seeds.push(`/_next/static/${buildId}/_ssgManifest.js`);
    seeds.push(`/_next/static/${buildId}/_clientMiddlewareManifest.json`);
    seeds.push(`/_next/static/${buildId}/_clientReferenceManifest.js`);
  }
  return { buildId, seeds };
}

function scanStagingJsForAssets(rootDir) {
  const found = new Set();
  const nextDir = path.join(rootDir, "_next");
  if (!fs.existsSync(nextDir)) return [];
  const walk = (dir) => {
    for (const name of fs.readdirSync(dir)) {
      const full = path.join(dir, name);
      let st;
      try {
        st = fs.statSync(full);
      } catch {
        continue;
      }
      if (st.isDirectory()) {
        walk(full);
        continue;
      }
      if (!/\.(js|css|json)$/i.test(name)) continue;
      // Skip huge maps; still scan runtime + chunks
      if (st.size > 8 * 1024 * 1024) continue;
      try {
        const text = fs.readFileSync(full, "utf8");
        for (const p of extractPathsFromAnyText(text)) found.add(p);
      } catch {
        // ignore
      }
    }
  };
  walk(nextDir);
  return Array.from(found);
}

async function downloadToCache(rootDir, appOrigin, urlPath) {
  const cleanPath = urlPath.split("#")[0];
  const url = `${appOrigin}${cleanPath.startsWith("/") ? "" : "/"}${cleanPath}`;
  const allowLoginRedirect =
    cleanPath === "/" ||
    cleanPath.startsWith("/login") ||
    cleanPath === "/offline.html";
  const result = await httpGetBuffer(url, 5, { allowLoginRedirect });
  if (result.redirectedToLogin) {
    return {
      ok: false,
      status: result.status,
      path: cleanPath,
      assets: [],
      error: "auth-redirect",
    };
  }
  if (result.status < 200 || result.status >= 400) {
    return { ok: false, status: result.status, path: cleanPath, assets: [] };
  }

  let destPath = cleanPath.split("?")[0];
  const contentType = result.headers["content-type"] || "";
  const isHtml =
    contentType.includes("text/html") ||
    (!path.extname(destPath) &&
      !destPath.startsWith("/_next/") &&
      !destPath.startsWith("/icons/") &&
      destPath !== "/manifest.json" &&
      destPath !== "/sw.js");

  let body = result.body;
  if (
    isHtml ||
    destPath === "/sw.js" ||
    destPath.endsWith(".js") ||
    destPath.endsWith(".css")
  ) {
    try {
      body = rewriteAppOriginToRelative(body, appOrigin);
    } catch {
      body = result.body;
    }
  }

  if (destPath === "/" || destPath === "") {
    const filePath = path.join(rootDir, "index.html");
    ensureParentDir(filePath);
    fs.writeFileSync(filePath, body);
  } else if (isHtml) {
    const rel = destPath.replace(/^\/+/, "");
    const htmlFile = path.join(rootDir, `${rel}.html`);
    ensureParentDir(htmlFile);
    fs.writeFileSync(htmlFile, body);
    const indexPath = path.join(rootDir, rel, "index.html");
    ensureParentDir(indexPath);
    fs.writeFileSync(indexPath, body);
  } else {
    const filePath = cacheFilePath(rootDir, destPath);
    ensureParentDir(filePath);
    fs.writeFileSync(filePath, body);
  }

  const assets = extractAssetPaths(body, appOrigin);
  return { ok: true, status: result.status, path: cleanPath, assets };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function downloadToCacheWithRetry(
  rootDir,
  appOrigin,
  urlPath,
  attempts = 3
) {
  let last = null;
  for (let i = 0; i < attempts; i += 1) {
    last = await downloadToCache(rootDir, appOrigin, urlPath);
    if (last.ok) return last;
    if (last.error === "auth-redirect") return last;
    if (i < attempts - 1) await sleep(350 * (i + 1));
  }
  return last;
}

async function retryRequiredShellDownloads(
  stagingRoot,
  appOrigin,
  pendingAssets
) {
  let recovered = 0;
  for (const route of [...REQUIRED_SHELLS, ...REQUIRED_DYNAMIC_SHELLS]) {
    if (resolveUiFileIn(stagingRoot, route)) continue;
    try {
      const result = await downloadToCacheWithRetry(
        stagingRoot,
        appOrigin,
        route,
        3
      );
      if (result.ok) {
        recovered += 1;
        for (const a of result.assets) pendingAssets.push(a);
        console.log(`[LocalBridge] UI hardcore: recovered shell ${route}`);
      }
    } catch {
      // ignore
    }
  }
  return recovered;
}

async function repairMissingReferencedAssets(
  stagingRoot,
  appOrigin,
  pendingAssets,
  downloadedAssets,
  drainAssets
) {
  let totalQueued = 0;
  for (let round = 0; round < 4; round += 1) {
    const validation = validateUiCacheIntegrity(stagingRoot);
    if (validation.ok) return true;
    const missing = validation.missingAssets || [];
    if (missing.length === 0) break;
    let queued = 0;
    for (const assetPath of missing) {
      if (downloadedAssets.has(assetPath)) continue;
      pendingAssets.push(assetPath);
      queued += 1;
    }
    if (queued === 0) break;
    totalQueued += queued;
    console.log(
      `[LocalBridge] UI integrity pass ${round + 1}: fetching ${queued} missing chunk(s)`
    );
    await drainAssets();
    await retryRequiredShellDownloads(stagingRoot, appOrigin, pendingAssets);
  }
  return validateUiCacheIntegrity(stagingRoot).ok;
}

// ---- live progress of the UI sync (read by GET /api/ui-progress) ----
const syncProgress = {
  running: false,
  phase: "idle", // idle | starting | pages | assets | finalizing | done | failed
  percent: 0,
  pagesDone: 0,
  pagesTotal: 0,
  assetsDone: 0,
  assetsQueued: 0,
  startedAt: null,
  finishedAt: null,
  ok: null,
  error: null,
};

function bumpPercent(n) {
  // never go backwards (the asset queue can grow while downloading)
  syncProgress.percent = Math.max(syncProgress.percent, Math.min(99, Math.round(n)));
}

function getSyncProgress() {
  return { ...syncProgress };
}

async function syncUiCache(opts) {
  Object.assign(syncProgress, {
    running: true,
    phase: "starting",
    percent: 0,
    pagesDone: 0,
    pagesTotal: UI_ROUTES.length + UI_DYNAMIC_ROUTES.length,
    assetsDone: 0,
    assetsQueued: 0,
    startedAt: Date.now(),
    finishedAt: null,
    ok: null,
    error: null,
  });
  try {
    const result = await syncUiCacheInner(opts);
    const ok = Boolean(result && result.ok);
    Object.assign(syncProgress, {
      running: false,
      phase: ok ? "done" : "failed",
      ok,
      error: ok ? null : (result && result.error) || "UI sync failed",
      finishedAt: Date.now(),
    });
    if (ok) syncProgress.percent = 100;
    return result;
  } catch (err) {
    Object.assign(syncProgress, {
      running: false,
      phase: "failed",
      ok: false,
      error: err instanceof Error ? err.message : String(err),
      finishedAt: Date.now(),
    });
    throw err;
  }
}

async function syncUiCacheInner(opts) {
  const appOrigin = normalizeAppOrigin(opts.appOrigin);
  if (!appOrigin) {
    return {
      ok: false,
      error: "APP_ORIGIN not set",
      downloaded: 0,
      assets: 0,
      keptPrevious: hasUsableUiCache(),
    };
  }

  const previousOk = hasUsableUiCache(UI_CACHE_DIR);
  rimraf(UI_CACHE_STAGING);
  fs.mkdirSync(UI_CACHE_STAGING, { recursive: true });
  fs.writeFileSync(
    path.join(UI_CACHE_STAGING, "offline.html"),
    DEFAULT_OFFLINE_HTML,
    "utf8"
  );

  syncProgress.phase = "pages";
  const pendingAssets = [];
  let pageOk = 0;
  let assetOk = 0;
  let failures = 0;
  const downloadedAssets = new Set();

  for (const route of UI_ROUTES) {
    try {
      const result = await downloadToCache(UI_CACHE_STAGING, appOrigin, route);
      if (result.ok) {
        pageOk += 1;
        for (const a of result.assets) pendingAssets.push(a);
      } else {
        failures += 1;
      }
    } catch (err) {
      failures += 1;
    }
    syncProgress.pagesDone += 1;
    bumpPercent((30 * syncProgress.pagesDone) / syncProgress.pagesTotal);
  }

  // Dynamic-route templates (optional: a pattern that does not exist is just skipped)
  const dynamicTemplates = [];
  for (const pattern of UI_DYNAMIC_ROUTES) {
    const tplPath = patternToTemplatePath(pattern);
    try {
      const result = await downloadToCacheWithRetry(
        UI_CACHE_STAGING,
        appOrigin,
        tplPath,
        3
      );
      if (result.ok) {
        pageOk += 1;
        dynamicTemplates.push(pattern);
        for (const a of result.assets) pendingAssets.push(a);
      } else {
        failures += 1;
        console.warn(
          `[LocalBridge] UI dynamic template failed: ${tplPath} (status ${result.status || "?"})`
        );
      }
    } catch (err) {
      failures += 1;
      console.warn(
        `[LocalBridge] UI dynamic template error: ${tplPath}`,
        err instanceof Error ? err.message : err
      );
    }
    syncProgress.pagesDone += 1;
    bumpPercent((30 * syncProgress.pagesDone) / syncProgress.pagesTotal);
  }

  // Hardcore pass: build manifests list every lazy chunk Next.js needs offline.
  syncProgress.phase = "manifests";
  const { buildId, seeds } = collectManifestSeedPaths(UI_CACHE_STAGING);
  for (const seed of seeds) pendingAssets.push(seed);
  if (buildId) {
    console.log(
      `[LocalBridge] UI hardcore: buildId=${buildId} seeding ${seeds.length} manifests`
    );
  }

  // Retry any REQUIRED shells that failed (auth flakes / transient 5xx).
  pageOk += await retryRequiredShellDownloads(
    UI_CACHE_STAGING,
    appOrigin,
    pendingAssets
  );

  syncProgress.phase = "assets";
  const drainAssets = async () => {
    while (pendingAssets.length > 0) {
      const assetPath = pendingAssets.shift();
      if (downloadedAssets.has(assetPath)) continue;
      downloadedAssets.add(assetPath);

      try {
        const result = await downloadToCache(
          UI_CACHE_STAGING,
          appOrigin,
          assetPath
        );
        if (result.ok) {
          assetOk += 1;
          for (const a of result.assets) {
            if (!downloadedAssets.has(a)) pendingAssets.push(a);
          }
        } else {
          failures += 1;
        }
      } catch (err) {
        failures += 1;
      }
      syncProgress.assetsDone += 1;
      const knownAssets = new Set([...downloadedAssets, ...pendingAssets]).size;
      syncProgress.assetsQueued = Math.max(
        0,
        knownAssets - syncProgress.assetsDone
      );
      bumpPercent(
        30 + (55 * syncProgress.assetsDone) / Math.max(1, knownAssets)
      );
    }
  };

  await drainAssets();

  // Second hardcore sweep: parse every downloaded JS for more webpack chunk URLs.
  syncProgress.phase = "deep-scan";
  bumpPercent(88);
  const deepAssets = scanStagingJsForAssets(UI_CACHE_STAGING);
  let deepNew = 0;
  for (const a of deepAssets) {
    if (!downloadedAssets.has(a)) {
      pendingAssets.push(a);
      deepNew += 1;
    }
  }
  if (deepNew > 0) {
    console.log(
      `[LocalBridge] UI hardcore: deep-scan queued ${deepNew} extra assets`
    );
    await drainAssets();
  }

  // Final retry of required shells after assets (some HTML may need chunk graph).
  pageOk += await retryRequiredShellDownloads(
    UI_CACHE_STAGING,
    appOrigin,
    pendingAssets
  );
  if (pendingAssets.length > 0) await drainAssets();

  syncProgress.phase = "integrity";
  bumpPercent(92);
  const integrityOk = await repairMissingReferencedAssets(
    UI_CACHE_STAGING,
    appOrigin,
    pendingAssets,
    downloadedAssets,
    drainAssets
  );
  if (!integrityOk) {
    pageOk += await retryRequiredShellDownloads(
      UI_CACHE_STAGING,
      appOrigin,
      pendingAssets
    );
    if (pendingAssets.length > 0) await drainAssets();
    await repairMissingReferencedAssets(
      UI_CACHE_STAGING,
      appOrigin,
      pendingAssets,
      downloadedAssets,
      drainAssets
    );
  }

  syncProgress.phase = "finalizing";
  bumpPercent(95);

  const validation = validateUiCacheIntegrity(UI_CACHE_STAGING);
  const stagingOk = validation.ok;
  const missingShells = missingRequiredShells(UI_CACHE_STAGING);
  const missingDynamic = missingRequiredDynamicShells(UI_CACHE_STAGING);
  const syncedAt = new Date().toISOString();

  if (!stagingOk) {
    const reason =
      validation.errors[0] ||
      (missingShells.length > 0
        ? `UI sync incomplete — missing shells: ${missingShells.join(", ")}`
        : missingDynamic.length > 0
          ? `UI sync incomplete — missing dynamic: ${missingDynamic.join(", ")}`
          : "UI sync incomplete — integrity check failed");
    console.warn(`[LocalBridge] ${reason}`);
    if (validation.errors.length > 1) {
      for (const line of validation.errors.slice(1, 5)) {
        console.warn(`[LocalBridge]   · ${line}`);
      }
    }
    rimraf(UI_CACHE_STAGING);
    const prevValidation = validateUiCacheIntegrity(UI_CACHE_DIR);
    if (previousOk && prevValidation.ok) {
      if (opts.setMeta) await opts.setMeta("ui_cache_ok", "1");
      return { ok: true, origin: appOrigin, keptPrevious: true, warning: reason };
    }
    if (opts.setMeta) await opts.setMeta("ui_cache_ok", "0");
    return { ok: false, error: reason, errors: validation.errors };
  }

  rimraf(UI_CACHE_PREV);
  if (fs.existsSync(UI_CACHE_DIR)) {
    try {
      fs.renameSync(UI_CACHE_DIR, UI_CACHE_PREV);
    } catch {
      rimraf(UI_CACHE_DIR);
    }
  }
  try {
    fs.renameSync(UI_CACHE_STAGING, UI_CACHE_DIR);
  } catch (err) {
    if (fs.existsSync(UI_CACHE_PREV) && !fs.existsSync(UI_CACHE_DIR)) {
      fs.renameSync(UI_CACHE_PREV, UI_CACHE_DIR);
    }
    throw err;
  }
  rimraf(UI_CACHE_PREV);
  ensureUiCacheDir();

  if (opts.setMeta) {
    await opts.setMeta("ui_cache_origin", appOrigin);
    await opts.setMeta("ui_cache_synced_at", syncedAt);
    await opts.setMeta("ui_cache_ok", "1");
    const publishedBuildId = discoverBuildIdFromStaging(UI_CACHE_DIR);
    if (publishedBuildId) {
      await opts.setMeta("ui_cache_build_id", publishedBuildId);
    }
  }

  console.log(
    `[LocalBridge] UI cache published permanently: pages=${pageOk} assets=${assetOk} nextFiles=${countNextStaticFiles(UI_CACHE_DIR)}`
  );
  console.log(`[LocalBridge] Dynamic route templates: ${dynamicTemplates.join(", ") || "none"}`);
  const missOptional = UI_DYNAMIC_ROUTES_OPTIONAL.filter(
    (pattern) => !resolveUiFileIn(UI_CACHE_DIR, patternToTemplatePath(pattern))
  );
  if (missOptional.length > 0) {
    console.warn(
      `[LocalBridge] Optional print templates not cached (print still works from open invoices): ${missOptional.join(", ")}`
    );
  }

  return {
    ok: true,
    origin: appOrigin,
    downloaded: pageOk,
    assets: assetOk,
    failures,
    dynamicTemplates,
    syncedAt,
    published: true,
  };
}

/** Incremental fetch: missing shells + chunk graph into live ui_cache (no full staging swap). */
async function prefetchUiRoutes(appOrigin, routePaths, opts = {}) {
  const rootDir = opts.rootDir || UI_CACHE_DIR;
  ensureUiCacheDir();
  const origin = normalizeAppOrigin(appOrigin);
  if (!origin) {
    return { ok: false, error: "APP_ORIGIN not set" };
  }
  const paths = [];
  for (const raw of routePaths || []) {
    if (typeof raw !== "string" || !raw.startsWith("/")) continue;
    let p = raw.split("?")[0] || "/";
    if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);
    paths.push(p);
  }
  const uniquePaths = [...new Set(paths)];
  if (uniquePaths.length === 0) {
    return { ok: false, error: "No routes to prefetch" };
  }

  const pendingAssets = [];
  const downloadedAssets = new Set();
  let shellsFetched = 0;
  let shellAttempts = 0;

  for (const route of uniquePaths) {
    shellAttempts += 1;
    const hadShell = Boolean(resolveUiFileIn(rootDir, route));
    try {
      const result = await downloadToCacheWithRetry(rootDir, origin, route, 2);
      if (result.ok) {
        if (!hadShell) shellsFetched += 1;
        for (const a of result.assets) pendingAssets.push(a);
      }
    } catch {
      // continue other routes
    }
  }

  const drainAssets = async () => {
    while (pendingAssets.length > 0) {
      const assetPath = pendingAssets.shift();
      if (downloadedAssets.has(assetPath)) continue;
      downloadedAssets.add(assetPath);
      try {
        const result = await downloadToCache(rootDir, origin, assetPath);
        if (result.ok) {
          for (const a of result.assets) {
            if (!downloadedAssets.has(a)) pendingAssets.push(a);
          }
        }
      } catch {
        // ignore
      }
    }
  };

  await drainAssets();

  for (let round = 0; round < 3; round += 1) {
    const missing = listMissingReferencedAssets(rootDir, uniquePaths);
    if (missing.length === 0) break;
    for (const assetPath of missing) {
      if (!downloadedAssets.has(assetPath)) pendingAssets.push(assetPath);
    }
    await drainAssets();
  }

  const stillMissingAssets = listMissingReferencedAssets(rootDir, uniquePaths);
  const stillMissingShells = uniquePaths.filter(
    (r) => !resolveUiFileIn(rootDir, r)
  );

  return {
    ok: stillMissingShells.length === 0 && stillMissingAssets.length === 0,
    origin,
    routesRequested: uniquePaths.length,
    shellsFetched,
    shellAttempts,
    assetsTouched: downloadedAssets.size,
    stillMissingShells,
    stillMissingAssets: stillMissingAssets.slice(0, 30),
  };
}

function resolveUiFile(urlPathname) {
  ensureUiCacheDir();
  return resolveUiFileIn(UI_CACHE_DIR, urlPathname);
}

function contentTypeFor(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  const map = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".gif": "image/gif",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".ico": "image/x-icon",
    ".txt": "text/plain; charset=utf-8",
    ".map": "application/json",
  };
  return map[ext] || "application/octet-stream";
}

/** Static App Router segments — must not be treated as document UUIDs. */
const RESERVED_DYNAMIC_IDS = new Set(["new", "returns", "edit", "print"]);

function dynamicIdSegmentReserved(pattern, segment) {
  if (!RESERVED_DYNAMIC_IDS.has(segment)) return false;
  const pSegs = pattern.split("/").filter(Boolean);
  // /sales/:id, /purchase/:id, /payments/:id
  if (pSegs.length === 2 && pSegs[1].startsWith(":")) return true;
  // /sales/returns/:id, /purchase/returns/:id — "new" is /…/returns/new
  if (
    pSegs.length === 3 &&
    pSegs[1] === "returns" &&
    pSegs[2].startsWith(":") &&
    segment === "new"
  ) {
    return true;
  }
  return false;
}

function matchDynamicRoute(urlPathname) {
  let p = urlPathname.split("?")[0] || "/";
  if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);
  const segs = p.split("/").filter(Boolean);

  for (const pattern of UI_DYNAMIC_ROUTES) {
    const pSegs = pattern.split("/").filter(Boolean);
    if (pSegs.length !== segs.length) continue;

    let ok = true;
    const params = [];
    for (let i = 0; i < pSegs.length; i += 1) {
      if (pSegs[i].startsWith(":")) {
        if (!/^[\w\-.~%]+$/.test(segs[i])) {
          ok = false;
          break;
        }
        if (dynamicIdSegmentReserved(pattern, segs[i])) {
          ok = false;
          break;
        }
        params.push(segs[i]);
      } else if (pSegs[i] !== segs[i]) {
        ok = false;
        break;
      }
    }
    if (!ok) continue;

    const tplFile = resolveUiFile(patternToTemplatePath(pattern));
    if (tplFile) return { file: tplFile, params };
  }
  return null;
}

function dynamicTemplatePathForUrl(urlPathname) {
  let p = urlPathname.split("?")[0] || "/";
  if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);
  const segs = p.split("/").filter(Boolean);
  for (const pattern of UI_DYNAMIC_ROUTES) {
    const pSegs = pattern.split("/").filter(Boolean);
    if (pSegs.length !== segs.length) continue;
    let ok = true;
    for (let i = 0; i < pSegs.length; i += 1) {
      if (pSegs[i].startsWith(":")) {
        if (
          !/^[\w\-.~%]+$/.test(segs[i]) ||
          dynamicIdSegmentReserved(pattern, segs[i])
        ) {
          ok = false;
          break;
        }
      } else if (pSegs[i] !== segs[i]) {
        ok = false;
        break;
      }
    }
    if (ok) {
      return patternToTemplatePath(pattern);
    }
  }
  return null;
}

function createUiCacheMiddleware() {
  return function uiCacheMiddleware(req, res, next) {
    if (req.method !== "GET" && req.method !== "HEAD") return next();
    if (req.path.startsWith("/api/")) return next();

    // Next.js image optimizer URL: serve the original cached image (ignore w/q)
    if (req.path === "/_next/image") {
      const raw = req.query && req.query.url;
      if (typeof raw === "string" && raw.startsWith("/") && !raw.startsWith("//")) {
        const imgFile = resolveUiFile(raw.split("?")[0]);
        if (imgFile) {
          res.setHeader("Content-Type", contentTypeFor(imgFile));
          res.setHeader("Cache-Control", "no-cache");
          return res.sendFile(imgFile);
        }
      }
      return res.status(404).type("text").send("Image not in ui_cache");
    }

    const file = resolveUiFile(req.path);
    if (!file) {
      let normalizedPath = req.path.split("?")[0] || "/";
      if (normalizedPath !== "/" && normalizedPath.endsWith("/")) {
        normalizedPath = normalizedPath.slice(0, -1);
      }

      // Detail screens like /sales/<uuid>: serve THAT route's cached template only.
      const dyn = matchDynamicRoute(req.path);
      if (dyn) {
        let html = fs.readFileSync(dyn.file, "utf8");
        if (dyn.params[0]) {
          html = html.split(DYNAMIC_PLACEHOLDER).join(dyn.params[0]);
        }
        res.setHeader("Content-Type", "text/html; charset=utf-8");
        res.setHeader("Cache-Control", "no-cache");
        return res.send(html);
      }
      const missingTpl = dynamicTemplatePathForUrl(normalizedPath);
      if (missingTpl) {
        res.status(503).setHeader("Content-Type", "text/html; charset=utf-8");
        return res.send(
          `<!DOCTYPE html><html><body style="font-family:system-ui;padding:2rem;max-width:32rem;margin:auto"><h1>Detail page not in local UI store</h1><p>Missing cached template <code>${missingTpl}</code> (for URL <code>${normalizedPath}</code>).</p><p>While online, run <code>wait-for-bridge.ps1 -FullSetup</code> and wait until <code>/api/ui-progress</code> shows <code>ready:true</code>.</p><p><a href="/sales/new">New sale</a> · <a href="/login">Login</a></p></body></html>`
        );
      }
      // Never answer a missing asset with HTML (breaks JS/CSS parsing and React hydration)
      const looksLikeAsset =
        req.path.startsWith("/_next/") || /\.[a-z0-9]{2,5}$/i.test(req.path);
      if (looksLikeAsset) {
        return res.status(404).type("text").send("Asset not in ui_cache");
      }

      // NO parent/dashboard HTML fallback — wrong shell = blank screen offline.
      const offline = path.join(UI_CACHE_DIR, "offline.html");
      if (fs.existsSync(offline)) {
        res.status(503).setHeader("Content-Type", "text/html; charset=utf-8");
        return res.sendFile(offline);
      }
      const hint =
        KNOWN_PAGE_PATHS.has(normalizedPath) ||
        matchesDynamicPattern(normalizedPath)
          ? `Page ${normalizedPath} is not in the local UI store. Run FullSetup while online.`
          : "First-time UI sync needed.";
      return res.status(503).type("text").send(hint);
    }

    res.setHeader("Content-Type", contentTypeFor(file));
    res.setHeader("Cache-Control", "no-cache");
    return res.sendFile(file);
  };
}

module.exports = {
  UI_CACHE_DIR,
  UI_ROUTES,
  UI_DYNAMIC_ROUTES,
  REQUIRED_SHELLS,
  UI_CRITICAL_SHELLS: CRITICAL_SHELLS,
  patternToTemplatePath,
  matchesDynamicPattern,
  dynamicTemplatePathForUrl,
  resolveUiFileInCache: resolveUiFileIn,
  listMissingReferencedAssets,
  matchDynamicRoute,
  ensureUiCacheDir,
  normalizeAppOrigin,
  syncUiCache,
  prefetchUiRoutes,
  getSyncProgress,
  resolveUiFile,
  createUiCacheMiddleware,
  hasUsableUiCache,
  hasHardcoreUiCache,
  validateUiCacheIntegrity,
  getUiCacheReadiness,
  missingRequiredShells,
  missingRequiredDynamicShells,
  discoverUiBuildId: discoverBuildIdFromStaging,
};