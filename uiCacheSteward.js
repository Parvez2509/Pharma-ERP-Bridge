/**
 * UI cache steward — route coverage, offline readiness, prioritized prefetch plans.
 * Works with ui_cache/ on disk; does not talk to Supabase.
 */

"use strict";

const {
  UI_CACHE_DIR,
  UI_ROUTES,
  UI_DYNAMIC_ROUTES,
  REQUIRED_SHELLS,
  UI_CRITICAL_SHELLS,
  patternToTemplatePath,
  matchesDynamicPattern,
  dynamicTemplatePathForUrl,
  resolveUiFileInCache,
  listMissingReferencedAssets,
  getUiCacheReadiness,
  validateUiCacheIntegrity,
  missingRequiredShells,
  missingRequiredDynamicShells,
  discoverUiBuildId,
  prefetchUiRoutes,
  normalizeAppOrigin,
} = require("./uiCache");

/** Progressive download tiers (counter-first). */
const STEWARD_PACKS = {
  critical: {
    label: "Counter daily",
    description: "Login, dashboard, sales/purchase entry, new payment",
    routes: [...UI_CRITICAL_SHELLS],
  },
  billing: {
    label: "Billing week",
    description: "Critical + stock list, payments, returns entry",
    routes: [
      ...UI_CRITICAL_SHELLS,
      "/stock",
      "/payments",
      "/sales/returns",
      "/sales/returns/new",
      "/purchase/returns",
      "/purchase/returns/new",
    ],
  },
  operations: {
    label: "Operations",
    description: "Masters, import, expenses",
    routes: [
      "/items",
      "/units",
      "/parties",
      "/expenses",
      "/import",
      "/import/items",
      "/import/parties",
      "/import/units",
    ],
  },
  reports: {
    label: "Reports & settings",
    description: "Reports suite and admin settings",
    routes: UI_ROUTES.filter(
      (p) =>
        p.startsWith("/reports") ||
        p.startsWith("/settings") ||
        p.startsWith("/import/")
    ),
  },
  dynamic: {
    label: "Detail & print templates",
    description: "Cold-open URLs with ids in the path",
    routes: UI_DYNAMIC_ROUTES.map((p) => patternToTemplatePath(p)),
  },
};

function normalizeUiPath(raw) {
  if (typeof raw !== "string" || !raw.trim()) return "/";
  let p = raw.trim().split("#")[0].split("?")[0] || "/";
  if (!p.startsWith("/")) p = `/${p}`;
  if (p !== "/" && p.endsWith("/")) p = p.slice(0, -1);
  return p;
}

function isStaticKnownRoute(p) {
  return UI_ROUTES.some((r) => {
    if (r.includes(".")) return r === p;
    return r === p;
  });
}

function isAssetPath(p) {
  return (
    p.startsWith("/_next/") ||
    p.startsWith("/icons/") ||
    p === "/manifest.json" ||
    p === "/sw.js" ||
    /\.[a-z0-9]{2,5}$/i.test(p)
  );
}

/**
 * Per-path offline readiness (shell + HTML-referenced chunks on disk).
 */
function assessRoute(urlPath, rootDir = UI_CACHE_DIR) {
  const path = normalizeUiPath(urlPath);
  const buildId = discoverUiBuildId(rootDir);

  if (isAssetPath(path)) {
    const cached = Boolean(resolveUiFileInCache(rootDir, path));
    return {
      path,
      kind: "asset",
      buildId,
      shellCached: cached,
      readyForOffline: cached,
      missingAssets: cached ? [] : [path],
      notes: cached ? null : "Static asset not in ui_cache",
    };
  }

  const templatePath = dynamicTemplatePathForUrl(path);
  const isDynamic = matchesDynamicPattern(path);
  const shellPath = isDynamic ? templatePath : path;
  const shellCached = shellPath
    ? Boolean(resolveUiFileInCache(rootDir, shellPath))
    : Boolean(resolveUiFileInCache(rootDir, path));

  const scanRoutes = [];
  if (shellPath) scanRoutes.push(shellPath);
  else if (shellCached) scanRoutes.push(path);
  if (isStaticKnownRoute(path) && path !== shellPath) scanRoutes.push(path);

  const missingAssets =
    scanRoutes.length > 0
      ? listMissingReferencedAssets(rootDir, [...new Set(scanRoutes)])
      : [];

  let kind = "unknown";
  if (isDynamic) kind = "dynamic";
  else if (isStaticKnownRoute(path)) kind = "static";
  else if (resolveUiFileInCache(rootDir, path)) kind = "cached-extra";

  const readyForOffline =
    shellCached && missingAssets.length === 0 && Boolean(shellPath || path);

  let notes = null;
  if (!shellCached && shellPath) {
    notes = `Missing page shell (template ${shellPath})`;
  } else if (!shellCached) {
    notes = "Missing page shell";
  } else if (missingAssets.length > 0) {
    notes = `${missingAssets.length} referenced chunk(s) not cached`;
  }

  return {
    path,
    kind,
    templatePath: shellPath || null,
    buildId,
    shellCached,
    readyForOffline,
    missingAssets: missingAssets.slice(0, 25),
    missingAssetCount: missingAssets.length,
    notes,
  };
}

function inventoryAllRoutes(rootDir = UI_CACHE_DIR) {
  const staticRoutes = UI_ROUTES.filter(
    (p) => p.startsWith("/") && !p.includes(".")
  );
  const dynamicTemplates = UI_DYNAMIC_ROUTES.map((p) =>
    patternToTemplatePath(p)
  );
  const assetLike = UI_ROUTES.filter((p) => p.includes("."));

  const entries = [];

  for (const route of staticRoutes) {
    entries.push(assessRoute(route, rootDir));
  }
  for (const tpl of dynamicTemplates) {
    entries.push(assessRoute(tpl, rootDir));
  }
  for (const route of assetLike) {
    entries.push(assessRoute(route, rootDir));
  }

  return entries;
}

/**
 * Full coverage report for dashboards, setup, and anti-crash checks.
 */
function getOfflineCoverage(opts = {}) {
  const rootDir = opts.rootDir || UI_CACHE_DIR;
  const readiness = getUiCacheReadiness(rootDir);
  const validation = validateUiCacheIntegrity(rootDir);
  const entries = inventoryAllRoutes(rootDir);

  const ready = entries.filter((e) => e.readyForOffline);
  const notReady = entries.filter((e) => !e.readyForOffline);

  const missShellStatic = missingRequiredShells(rootDir);
  const missShellDynamic = missingRequiredDynamicShells(rootDir);

  return {
    rootDir,
    buildId: discoverUiBuildId(rootDir),
    readiness,
    integrity: {
      ok: validation.ok,
      errors: validation.errors,
      missingAssetsSample: validation.missingAssets,
      buildIds: validation.buildIds,
    },
    totals: {
      routesScanned: entries.length,
      ready: ready.length,
      notReady: notReady.length,
      percentReady:
        entries.length > 0
          ? Math.round((ready.length / entries.length) * 100)
          : 0,
    },
    missingRequiredShells: missShellStatic,
    missingRequiredDynamicShells: missShellDynamic,
    notReadyRoutes: notReady.map((e) => ({
      path: e.path,
      kind: e.kind,
      notes: e.notes,
      missingAssetCount: e.missingAssetCount,
    })),
    packs: summarizePacks(rootDir),
  };
}

function summarizePacks(rootDir = UI_CACHE_DIR) {
  const out = {};
  for (const [key, pack] of Object.entries(STEWARD_PACKS)) {
    const assessed = pack.routes.map((r) => assessRoute(r, rootDir));
    const missing = assessed.filter((a) => !a.readyForOffline);
    out[key] = {
      label: pack.label,
      description: pack.description,
      total: assessed.length,
      ready: assessed.length - missing.length,
      missing: missing.map((m) => m.path),
      complete: missing.length === 0,
    };
  }
  return out;
}

/** Safe to navigate offline? (for app preflight before router.push) */
function canOpenOffline(urlPath, rootDir = UI_CACHE_DIR) {
  const assessment = assessRoute(urlPath, rootDir);
  if (assessment.readyForOffline) {
    return { ok: true, path: assessment.path, assessment };
  }
  return {
    ok: false,
    path: assessment.path,
    reason: assessment.notes || "Not cached for offline",
    assessment,
    prefetchHint: planPrefetchForPath(urlPath),
  };
}

/** Routes to pass to prefetchUiRoutes for one user navigation target. */
function planPrefetchForPath(urlPath) {
  const path = normalizeUiPath(urlPath);
  const routes = new Set();
  routes.add(path);

  const tpl = dynamicTemplatePathForUrl(path);
  if (tpl) routes.add(tpl);

  if (isStaticKnownRoute(path)) {
    for (const pack of Object.values(STEWARD_PACKS)) {
      if (pack.routes.includes(path)) {
        for (const r of pack.routes) routes.add(r);
        break;
      }
    }
  }

  return [...routes];
}

function listMissingForPack(packName, rootDir = UI_CACHE_DIR) {
  const pack = STEWARD_PACKS[packName];
  if (!pack) return null;
  return pack.routes.filter((r) => !assessRoute(r, rootDir).readyForOffline);
}

function recommendPrefetchPlan(rootDir = UI_CACHE_DIR) {
  const order = ["critical", "billing", "dynamic", "operations", "reports"];
  const steps = [];
  for (const key of order) {
    const missing = listMissingForPack(key, rootDir);
    if (!missing || missing.length === 0) continue;
    steps.push({
      pack: key,
      label: STEWARD_PACKS[key].label,
      routes: missing,
      count: missing.length,
    });
  }
  return steps;
}

async function runStewardPrefetch(appOrigin, options = {}) {
  const origin = normalizeAppOrigin(appOrigin);
  if (!origin) {
    return { ok: false, error: "APP_ORIGIN not set" };
  }

  let routes = [];
  if (typeof options.path === "string") {
    routes = planPrefetchForPath(options.path);
  } else if (typeof options.pack === "string") {
    const missing = listMissingForPack(options.pack);
    if (missing === null) {
      return { ok: false, error: `Unknown pack: ${options.pack}` };
    }
    routes = missing;
  } else if (Array.isArray(options.routes)) {
    routes = options.routes;
  } else if (options.allMissing) {
    const cov = getOfflineCoverage();
    routes = cov.notReadyRoutes.map((r) => r.path);
  } else {
    const plan = recommendPrefetchPlan();
    routes = plan[0]?.routes || [];
  }

  if (routes.length === 0) {
    return { ok: true, message: "Nothing to prefetch", routesRequested: 0 };
  }

  const result = await prefetchUiRoutes(origin, routes, {
    rootDir: options.rootDir,
  });
  const after = routes.map((r) => assessRoute(r, options.rootDir));
  return {
    ...result,
    plan: routes,
    after: after.map((a) => ({
      path: a.path,
      readyForOffline: a.readyForOffline,
      notes: a.notes,
    })),
  };
}

module.exports = {
  STEWARD_PACKS,
  normalizeUiPath,
  assessRoute,
  getOfflineCoverage,
  canOpenOffline,
  planPrefetchForPath,
  recommendPrefetchPlan,
  listMissingForPack,
  runStewardPrefetch,
};
