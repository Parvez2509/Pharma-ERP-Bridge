/**
 * Signed httpOnly cookie — staff unlocked this PC (password verified via vault).
 * API auth can use the gate without the browser sending a Supabase JWT.
 */

"use strict";

const crypto = require("crypto");

const COOKIE_NAME = "pharma_bridge_gate";
const GATE_TTL_MS = 30 * 24 * 60 * 60 * 1000;

function parseCookies(header) {
  const out = {};
  if (!header || typeof header !== "string") return out;
  for (const part of header.split(";")) {
    const idx = part.indexOf("=");
    if (idx < 0) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    if (key) out[key] = decodeURIComponent(val);
  }
  return out;
}

async function getGateHmacKey(getMeta, setMeta) {
  const existing = await getMeta("bridge_gate_hmac_key");
  if (existing && /^[0-9a-f]{64}$/i.test(existing)) {
    return Buffer.from(existing, "hex");
  }
  const key = crypto.randomBytes(32);
  await setMeta("bridge_gate_hmac_key", key.toString("hex"));
  return key;
}

async function signGatePayload(getMeta, setMeta, email) {
  const normalized = String(email || "").trim().toLowerCase();
  const payload = {
    email: normalized,
    exp: Date.now() + GATE_TTL_MS,
  };
  const key = await getGateHmacKey(getMeta, setMeta);
  const body = Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
  const sig = crypto.createHmac("sha256", key).update(body).digest("base64url");
  return `${body}.${sig}`;
}

async function verifyGateToken(getMeta, setMeta, token) {
  if (!token || typeof token !== "string") return null;
  const parts = token.split(".");
  if (parts.length !== 2) return null;
  const [body, sig] = parts;
  const key = await getGateHmacKey(getMeta, setMeta);
  const expected = crypto.createHmac("sha256", key).update(body).digest("base64url");
  const a = Buffer.from(sig);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try {
    const json = JSON.parse(Buffer.from(body, "base64url").toString("utf8"));
    if (!json?.email || !json?.exp) return null;
    if (Date.now() > Number(json.exp)) return null;
    return String(json.email).trim().toLowerCase();
  } catch {
    return null;
  }
}

function readGateEmailFromRequest(req, getMeta, setMeta) {
  const cookies = parseCookies(req.headers.cookie);
  const token = cookies[COOKIE_NAME];
  if (!token) return Promise.resolve(null);
  return verifyGateToken(getMeta, setMeta, token);
}

async function appendGateSetCookie(res, getMeta, setMeta, email) {
  const value = await signGatePayload(getMeta, setMeta, email);
  const maxAge = Math.floor(GATE_TTL_MS / 1000);
  const piece = `${COOKIE_NAME}=${encodeURIComponent(value)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}`;
  const prev = res.getHeader("Set-Cookie");
  if (!prev) {
    res.setHeader("Set-Cookie", piece);
  } else if (Array.isArray(prev)) {
    res.setHeader("Set-Cookie", [...prev, piece]);
  } else {
    res.setHeader("Set-Cookie", [String(prev), piece]);
  }
}

function appendGateClearCookie(res) {
  const piece = `${COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0`;
  res.setHeader("Set-Cookie", piece);
}

module.exports = {
  COOKIE_NAME,
  GATE_TTL_MS,
  parseCookies,
  readGateEmailFromRequest,
  appendGateSetCookie,
  appendGateClearCookie,
};
