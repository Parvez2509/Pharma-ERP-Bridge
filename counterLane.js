"use strict";

const crypto = require("crypto");

const MODE_META = "counter_lane_mode";
const TOKEN_META = "counter_session_token";

/** Billing counter default: local-only RPC (no cloud-first on each save). */
const DEFAULT_LANE = "local";

async function getCounterLane(getMeta) {
  const v = String((await getMeta(MODE_META)) || DEFAULT_LANE).trim();
  return v === "sync-push" ? "sync-push" : "local";
}

async function setCounterLane(setMeta, lane) {
  const next = lane === "sync-push" ? "sync-push" : "local";
  await setMeta(MODE_META, next);
  return next;
}

function isCounterLocalLane(lane) {
  return lane !== "sync-push";
}

async function ensureCounterSessionToken(getMeta, setMeta) {
  let token = await getMeta(TOKEN_META);
  if (!token || !String(token).trim()) {
    token = crypto.randomBytes(24).toString("hex");
    await setMeta(TOKEN_META, token);
  }
  return String(token);
}

async function verifyCounterBearer(getMeta, authHeader) {
  const stored = await getMeta(TOKEN_META);
  if (!stored) return false;
  const token =
    authHeader && authHeader.startsWith("Bearer ")
      ? authHeader.slice(7).trim()
      : "";
  return token.length > 0 && token === String(stored);
}

module.exports = {
  MODE_META,
  TOKEN_META,
  DEFAULT_LANE,
  getCounterLane,
  setCounterLane,
  isCounterLocalLane,
  ensureCounterSessionToken,
  verifyCounterBearer,
};