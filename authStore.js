/**
 * Local credential vault in SQLite (PC Mode).
 * - Password is never stored in plain text (only SHA-256 offline_auth_key from the app).
 * - Session tokens are AES-256-GCM encrypted at rest.
 * Unlock is only useful on 127.0.0.1 (bridge bind).
 */

"use strict";

const crypto = require("crypto");

const AUTH_TABLE = "_local_auth";

function quoteIdent(name) {
  return `"${String(name).replace(/"/g, '""')}"`;
}

async function ensureAuthTable(dbRun) {
  await dbRun(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(AUTH_TABLE)} (
      email TEXT PRIMARY KEY,
      offline_auth_key TEXT NOT NULL,
      session_cipher TEXT NOT NULL,
      session_iv TEXT NOT NULL,
      session_tag TEXT NOT NULL,
      user_json TEXT,
      updated_at TEXT NOT NULL
    )`
  );
}

async function getOrCreateVaultKey(getMeta, setMeta) {
  const existing = await getMeta("auth_vault_key");
  if (existing && /^[0-9a-f]{64}$/i.test(existing)) {
    return Buffer.from(existing, "hex");
  }
  const key = crypto.randomBytes(32);
  await setMeta("auth_vault_key", key.toString("hex"));
  return key;
}

function encryptJson(key, obj) {
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", key, iv);
  const plain = Buffer.from(JSON.stringify(obj), "utf8");
  const enc = Buffer.concat([cipher.update(plain), cipher.final()]);
  const tag = cipher.getAuthTag();
  return {
    cipher: enc.toString("base64"),
    iv: iv.toString("base64"),
    tag: tag.toString("base64"),
  };
}

function decryptJson(key, cipherB64, ivB64, tagB64) {
  const decipher = crypto.createDecipheriv(
    "aes-256-gcm",
    key,
    Buffer.from(ivB64, "base64")
  );
  decipher.setAuthTag(Buffer.from(tagB64, "base64"));
  const dec = Buffer.concat([
    decipher.update(Buffer.from(cipherB64, "base64")),
    decipher.final(),
  ]);
  return JSON.parse(dec.toString("utf8"));
}

/**
 * @param {{ dbRun: Function, dbGet: Function, getMeta: Function, setMeta: Function }} db
 */
async function saveLocalAuth(db, payload) {
  const email = String(payload.email || "")
    .trim()
    .toLowerCase();
  const offlineAuthKey = String(payload.offline_auth_key || "");
  const session = payload.session;
  if (!email || !offlineAuthKey || !session?.access_token) {
    throw new Error("email, offline_auth_key, and session are required");
  }

  await ensureAuthTable(db.dbRun);
  const key = await getOrCreateVaultKey(db.getMeta, db.setMeta);
  const sealed = encryptJson(key, {
    access_token: session.access_token,
    refresh_token: session.refresh_token || "",
    expires_at: session.expires_at ?? null,
    user: session.user || null,
  });

  const now = new Date().toISOString();
  await db.dbRun(
    `INSERT INTO ${quoteIdent(AUTH_TABLE)}
      (email, offline_auth_key, session_cipher, session_iv, session_tag, user_json, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(email) DO UPDATE SET
      offline_auth_key = excluded.offline_auth_key,
      session_cipher = excluded.session_cipher,
      session_iv = excluded.session_iv,
      session_tag = excluded.session_tag,
      user_json = excluded.user_json,
      updated_at = excluded.updated_at`,
    [
      email,
      offlineAuthKey,
      sealed.cipher,
      sealed.iv,
      sealed.tag,
      session.user ? JSON.stringify(session.user) : null,
      now,
    ]
  );
  return { ok: true, email, updated_at: now };
}

/**
 * Verify offline_auth_key and return decrypted session (or null).
 */
async function unlockLocalAuth(db, email, offlineAuthKey) {
  const normalized = String(email || "")
    .trim()
    .toLowerCase();
  const keyHash = String(offlineAuthKey || "");
  if (!normalized || !keyHash) return null;

  await ensureAuthTable(db.dbRun);
  const row = await db.dbGet(
    `SELECT * FROM ${quoteIdent(AUTH_TABLE)} WHERE email = ?`,
    [normalized]
  );
  if (!row) return null;

  // Constant-time compare
  const a = Buffer.from(String(row.offline_auth_key));
  const b = Buffer.from(keyHash);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
    return null;
  }

  const vaultKey = await getOrCreateVaultKey(db.getMeta, db.setMeta);
  const session = decryptJson(
    vaultKey,
    row.session_cipher,
    row.session_iv,
    row.session_tag
  );
  return {
    email: normalized,
    session,
    updated_at: row.updated_at,
  };
}

async function clearLocalAuth(db, email) {
  await ensureAuthTable(db.dbRun);
  if (email) {
    await db.dbRun(`DELETE FROM ${quoteIdent(AUTH_TABLE)} WHERE email = ?`, [
      String(email).trim().toLowerCase(),
    ]);
  } else {
    await db.dbRun(`DELETE FROM ${quoteIdent(AUTH_TABLE)}`);
  }
  return { ok: true };
}

async function listLocalAuthEmails(db) {
  await ensureAuthTable(db.dbRun);
  const rows = await db.dbAll(
    `SELECT email, updated_at FROM ${quoteIdent(AUTH_TABLE)} ORDER BY updated_at DESC`
  );
  return rows || [];
}

module.exports = {
  AUTH_TABLE,
  ensureAuthTable,
  saveLocalAuth,
  unlockLocalAuth,
  clearLocalAuth,
  listLocalAuthEmails,
};
