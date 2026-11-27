"use strict";

const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

function isIsoDateString(value) {
  if (value == null) return false;
  return ISO_DATE_RE.test(String(value).trim().slice(0, 10));
}

/** Calendar date in local timezone as YYYY-MM-DD (bridge business days). */
function toLocalISODate(d = new Date()) {
  const dt = d instanceof Date ? d : new Date(d);
  if (Number.isNaN(dt.getTime())) return "";
  const y = dt.getFullYear();
  const m = String(dt.getMonth() + 1).padStart(2, "0");
  const day = String(dt.getDate()).padStart(2, "0");
  return `${y}-${m}-${day}`;
}

function normalizeDate(d) {
  if (d == null || d === "") return "";
  if (d instanceof Date) return toLocalISODate(d);
  const s = String(d).trim();
  if (ISO_DATE_RE.test(s.slice(0, 10))) return s.slice(0, 10);
  const parsed = new Date(s);
  if (!Number.isNaN(parsed.getTime())) return toLocalISODate(parsed);
  return s.slice(0, 10);
}

module.exports = {
  ISO_DATE_RE,
  isIsoDateString,
  toLocalISODate,
  normalizeDate,
};