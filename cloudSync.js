"use strict";

const { isCounterLocalLane } = require("./counterLane");

/** Cloud-first RPC (userClient.rpc) — off in counter local lane. */
function laneAllowsCloudFirstRpc(lane) {
  return !isCounterLocalLane(lane);
}

/** Scheduled / API pull — bat / forcePull / repair only in local lane. */
function laneAllowsTablePull(lane, { forcePull = false, forceRepair = false } = {}) {
  if (forcePull || forceRepair) return true;
  return !isCounterLocalLane(lane);
}

/** 2-minute cron sync — skipped entirely in local lane. */
function skipScheduledSyncCycle(lane, trigger, { forcePull = false } = {}) {
  return isCounterLocalLane(lane) && !forcePull && trigger === "cron";
}

function skipBackgroundCloudSync(lane) {
  return isCounterLocalLane(lane);
}

module.exports = {
  laneAllowsCloudFirstRpc,
  laneAllowsTablePull,
  skipScheduledSyncCycle,
  skipBackgroundCloudSync,
};