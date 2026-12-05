'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { writeFileDurable } = require('../durable-write.js');
const { makeQueueCommit } = require('./queue-commit.js');

// Launch configuration identifies managed lines independently of their revocable grant.
function makeScheduledQueueCommit({ lineId, inline = false, bindingFile, stateDir, routeFor, send, startedRun, trustedProject, stopped, warn = () => {} }) {
  const journal = path.join(stateDir, 'scheduled-queue-receipts.json');
  const outbox = path.join(stateDir, 'scheduled-queue-outbox.json');
  function read(file) {
    try { return new Map(JSON.parse(fs.readFileSync(file, 'utf8'))); }
    catch (e) { if (e.code !== 'ENOENT') throw e; return new Map(); }
  }
  function put(file, key, value) {
    const rows = read(file);
    rows.set(key, value);
    writeFileDurable({ fs, path, mode: 0o600 }, file, JSON.stringify([...rows]));
  }
  function bindingFor(rec) {
    if (stopped() || !bindingFile || rec.lineId !== lineId) return null;
    let binding;
    try { binding = JSON.parse(fs.readFileSync(bindingFile, 'utf8')); }
    catch (e) { if (e.code === 'ENOENT') return null; throw e; }
    if (!binding || (!!rec.inline !== inline)) return null;
    return routeFor(rec, binding) === binding.nextLineId ? binding : null;
  }
  function transaction(rec, start) {
    return makeQueueCommit({
      load: key => read(journal).get(key),
      save: (key, row) => put(journal, key, { ...row, rec, start }),
      bindingFor: () => bindingFor(rec),
      trustedProject,
      enqueueOnce: job => {
        const prior = read(outbox).get(job.key);
        const jobId = 'job-qc' + job.key.slice('queue-commit:'.length, 'queue-commit:'.length + 22);
        const binding = bindingFor(rec);
        if (!binding) throw new Error('queue route no longer authorized');
        if (!prior) put(outbox, job.key, { ...job, jobId, rec, start, ...(rec.inline ? {
          nextAgentId: binding.nextAgentId, nextDockId: binding.nextDockId
        } : {}) });
        return { runId: jobId }; // durable admission ID, not proof of a run
      }
    });
  }
  function validContext(rec, start) {
    return !!(lineId && rec && rec.lineId === lineId && start && start.origin === 'routine' &&
      start.start === rec.entryRunId && rec.streamId === 'cron-' + rec.entryRunId && !rec.partial && !rec.unapproved);
  }
  function authorizeDispatch(admission) {
    if (!admission || !validContext(admission.rec, admission.start) || !!admission.rec.inline !== inline) return false;
    if (admission.rec.inline) {
      const binding = bindingFor(admission.rec);
      if (!binding || binding.nextAgentId !== admission.nextAgentId || binding.nextDockId !== admission.nextDockId) return false;
    }
    const row = read(journal).get(admission.key.slice('queue-commit:'.length));
    return !!(row && row.state === 'dispatched' && row.runId === admission.jobId &&
      transaction(admission.rec, admission.start).verify(row));
  }
  function drain() {
    if (!lineId || stopped()) return;
    for (const row of read(journal).values()) {
      if (row.state === 'dispatched' || !validContext(row.rec, row.start) || !!row.rec.inline !== inline) continue;
      try { transaction(row.rec, row.start).commit({ surface: 'scheduled-line', lineId, agentId: row.rec.agentId }, row); }
      catch (e) { warn('[scheduled queue] receipt remains pending: ' + (e.code || e.message)); }
    }
    for (const admission of read(outbox).values()) {
      if (admission.startedRunId || !!admission.rec.inline !== inline) continue;
      try {
        const runId = startedRun(admission);
        if (runId) put(outbox, admission.key, { ...admission, startedRunId: runId });
        else if (authorizeDispatch(admission)) send(admission);
      } catch (e) { warn('[scheduled queue] dispatch remains pending: ' + (e.code || e.message)); }
    }
  }
  function accept(rec, start) {
    if (!lineId || rec.lineId !== lineId || !start || start.origin !== 'routine' ||
        start.start !== rec.entryRunId || rec.streamId !== 'cron-' + rec.entryRunId) return null;
    if (rec.partial || rec.unapproved) return { ok: false, code: 'queue_unapproved' };
    let receipt;
    try { receipt = JSON.parse(rec.text); }
    catch (_) { return { ok: false, code: 'queue_invalid_receipt' }; }
    let result;
    try { result = transaction(rec, start).commit({ surface: 'scheduled-line', lineId, agentId: rec.agentId }, receipt); }
    catch (e) { warn('[scheduled queue] receipt commit blocked: ' + (e.code || e.message)); return { ok: false, code: 'queue_commit_blocked' }; }
    if (result.status !== 'denied') drain();
    return { ok: result.status !== 'denied', code: 'queue_' + result.status };
  }
  function onScheduledShipment(rec, start) {
    return !inline ? accept(rec, start) : null;
  }
  function onScheduledEntry(rec, start) {
    return inline ? accept({ ...rec, inline: true }, start) : null;
  }
  return { onScheduledShipment, onScheduledEntry, authorizeDispatch, drain };
}

module.exports = { makeScheduledQueueCommit };
