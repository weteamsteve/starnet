/* Host-only transaction. No tool, HTTP route, or implicit grant is registered here.
   The caller must own route admission, provide a durable journal, and supply a
   durable idempotent enqueue port. Ports are synchronous to serialize commits
   within the station process. Journal records must not be pruned while replayable. */
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
const { writeFileDurable } = require('../durable-write.js');
const sha = value => createHash('sha256').update(value).digest('hex');
const ID = /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,159}$/;

function makeQueueCommit({ load, save, bindingFor, enqueueOnce, trustedProject = () => true, io = fs }) {
  function commit(origin, receipt) {
    if (!origin || origin.surface !== 'scheduled-line' || !ID.test(origin.lineId || '') || !ID.test(origin.agentId || '')) {
      throw new Error('invalid host origin');
    }
    if (!receipt || typeof receipt.id !== 'string' || !ID.test(receipt.id) || typeof receipt.text !== 'string' ||
        !receipt.text.trim() || Buffer.byteLength(receipt.text) > 65536 || receipt.text.includes('\0')) {
      throw new Error('invalid queue receipt');
    }
    const { lineId, agentId } = origin;
    const key = sha(JSON.stringify([lineId, receipt.id]));
    let row = load(key);
    if (row && (row.text !== receipt.text || row.agentId !== agentId)) throw new Error('receipt ID conflict');
    const persist = next => { save(key, next); row = next; };
    if (!row) persist({ id: receipt.id, text: receipt.text, lineId, agentId, state: 'pending' });
    if (row.state === 'dispatched') return { status: 'duplicate', runId: row.runId };
    const verified = verify(row, row.state !== 'committed');
    if (!verified) return { status: 'denied' };
    if (row.state !== 'committed') persist({ ...row, ...verified.pin, state: 'committed' });
    const admitted = enqueueOnce({ key: 'queue-commit:' + key, lineId: row.nextLineId, receiptId: row.id, text: row.text });
    if (!admitted || !ID.test(admitted.runId || '')) throw new Error('durable dispatch not acknowledged');
    persist({ ...row, state: 'dispatched', runId: admitted.runId });
    return { status: 'dispatched', runId: admitted.runId };
  }

  function verify(row, create = false) {
    const { lineId, agentId } = row;
    const key = sha(JSON.stringify([lineId, row.id]));
    const binding = bindingFor(lineId);
    if (!binding || binding.lineId !== lineId || binding.agentId !== agentId || !path.isAbsolute(binding.queuePath || '') ||
        !path.isAbsolute(binding.projectPath || '') || !ID.test(binding.nextLineId || '')) return null;
    const absolute = path.resolve(binding.queuePath);
    const real = io.realpathSync.native(absolute);
    const root = io.realpathSync.native(binding.projectPath);
    const relative = path.relative(root, real);
    const info = io.lstatSync(absolute);
    if (real !== absolute || !trustedProject(root) || !relative || relative === '..' || relative.startsWith('..' + path.sep) || path.isAbsolute(relative) ||
        !info.isFile() || info.nlink !== 1) return null;
    const pin = { target: real, nextLineId: binding.nextLineId };
    if (binding.nextDockId) Object.assign(pin, { nextDockId: binding.nextDockId, nextAgentId: binding.nextAgentId });
    if (row.target && Object.keys(pin).some(k => row[k] !== pin[k])) return null;
    // A single encoded Markdown comment carries no arbitrary Markdown structure.
    // Reconciliation tests an exact whole line and fails closed on conflicts.
    const prefix = '<!-- starnet-receipt:' + key + ':';
    const payload = Buffer.from(JSON.stringify({ id: row.id, text: row.text }), 'utf8').toString('base64');
    const marker = prefix + payload + ' -->';
    const found = text => text.split(/\r?\n/).filter(line => line.startsWith(prefix));
    const current = io.readFileSync(real, 'utf8');
    const entries = found(current);
    if (entries.length && (entries.length !== 1 || entries[0] !== marker)) throw new Error('queue receipt conflict');
    if (!entries.length) {
      if (!create) throw new Error('verified receipt missing from queue');
      // Pin the first authorized target before any change, including when the
      // queue write lands but the committed journal write does not.
      if (!row.target) save(key, { ...row, ...pin });
      writeFileDurable({ fs: io, path, mode: info.mode & 0o777 }, real, current + '\n' + marker + '\n');
    }
    const verified = found(io.readFileSync(real, 'utf8'));
    if (verified.length !== 1 || verified[0] !== marker) throw new Error('queue readback failed');
    return { pin };
  }
  return { commit, verify };
}
module.exports = { makeQueueCommit };
