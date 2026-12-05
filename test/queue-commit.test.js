'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { makeQueueCommit } = require('../sidecar/routing/queue-commit.js');
const { writeFileDurable } = require('../sidecar/durable-write.js');

test('pending receipt survives denial, interruption at both acknowledgement boundaries, and replay', t => {
  const root = fs.realpathSync.native(fs.mkdtempSync(path.join(os.tmpdir(), 'starnet-queue-')));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const queuePath = path.join(root, 'fixture.md');
  fs.writeFileSync(queuePath, '# Fixture\n');
  function diskMap(name) {
    const file = path.join(root, name);
    const read = () => fs.existsSync(file) ? new Map(JSON.parse(fs.readFileSync(file, 'utf8'))) : new Map();
    return {
      get: key => read().get(key), has: key => read().has(key), values: () => read().values(),
      get size() { return read().size; },
      set(key, value) {
        const rows = read(); rows.set(key, value);
        writeFileDurable({ fs, path }, file, JSON.stringify([...rows]));
      },
    };
  }
  const receipts = diskMap('journal.json'), jobs = diskMap('outbox.json');
  const origin = { surface: 'scheduled-line', lineId: 'line-p184', agentId: 'foreman' };
  const receipt = { id: 'IO-SCHED-SYNTH-c4c15bfb', text: 'synthetic | ready' };
  const valid = { ...origin, projectPath: root, queuePath, nextLineId: 'fixture-next' };
  let binding, fault;
  const commit = () => makeQueueCommit({
    bindingFor: () => binding,
    load: id => receipts.get(id),
    save: (id, row) => {
      if (row.state === fault) throw new Error('injected journal fault');
      receipts.set(id, row);
    },
    enqueueOnce: job => {
      if (!jobs.has(job.key)) jobs.set(job.key, { ...job, runId: 'fixture-run-1' });
      return jobs.get(job.key);
    },
  }).commit(origin, receipt);
  assert.equal(commit().status, 'denied');
  binding = { ...valid, agentId: 'different-agent' };
  assert.equal(commit().status, 'denied');
  assert.equal(fs.readFileSync(queuePath, 'utf8'), '# Fixture\n');
  assert.equal([...receipts.values()][0].text, receipt.text);
  assert.equal(jobs.size, 0);
  const narrowerRoot = path.join(root, 'bound-project');
  fs.mkdirSync(narrowerRoot);
  binding = { ...valid, projectPath: narrowerRoot };
  assert.equal(commit().status, 'denied');
  assert.equal(fs.readFileSync(queuePath, 'utf8'), '# Fixture\n');
  binding = valid;
  fault = 'committed';
  assert.throws(commit, /journal fault/);
  const written = fs.readFileSync(queuePath, 'utf8');
  assert.match(written, /<!-- starnet-receipt:/);
  assert.equal(jobs.size, 0);
  binding = undefined;
  assert.equal(commit().status, 'denied');
  assert.equal(jobs.size, 0);
  binding = valid;
  fault = 'dispatched';
  assert.throws(commit, /journal fault/);
  assert.equal(jobs.size, 1);
  fault = null;
  assert.deepEqual(commit(), { status: 'dispatched', runId: 'fixture-run-1' });
  assert.deepEqual(commit(), { status: 'duplicate', runId: 'fixture-run-1' });
  assert.equal(jobs.size, 1);
  assert.equal(fs.readFileSync(queuePath, 'utf8'), written);
});
