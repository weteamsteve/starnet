'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
for (const key of Object.keys(process.env)) {
  if (!/^(systemroot|windir|temp|tmp|comspec|pathext|os|systemdrive)$/i.test(key)) delete process.env[key];
}
const { SidecarFixture } = require('./helpers/sidecar-fixture.js');
const { floorOf, publishFloor } = require('./helpers/saved-floor.js');

const receipt = { id: 'IO-SYNTH-TWO-STAGE-001', text: 'Synthetic measurement only; no live action.' };
const contents = '# Synthetic queue\n';
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(read, label) {
  const end = Date.now() + 30000;
  while (Date.now() < end) {
    const value = await read();
    if (value) return value;
    await sleep(200);
  }
  throw new Error('Timed out: ' + label);
}
const readMarkers = file => fs.readFileSync(file, 'utf8').split(/\r?\n/)
  .map(line => /^<!-- starnet-receipt:[a-f0-9]+:([^ ]+) -->$/.exec(line)).filter(Boolean)
  .map(match => JSON.parse(Buffer.from(match[1], 'base64').toString('utf8')));

// Production topology, not a production profile: INBOX → Staff Manager → Prophecy → OUTBOX.
// A reviewer seeing only a terminal packet (without a verified queue commit) is a failure.
test('actual two-stage timer: denied and stopped retention, commit before review, restart and replay', { timeout: 330000 }, async () => {
  let queuePath;
  const calls = [];
  const models = ['staff-fixture', 'review-fixture'];
  let truncated = false;
  const provider = http.createServer((req, res) => {
    if (!req.url.includes('/chat/completions')) {
      res.setHeader('content-type', 'application/json');
      return res.end(JSON.stringify({ data: models.map(id => ({ id, context_length: 16000 })) }));
    }
    let raw = '';
    req.on('data', chunk => { raw += chunk; });
    req.on('end', () => {
      const { model } = JSON.parse(raw);
      calls.push({ model, markers: readMarkers(queuePath) });
      const content = model === models[0] ? JSON.stringify(receipt) : 'Synthetic review completed.';
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: ' + JSON.stringify({ choices: [{ delta: { content }, finish_reason: truncated ? 'length' : 'stop' }], usage: { prompt_tokens: 10, completion_tokens: 10 } }) + '\n\ndata: [DONE]\n\n');
    });
  });
  await new Promise(resolve => provider.listen(0, '127.0.0.1', resolve));
  const fixture = SidecarFixture.create({ prefix: 'scheduled-queue-two-stage-', timeoutMs: 90000, env: {
    STARNET_CRON_TICK_MS: '400', CUSTOM_OPENAI_KEY: 'fixture-only',
    CUSTOM_OPENAI_BASE_URL: 'http://127.0.0.1:' + provider.address().port + '/v1'
  } });
  try {
    for (const key of ['HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'TEMP', 'TMP']) fixture.env[key] = fixture.profile;
    const projectPath = fs.realpathSync.native(fs.mkdtempSync(path.join(fixture.profile, 'project-')));
    queuePath = path.join(projectPath, 'synthetic.md');
    fs.writeFileSync(queuePath, contents);
    const lineId = 'line-p184';
    const bindingFile = path.join(fixture.profile, 'owner-binding.json');
    fixture.env.STARNET_SCHEDULED_QUEUE_LINE = lineId;
    fixture.env.STARNET_SCHEDULED_QUEUE_MODE = 'inline';
    fixture.env.STARNET_SCHEDULED_QUEUE_BINDING = bindingFile;
    const binding = { lineId, agentId: 'foreman', dockId: 'p186', projectPath, queuePath,
      nextLineId: lineId, nextAgentId: 'agent', nextDockId: 'p187' };
    const originalEntry = fixture.entry;
    fixture.entry = path.join(fixture.profile, 'crash-fixture.cjs');
    fs.writeFileSync(fixture.entry, `
      const mod = require(${JSON.stringify(require.resolve('../sidecar/routing/scheduled-queue-commit.js'))});
      const original = mod.makeScheduledQueueCommit;
      mod.makeScheduledQueueCommit = opts => {
        if (process.env.QUEUE_FIXTURE_CUT === 'before-send') opts.send = () => process.exit(91);
        if (process.env.QUEUE_FIXTURE_CUT === 'before-ack') {
          opts.startedRun = () => null;
          const send = opts.send; let offered = false;
          opts.send = row => { if (offered) return false; offered = true; return send(row); };
        }
        return original(opts);
      };
      require(${JSON.stringify(originalEntry)});
    `);
    function rows(kind) {
      try { return JSON.parse(fs.readFileSync(path.join(fixture.workspace, 'scheduled-queue-' + kind + '.json'), 'utf8')).map(p => p[1]); }
      catch (e) { if (e.code === 'ENOENT') return []; throw e; }
    }
    fs.writeFileSync(path.join(fixture.workspace, 'cron.armed.json'), JSON.stringify({ version: 1, armed: true }));
    await fixture.start({ QUEUE_FIXTURE_CUT: 'before-send' });
    const agents = ['foreman', 'agent'].map((agentId, i) => ({ agentId, name: agentId, provider: 'custom', model: models[i], system: 'Synthetic fixture only. Do not use tools.' }));
    assert.equal((await fixture.json('POST', '/api/roster', { agents, updatedAt: Date.now() })).status, 200);
    assert.equal((await fixture.deskJson('POST', '/api/projects/bless', { path: projectPath })).status, 200);
    const props = [
      { id: 'p184', t: 'intake', lineId, x: 0 },
      { id: 'p186', t: 'bay', x: 4, agentId: 'foreman' },
      { id: 'p187', t: 'bay', x: 7, agentId: 'agent' },
      { id: 'fixture-outbox', t: 'outbox', x: 10 }
    ].map(prop => ({ ...prop, y: 0, w: 1, h: 1 }));
    const { plan } = await publishFloor(fixture, floorOf({ props, belts: [1, 2, 3, 5, 6, 8, 9].map(x => ({ x, y: 0, dir: 'E' })) }));
    assert.equal(Object.keys(plan.sendTo || {}).length, 0);
    async function schedule(name) {
      const routine = await fixture.json('POST', '/api/cron', { name, agentId: 'foreman', runsLine: true,
        schedule: 'in 1s', prompt: 'Return the fixture receipt. No tools or live actions.' });
      assert.equal(routine.status, 200, JSON.stringify(routine.body));
      assert.equal(routine.body.job.runsLine, true);
      return routine.body.job.id;
    }
    const runs = async agent => (await fixture.json('GET', '/api/runs?agent=' + agent + '&limit=10')).body.runs || [];
    async function pending() {
      const row = rows('receipts')[0];
      assert.equal(row?.state, 'pending');
      assert.deepEqual({ id: row.id, text: row.text }, receipt);
      assert.equal(fs.readFileSync(queuePath, 'utf8'), contents);
      assert.equal(rows('outbox').length, 0);
      assert.equal((await runs('agent')).length, 0);
    }
    const routine = await schedule('Synthetic two-stage check');
    await until(() => rows('receipts').length, 'pending receipt without binding');
    await pending();
    fs.writeFileSync(bindingFile, JSON.stringify({ ...binding, nextDockId: 'wrong-dock' }));
    await sleep(1000);
    await pending();
    assert.equal((await fixture.json('POST', '/api/halt', {})).status, 200);
    fs.writeFileSync(bindingFile, JSON.stringify(binding));
    await fixture.restart({ QUEUE_FIXTURE_CUT: 'before-send' });
    assert.equal((await fixture.json('GET', '/api/halt')).body.halted, true);
    await sleep(1000);
    await pending();
    // Resume ticks synchronously: the injected crash can cut the HTTP reply.
    const resume = await fixture.json('POST', '/api/cron/arm', { enabled: true }).catch(e => e);
    await until(() => fixture.child.exitCode === 91, 'crash after commit before dispatch');
    assert.ok(resume.status === 200 || resume instanceof TypeError, JSON.stringify(resume.body));
    assert.deepEqual(readMarkers(queuePath), [receipt]);
    assert.equal(calls.length, 1);
    await fixture.restart({ QUEUE_FIXTURE_CUT: 'before-ack' });
    const downstream = await until(async () => (await runs('agent')).find(r => r.reason === 'done'), 'actual reviewer terminal record');
    assert.equal(rows('outbox')[0].startedRunId, undefined);
    await fixture.crash();
    await fixture.start();
    await until(() => rows('outbox')[0]?.startedRunId === downstream.runId, 'acknowledge original reviewer after restart');
    const staff = await runs('foreman'), reviewer = await runs('agent');
    console.log(JSON.stringify({ routine, staff: staff.map(r => ({ run: r.runId, line: r.lineId, dock: r.dockId })),
      reviewer: reviewer.map(r => ({ run: r.runId, line: r.lineId, dock: r.dockId })), calls, finalMarkers: readMarkers(queuePath) }));
    assert.equal(staff.length, 1);
    assert.equal(staff[0].lineId, lineId);
    assert.equal(staff[0].dockId, 'p186');
    assert.equal(reviewer.length, 1);
    assert.notEqual(reviewer[0].runId, staff[0].runId);
    assert.equal(reviewer[0].lineId, lineId);
    assert.equal(reviewer[0].dockId, 'p187');
    assert.deepEqual(calls, [{ model: models[0], markers: [] }, { model: models[1], markers: [receipt] }]);
    assert.deepEqual(readMarkers(queuePath), [receipt]);
    await schedule('Explicit duplicate replay');
    await until(async () => (await runs('foreman')).length === 2, 'duplicate producer finished');
    await sleep(1000);
    assert.equal((await runs('agent')).length, 1);
    assert.equal(rows('outbox').length, 1);
    assert.deepEqual(readMarkers(queuePath), [receipt]);
    // A provider that ends early produced no trustworthy completion receipt.
    truncated = true;
    await schedule('Truncated worker output');
    const incomplete = await until(async () => (await runs('foreman')).find(r => r.outcome === 'cut_short' || r.finishReason === 'length'), 'cut-short producer outcome');
    assert.ok(incomplete.runId);
    await sleep(1000);
    assert.equal((await runs('agent')).length, 1);
    assert.equal(rows('receipts').length, 1);
    assert.equal(calls.filter(c => c.model === models[1]).length, 1);
    assert.deepEqual(readMarkers(queuePath), [receipt]);
    console.log(JSON.stringify({ duplicateReviewerStarts: 1, incomplete: incomplete.runId, incompleteOutcome: incomplete.outcome }));
  } catch (e) {
    console.error(fixture.output().slice(-9000));
    throw e;
  } finally {
    await fixture.dispose();
    provider.close();
  }
});
