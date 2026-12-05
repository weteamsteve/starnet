'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
// SidecarFixture inherits process.env; start from OS essentials only. The fixture
// supplies scratch profile, workspace, dynamic port, and a synthetic provider.
for (const key of Object.keys(process.env)) {
  if (!/^(systemroot|windir|temp|tmp|comspec|pathext|os|systemdrive)$/i.test(key)) delete process.env[key];
}
const { SidecarFixture } = require('./helpers/sidecar-fixture.js');
const { floorOf, publishFloor } = require('./helpers/saved-floor.js');
const Pipeline = require('../frontend/app/pipeline.js');
const receipt = { id: 'IO-SCHED-SYNTH-c4c15bfb', text: 'Synthetic Etsy measurement receipt. No live action.' };
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function awaitValue(read, label) {
  const end = Date.now() + 25000;
  while (Date.now() < end) {
    const value = await read();
    if (value) return value;
    await sleep(200);
  }
  throw new Error('Timed out: ' + label);
}

test('timer → Staff Manager → scoped queue → fresh downstream run, with denial retaining the receipt', { timeout: 330000 }, async () => {
  const calls = [];
  const provider = http.createServer((req, res) => {
    if (!req.url.includes('/chat/completions')) {
      res.setHeader('content-type', 'application/json');
      return res.end(JSON.stringify({ data: ['source-model', 'staff-model', 'next-model'].map(id => ({ id, context_length: 16000 })) }));
    }
    let raw = '';
    req.on('data', chunk => { raw += chunk; });
    req.on('end', () => {
      const body = JSON.parse(raw);
      calls.push(body.model);
      const content = body.model === 'staff-model' ? JSON.stringify(receipt) : 'Synthetic fixture result';
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('data: ' + JSON.stringify({ choices: [{ delta: { content }, finish_reason: 'stop' }], usage: { prompt_tokens: 10, completion_tokens: 10 } }) + '\n\ndata: [DONE]\n\n');
    });
  });
  await new Promise(resolve => provider.listen(0, '127.0.0.1', resolve));
  // Three cold boots on Windows can contend with scanning and slow disk I/O.
  const fixture = SidecarFixture.create({ prefix: 'scheduled-queue-fixture-', timeoutMs: 90000, env: {
    STARNET_CRON_TICK_MS: '400', CUSTOM_OPENAI_KEY: 'fixture-only',
    CUSTOM_OPENAI_BASE_URL: 'http://127.0.0.1:' + provider.address().port + '/v1'
  } });
  for (const key of ['HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'XDG_CONFIG_HOME', 'XDG_DATA_HOME', 'TEMP', 'TMP']) fixture.env[key] = fixture.profile;
  const startProps = [{ id: 'i1', t: 'intake', x: 0 }, { id: 'b1', t: 'bay', x: 4, agentId: 'agent' }, { id: 'b2', t: 'bay', x: 7, agentId: 'foreman' }, { id: 'o1', t: 'outbox', x: 10, sendTo: 'i2' }];
  const nextProps = [{ id: 'i2', t: 'intake', x: 0 }, { id: 'b3', t: 'bay', x: 4, agentId: 'next' }, { id: 'o2', t: 'outbox', x: 7 }];
  const props = [startProps, nextProps].flatMap((row, i) => row.map(p => ({ ...p, y: i * 5, w: 1, h: 1 })));
  const belts = [[1,2,3,5,6,8,9], [1,2,3,5,6]].flatMap((xs, i) => xs.map(x => ({ x, y: i * 5, dir: 'E' })));
  const floor = floorOf({ props, belts });
  const hint = require('./helpers/saved-floor.js').hintFor(floor);
  const plan = require('./helpers/saved-floor.js').planOf(hint);
  const route = Object.values(plan.sendTo || {})[0];
  assert.ok(route, 'fixture has a compiled SEND TO');
  assert.equal(Pipeline.sendToOf(plan, route.fromLine, null, 'o1').toLine, route.toLine);
  const bindingPath = path.join(fixture.profile, 'owner-binding.json');
  fixture.env.STARNET_SCHEDULED_QUEUE_LINE = route.fromLine;
  fixture.env.STARNET_SCHEDULED_QUEUE_BINDING = bindingPath;
  const projectPath = fs.realpathSync.native(fs.mkdtempSync(path.join(fixture.profile, 'project-')));
  const queuePath = path.join(projectPath, 'synthetic.md');
  // Inject only at the fixture boundary. No fault switches in the runtime.
  const entry = fixture.entry;
  fixture.entry = path.join(fixture.profile, 'queue-fixture-entry.cjs');
  const modulePath = require.resolve('../sidecar/routing/scheduled-queue-commit.js');
  fs.writeFileSync(fixture.entry, `
    const mod = require(${JSON.stringify(modulePath)});
    const create = mod.makeScheduledQueueCommit;
    mod.makeScheduledQueueCommit = opts => {
      if (process.env.QUEUE_FIXTURE_CUT === 'before-send') {
        opts.send = () => { process.exit(91); };
      }
      if (process.env.QUEUE_FIXTURE_CUT === 'before-ack') {
        const send = opts.send;
        let offered = false;
        opts.send = row => { if (offered) return false; offered = true; return send(row); };
        opts.startedRun = () => null;
      }
      return create(opts);
    };
    require(${JSON.stringify(entry)});
  `);
  assert.ok(queuePath.startsWith(fs.realpathSync.native(fixture.profile) + path.sep));
  fs.writeFileSync(queuePath, '# Synthetic queue\n');
  fs.writeFileSync(path.join(fixture.workspace, 'cron.armed.json'), JSON.stringify({ version: 1, armed: true }));
  const readRows = name => {
    try { return JSON.parse(fs.readFileSync(path.join(fixture.workspace, name), 'utf8')).map(pair => pair[1]); }
    catch (e) { if (e.code === 'ENOENT') return []; throw e; }
  };
  try {
    await fixture.start({ QUEUE_FIXTURE_CUT: 'before-send' });
    const agents = [['agent', 'source-model'], ['foreman', 'staff-model'], ['next', 'next-model']].map(([agentId, model]) => ({ agentId, model, name: agentId, provider: 'custom', system: 'Synthetic fixture only. Do not use tools.' }));
    assert.equal((await fixture.json('POST', '/api/roster', { agents, updatedAt: Date.now() })).status, 200);
    await publishFloor(fixture, floor);
    const schedule = async name => {
      const r = await fixture.json('POST', '/api/cron', { name, prompt: name + ': return synthetic fixture data only', agentId: 'agent', runsLine: true, schedule: 'in 1s' });
      assert.equal(r.status, 200, JSON.stringify(r.body));
      assert.equal(r.body.job.runsLine, true);
      return r.body.job.id;
    };
    const runs = async agent => (await fixture.json('GET', '/api/runs?agent=' + agent + '&limit=20')).body.runs || [];
    const journal = () => readRows('scheduled-queue-receipts.json');
    const outbox = () => readRows('scheduled-queue-outbox.json');
    const deniedRoutine = await schedule('Denied synthetic write');
    const pending = await awaitValue(() => journal().find(row => row.state === 'pending'), 'durable pending receipt');
    assert.equal(pending.agentId, 'foreman');
    assert.deepEqual({ id: pending.id, text: pending.text }, receipt);
    assert.equal(fs.readFileSync(queuePath, 'utf8'), '# Synthetic queue\n');
    assert.equal(outbox().length, 0);
    assert.equal((await runs('next')).length, 0);
    const deniedStaff = (await runs('foreman'))[0];
    assert.ok(deniedStaff && deniedStaff.runId && deniedStaff.lineId === route.fromLine);
    console.log(JSON.stringify({ deniedRoutine, deniedStaff: deniedStaff.runId, id: pending.id, downstream: 0 }));

    const binding = { lineId: route.fromLine, agentId: 'foreman', projectPath, queuePath, nextLineId: route.toLine };
    assert.equal((await fixture.deskJson('POST', '/api/projects/bless', { path: projectPath })).status, 200);
    fs.writeFileSync(bindingPath, JSON.stringify({ ...binding, agentId: 'next' }));
    await sleep(900);
    assert.deepEqual(journal()[0].text, receipt.text);
    assert.equal(outbox().length, 0);
    assert.equal(fs.readFileSync(queuePath, 'utf8'), '# Synthetic queue\n');
    assert.equal((await runs('next')).length, 0);
    fs.writeFileSync(bindingPath, JSON.stringify(binding));
    await awaitValue(() => fixture.child.exitCode === 91, 'crash after queue commit, before dispatch');
    assert.equal(outbox().length, 1);
    assert.equal(outbox()[0].startedRunId, undefined);
    assert.equal(calls.filter(m => m === 'next-model').length, 0);
    await fixture.restart({ QUEUE_FIXTURE_CUT: 'before-ack' });
    const downstream = await awaitValue(async () => (await runs('next')).find(row => row.reason === 'done'), 'fresh downstream run');
    assert.notEqual(deniedStaff.runId, downstream.runId);
    assert.equal(calls.filter(m => m === 'staff-model').length, 1);
    assert.equal(calls.filter(m => m === 'source-model').length, 1);
    assert.equal(outbox()[0].startedRunId, undefined);
    await fixture.crash();
    await fixture.start();
    await awaitValue(() => outbox()[0].startedRunId === downstream.runId, 'existing downstream acknowledgment');
    await schedule('Explicit synthetic receipt replay');
    await awaitValue(async () => (await runs('foreman')).length === 2, 'replay Staff Manager finished');
    await sleep(900);
    assert.equal((await runs('next')).length, 1);
    assert.equal(calls.filter(m => m === 'next-model').length, 1);
    assert.equal(outbox().length, 1);
    assert.equal(downstream.streamId, outbox()[0].jobId);
    assert.equal(journal()[0].state, 'dispatched');
    const markers = fs.readFileSync(queuePath, 'utf8').split(/\r?\n/).filter(line => line.startsWith('<!-- starnet-receipt:'));
    assert.equal(markers.length, 1);
    assert.deepEqual(JSON.parse(Buffer.from(markers[0].split(':')[2].split(' ')[0], 'base64')), receipt);
    console.log(JSON.stringify({ staff: deniedStaff.runId, downstream: downstream.runId, admission: downstream.streamId, id: receipt.id, queueEntries: markers.length, downstreamStarts: 1 }));
  } catch (error) {
    console.error(fixture.output().slice(-12000));
    throw error;
  } finally {
    await fixture.dispose();
    provider.close();
  }
});
