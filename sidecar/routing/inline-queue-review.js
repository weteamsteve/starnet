'use strict';

// Private scheduler adapter. No API accepts a receipt or creates a reviewer admission.
function makeInlineQueueReview(d) {
  const active = new Set();
  function route(rec, b) {
    const { lineId, agentId, dockId } = rec;
    const { admit, Pipeline } = d;
    if (b.lineId !== lineId || b.agentId !== agentId || b.dockId !== dockId ||
        b.nextLineId !== lineId || !dockId || !b.nextDockId || !b.nextAgentId || dockId === b.nextDockId) return null;
    if (admit.agentOfDock(dockId) !== agentId || admit.agentOfDock(b.nextDockId) !== b.nextAgentId ||
        admit.lineOfAgent(agentId, dockId) !== lineId || admit.lineOfAgent(b.nextAgentId, b.nextDockId) !== lineId) return null;
    const plan = admit.getPlan();
    if (!plan) return null;
    const layer = Pipeline.dockLayer(plan);
    const source = layer.dockChains[dockId], target = layer.dockChains[b.nextDockId];
    if (!source || !target || source.gated || target.gated || source.next.length !== 1 || target.next.length ||
        admit.fanSiblingsDock(dockId, { lineId }).length || admit.loopGateAfter(agentId, lineId, dockId) ||
        admit.loopGateAfter(b.nextAgentId, lineId, b.nextDockId)) return null;
    const ctx = { lineId, tag: d.tag(rec.text), reach: {} };
    const step = admit.chainPeekDock(dockId, ctx);
    if (!step || step.dockId !== b.nextDockId || step.agentId !== b.nextAgentId) return null;
    const end = { ...ctx, reach: {} };
    if (admit.chainPeekDock(b.nextDockId, end) || !end.reach.outboxId ||
        Pipeline.sendToOf(plan, lineId, b.nextDockId, end.reach.outboxId)) return null;
    return lineId;
  }
  function send(row) {
    if (active.has(row.lineId)) return false;
    active.add(row.lineId);
    Promise.resolve().then(async () => {
      if (!d.authorize(row)) return;
      const cfg = d.config(row.nextAgentId);
      if (!cfg || cfg.ok === false || d.held(cfg)) return;
      const rec = row.rec;
      const prior = d.savedJob(row.jobId);
      if (prior && !d.reopen(row)) return;
      const runner = d.runner();
      const job = runner.open({ id: row.jobId, line: row.lineId, streamId: rec.streamId, entry: 'schedule',
        text: 'Verified scheduled queue receipt ' + row.receiptId });
      const line = await d.runScoped(row.start, () => runner.runLineJob({ job,
        seed: { lineId: rec.lineId, dockId: rec.dockId, agentId: rec.agentId, streamId: rec.streamId,
          runId: rec.entryRunId, entryUsd: rec.entryUsd, entrySpendRecorded: true,
          text: JSON.stringify({ id: row.receiptId, text: row.text }), originalText: 'Review the verified queue receipt. Do not write the queue.' },
        profile: d.profile(row, cfg),
        hop: (h, runHop) => {
          if (h.hop !== 1 || h.from !== rec.agentId || h.fromDock !== rec.dockId || h.agentId !== row.nextAgentId ||
              h.dockId !== row.nextDockId || !d.authorize(row)) {
            return { error: 'The verified queue admission is no longer authorized', stopCode: 'refused' };
          }
          const beforeRun = h.beforeRun;
          h.beforeRun = runId => {
            beforeRun(runId);
            if (!d.savedJob(row.jobId)?.stages?.some(s => s.runId === runId && s.agentId === h.agentId && s.dockId === h.dockId)) {
              throw new Error('Reviewer stage intent did not read back');
            }
          };
          return runHop(h);
        }
      }));
      // Nothing was bought if there is no stage intent. Release the handle and
      // allow a later tick to reconsider a temporarily closed budget or grant.
      const saved = d.savedJob(row.jobId);
      if (!saved?.stages?.length) { runner.forget(job); return; }
      runner.settle(job, { line, output: line.text });
    }).catch(e => d.warn('[scheduled queue] reviewer could not resume: ' + (e.code || e.message)))
      .finally(() => active.delete(row.lineId));
    return true;
  }
  return { route, send };
}

module.exports = { makeInlineQueueReview };