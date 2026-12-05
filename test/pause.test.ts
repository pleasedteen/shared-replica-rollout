import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setupHarness, waitUntil, loadState, task, fastTopology, waitForPhase } from './helpers.js';
import type { TestHarness } from './helpers.js';

let harness: TestHarness | null = null;
afterEach(async () => {
  await harness?.cleanup();
  harness = null;
});

test('暂停后不再发起新停服，已停服实例继续恢复；继续后接着发布', async () => {
  harness = await setupHarness({
    topology: fastTopology(),
    targets: ['inst-a', 'inst-b', 'inst-c', 'inst-d'],
    parallel: 1,
  });
  harness.runWorker();

  // 等第一台进入在途后暂停
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return ['stopping', 'stopped', 'starting'].includes(task(s, 'inst-a').status);
  });
  await harness.engine.pause();

  // 记录暂停后哪些实例曾经停服：在途的 inst-a 可以自己走完恢复
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return task(s, 'inst-a').status === 'done';
  }, 8000);

  // 暂停期间持续观察：其余实例始终在服且仍是 queued，没有新停服
  for (let i = 0; i < 8; i++) {
    const s = await loadState(harness.store);
    assert.equal(task(s, 'inst-b').status, 'queued');
    assert.equal(task(s, 'inst-c').status, 'queued');
    assert.equal(task(s, 'inst-d').status, 'queued');
    const live = await harness.client.listInstances();
    for (const id of ['inst-b', 'inst-c', 'inst-d']) {
      assert.equal(live.find((x) => x.id === id)!.status, 'in_service');
    }
    await new Promise((r) => setTimeout(r, 40));
  }

  // 发布期间查询服务不中断
  const q = await harness.client.queryEntry('entry-orders');
  assert.ok(q.availableMembers.length >= 3);

  await harness.engine.resume();
  await waitForPhase(harness.store, 'complete');

  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'complete');
  assert.ok(finalState.tasks.every((t) => t.status === 'done'));
});
