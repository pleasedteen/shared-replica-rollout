import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setupHarness, waitUntil, loadState, task, fastTopology, waitForPhase } from './helpers.js';
import type { TestHarness } from './helpers.js';

let harness: TestHarness | null = null;
afterEach(async () => {
  await harness?.cleanup();
  harness = null;
});

test('启动卡住的实例持续占用额度与入口余量；额度和余量够时其他实例继续切换', async () => {
  // inst-d 被夹具配置为启动卡住
  harness = await setupHarness({
    topology: fastTopology({ faults: { stuckStartInstances: ['inst-d'] } }),
    targets: ['inst-a', 'inst-b', 'inst-c', 'inst-d'],
    parallel: 2,
  });
  harness.runWorker();

  // 等 inst-d 被调度并卡住
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return task(s, 'inst-d').status === 'stuck';
  }, 8000);

  const stuckState = await loadState(harness.store);
  const stuckTask = task(stuckState, 'inst-d');
  assert.equal(stuckTask.lastObservedStatus, 'stuck_starting');
  assert.ok(stuckTask.waitingReason!.includes('启动卡住'));

  // 夹具确认 inst-d 确实没有恢复在服，入口查询不会把请求交给它
  const stuckInst = await harness.client.getInstance('inst-d');
  assert.equal(stuckInst.status, 'stuck_starting');
  const ordersQuery = await harness.client.queryEntry('entry-orders');
  assert.ok(!ordersQuery.availableMembers.includes('inst-d'));
  assert.ok(ordersQuery.availableMembers.length >= 3);

  // inst-d 一直占着 1 个并行额度；其余 3 台在剩余额度下全部完成
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return ['inst-a', 'inst-b', 'inst-c'].every((id) => task(s, id).status === 'done');
  }, 10_000);

  const midState = await loadState(harness.store);
  assert.equal(task(midState, 'inst-d').status, 'stuck');
  assert.ok(midState.tasks.filter((t) => t.status === 'done').length === 3);

  // 解除故障：卡住的实例继续启动并完成，发布收敛
  await harness.client.clearStuck('inst-d');
  await waitForPhase(harness.store, 'complete');

  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'complete');
  assert.equal(task(finalState, 'inst-d').status, 'done');
  const instD = await harness.client.getInstance('inst-d');
  assert.equal(instD.activeVersion, 'v2');
});

test('卡住实例占满并行额度时，其他实例必须等待，故障解除后自动继续', async () => {
  harness = await setupHarness({
    topology: fastTopology({ faults: { stuckStartInstances: ['inst-a'] } }),
    targets: ['inst-a', 'inst-b'],
    parallel: 1, // 单额度被 inst-a 占满
  });
  harness.runWorker();

  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return task(s, 'inst-a').status === 'stuck';
  }, 8000);

  // inst-b 无法开始：额度被占
  await new Promise((r) => setTimeout(r, 400));
  let s = await loadState(harness.store);
  assert.equal(task(s, 'inst-b').status, 'queued');
  assert.ok(task(s, 'inst-b').waitingReason!.includes('并行重启已达上限'));

  await harness.client.clearStuck('inst-a');
  await waitForPhase(harness.store, 'complete');
  s = await loadState(harness.store);
  assert.equal(s.phase, 'complete');
  assert.equal(task(s, 'inst-b').status, 'done');
});
