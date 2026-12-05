import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setupHarness, waitUntil, loadState, task, slowTopology, waitForPhase } from './helpers.js';
import type { TestHarness } from './helpers.js';

let harness: TestHarness | null = null;
afterEach(async () => {
  await harness?.cleanup();
  harness = null;
});

test('滚动发布：并行上限与入口最低可用数同时约束切换节奏', async () => {
  // 目标跨两个入口：a,b 属 entry-orders（4 成员/最低 3，最多 1 台同时不可用），
  // e,f 属 entry-billing（4 成员/最低 2，允许 2 台同时不可用）。并行额度给到 4，
  // 额度永不构成约束，首批形态完全由各入口余量决定。
  harness = await setupHarness({
    topology: slowTopology(),
    targets: ['inst-a', 'inst-b', 'inst-e', 'inst-f'],
    parallel: 4,
  });
  harness.runWorker();

  // 严格按目标顺序调度：a 进入在途后，b 被 entry-orders 余量挡住，
  // 排在后面的 e、f 不插队（分批发布的排队语义）
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return ['stopping', 'stopped', 'starting'].includes(task(s, 'inst-a').status);
  });
  let s = await loadState(harness.store);
  assert.equal(task(s, 'inst-b').status, 'queued');
  assert.ok(task(s, 'inst-b').waitingReason!.includes('entry-orders'));
  assert.equal(task(s, 'inst-e').status, 'queued');
  assert.ok(task(s, 'inst-e').waitingReason!.includes('排队'));

  // 发布全程采样：在途不超过并行额度；每个入口的在服成员不低于其最低可用数
  const sampler = (async () => {
    for (;;) {
      const snap = await loadState(harness!.store);
      const inflight = snap.tasks.filter((t) =>
        ['stopping', 'stopped', 'starting', 'stuck'].includes(t.status),
      ).length;
      assert.ok(inflight <= 4, `并行在途 ${inflight} 超过上限 4`);
      const live = await harness!.client.listInstances();
      const availableOf = (members: string[]): number =>
        members.filter((m) => live.find((x) => x.id === m)?.status === 'in_service').length;
      assert.ok(availableOf(['inst-a', 'inst-b', 'inst-c', 'inst-d']) >= 3, 'entry-orders 可用数低于 3');
      assert.ok(availableOf(['inst-c', 'inst-d', 'inst-e', 'inst-f']) >= 2, 'entry-billing 可用数低于 2');
      if (snap.phase === 'complete') return;
      await new Promise((r) => setTimeout(r, 40));
    }
  })();

  // a 完成释放余量后，b 才能进入；最终四台全部完成
  await sampler;
  s = await loadState(harness.store);
  assert.equal(s.phase, 'complete');
  assert.ok(s.tasks.every((t) => t.status === 'done'));

  // 发布期间入口继续提供服务，响应带实际处理实例与生效版本
  const q = await harness.client.queryEntry('entry-billing');
  assert.ok(q.servedBy.startsWith('inst-'));
  assert.match(q.activeVersion, /^v[12]$/);
  assert.ok(q.availableMembers.length >= 2);

  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'complete');
  assert.ok(finalState.tasks.every((t) => t.status === 'done'));

  const instances = await harness.client.listInstances();
  for (const id of ['inst-a', 'inst-b', 'inst-e', 'inst-f']) {
    assert.equal(instances.find((x) => x.id === id)!.activeVersion, 'v2', `${id} 未生效 v2`);
  }
  // 非目标实例版本不变
  assert.equal(instances.find((x) => x.id === 'inst-c')!.activeVersion, 'v1');
  assert.equal(instances.find((x) => x.id === 'inst-d')!.activeVersion, 'v1');
});

test('入口最低可用数优先于并行额度：minAvailable 卡住时队首阻塞，后续不插队', async () => {
  // entry-search 只有 a/e 两个成员且 minAvailable=1，任一时刻最多停 1 台
  harness = await setupHarness({
    topology: slowTopology(),
    targets: ['inst-a', 'inst-e'],
    parallel: 2, // 额度允许 2 台并行，但入口余量只允许 1 台
  });
  harness.runWorker();

  // 等第一台进入在途（慢时序下该窗口持续约 600ms，足够稳定观察）
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return ['stopping', 'stopped', 'starting'].includes(task(s, 'inst-a').status);
  });
  const s = await loadState(harness.store);
  // 额度允许 2 台并行，但 entry-search 余量只允许 1 台：inst-e 必须排队
  assert.equal(task(s, 'inst-e').status, 'queued');
  assert.ok(
    task(s, 'inst-e').waitingReason!.includes('entry-search'),
    `实际等待原因: ${task(s, 'inst-e').waitingReason}`,
  );
  const inflight = s.tasks.filter((t) => ['stopping', 'stopped', 'starting'].includes(t.status)).length;
  assert.equal(inflight, 1);

  await waitForPhase(harness.store, 'complete');
  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'complete');
});

test('等待原因可查：被门限阻塞的排队任务带明确原因', async () => {
  harness = await setupHarness({
    topology: slowTopology(),
    targets: ['inst-a', 'inst-b', 'inst-c'],
    parallel: 1,
  });
  harness.runWorker();
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return task(s, 'inst-b').status === 'queued' && !!task(s, 'inst-b').waitingReason;
  });
  const s = await loadState(harness.store);
  const reason = task(s, 'inst-b').waitingReason!;
  assert.ok(
    reason.includes('并行重启已达上限') || reason.includes('entry-orders') || reason.includes('排队'),
    `实际等待原因: ${reason}`,
  );
  await waitForPhase(harness.store, 'complete');
});
