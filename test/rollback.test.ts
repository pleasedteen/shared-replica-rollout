import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setupHarness, waitUntil, loadState, task, fastTopology, slowTopology } from './helpers.js';
import type { TestHarness } from './helpers.js';

let harness: TestHarness | null = null;
afterEach(async () => {
  await harness?.cleanup();
  harness = null;
});

test('回退：取消未开始的正向切换，已完成实例恢复到各自发布前版本', async () => {
  // 让各实例发布前版本不同，验证“各自的发布前版本”而不是写死回退目标
  const topology = slowTopology();
  topology.instances.forEach((i, idx) => {
    i.initialVersion = idx % 2 === 0 ? 'v1' : 'v1-hotfix';
  });
  harness = await setupHarness({
    topology,
    targets: ['inst-a', 'inst-b', 'inst-c'],
    parallel: 1,
  });
  const worker = harness.runWorker();

  // 用暂停制造稳定窗口：a 已完成、b 在途、c 尚未开始
  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return task(s, 'inst-a').status === 'done'
      && ['stopping', 'stopped', 'starting'].includes(task(s, 'inst-b').status)
      && task(s, 'inst-c').status === 'queued';
  }, 10_000);
  await harness.engine.pause();
  // 已在途的 b 继续恢复到 v2（暂停不拦截恢复）
  await waitUntil(async () => task(await loadState(harness!.store), 'inst-b').status === 'done', 10_000);
  const preRollback = await loadState(harness.store);
  assert.equal(task(preRollback, 'inst-c').status, 'queued');

  // 回退：c 未开始应被取消，a、b 已受影响应回到各自的发布前版本
  await harness.engine.rollback();
  await worker;

  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'rolled_back');
  assert.equal(task(finalState, 'inst-a').status, 'rolled_back');
  assert.equal(task(finalState, 'inst-b').status, 'rolled_back');
  assert.equal(task(finalState, 'inst-c').status, 'cancelled');

  const live = await harness.client.listInstances();
  const byId = new Map(live.map((i) => [i.id, i]));
  assert.equal(byId.get('inst-a')!.activeVersion, 'v1');
  assert.equal(byId.get('inst-b')!.activeVersion, 'v1-hotfix');
  assert.equal(byId.get('inst-c')!.activeVersion, 'v1'); // 未开始的实例从未被改动
  assert.ok(live.every((i) => i.status === 'in_service'));

  // 回退期间入口查询始终可用
  const q = await harness.client.queryEntry('entry-orders');
  assert.ok(q.availableMembers.length >= 3);
});

test('回退重启同样遵守并行上限与入口最低可用数', async () => {
  harness = await setupHarness({
    topology: fastTopology(),
    targets: ['inst-a', 'inst-b'],
    parallel: 1,
  });
  const worker = harness.runWorker();

  await waitUntil(async () => {
    const s = await loadState(harness!.store);
    return s.tasks.every((t) => t.status === 'done');
  }, 10_000);

  await harness.engine.rollback();

  // 回退推进过程中采样：并行度 1 时最多 1 台不在服
  let sawInflight = false;
  for (let i = 0; i < 12; i++) {
    const s = await loadState(harness.store);
    const inflight = s.tasks.filter((t) =>
      ['rollback_stopping', 'rollback_stopped', 'rollback_starting'].includes(t.status),
    ).length;
    if (inflight > 0) {
      sawInflight = true;
      assert.ok(inflight <= 1);
    }
    const live = await harness.client.listInstances();
    const ordersAvailable = live.filter(
      (x) => x.status === 'in_service' && ['inst-a', 'inst-b', 'inst-c', 'inst-d'].includes(x.id),
    ).length;
    assert.ok(ordersAvailable >= 3);
    await new Promise((r) => setTimeout(r, 30));
  }
  assert.ok(sawInflight, '应观察到回退在途任务');

  await worker;
  const finalState = await loadState(harness.store);
  assert.equal(finalState.phase, 'rolled_back');
});

test('回退过程中入口仍把请求交给可用成员并返回真实生效版本', async () => {
  harness = await setupHarness({
    topology: fastTopology(),
    targets: ['inst-a', 'inst-b'],
    parallel: 1,
  });
  const worker = harness.runWorker();
  await waitUntil(async () => (await loadState(harness!.store)).tasks.every((t) => t.status === 'done'), 10_000);
  await harness.engine.rollback();

  let sawV2 = false;
  let sawV1 = false;
  while (true) {
    const s = await loadState(harness.store);
    const q = await harness.client.queryEntry('entry-orders');
    if (q.activeVersion === 'v2') sawV2 = true;
    if (q.activeVersion === 'v1') sawV1 = true;
    if (s.phase === 'rolled_back') break;
    await new Promise((r) => setTimeout(r, 25));
  }
  assert.ok(sawV2, '回退推进中应能查到仍在 v2 的成员处理请求');
  assert.ok(sawV1, '回退完成后应能查到 v1 成员处理请求');
  await worker;
});
