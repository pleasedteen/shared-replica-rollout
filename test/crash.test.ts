import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FixtureServer } from '../src/fixture/server.js';
import { Engine } from '../src/deploy/engine.js';
import { FixtureClient } from '../src/deploy/client.js';
import { DeploymentStore } from '../src/deploy/store.js';
import { fastTopology, waitUntil, task } from './helpers.js';

let fixture: FixtureServer | null = null;
let stateRoot = '';

afterEach(async () => {
  await fixture?.stop();
  fixture = null;
  if (stateRoot) await rm(stateRoot, { recursive: true, force: true });
});

test('worker 在实例已停服/恢复中退出：重启后接手，退出期间查询不中断', async () => {
  const topology = fastTopology();
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  stateRoot = await mkdtemp(path.join(tmpdir(), 'relcrash-'));

  const state = await Engine.create({
    fixtureUrl: url,
    targetVersion: 'v2',
    targetInstances: ['inst-a', 'inst-b', 'inst-c', 'inst-d'],
    maxParallel: 2,
    stateRoot,
  });
  const store = new DeploymentStore(`${stateRoot}/${state.id}`);
  const client = new FixtureClient(url);

  // 第一个 worker：跑一会，在存在在途实例时模拟进程突然退出
  const worker1 = new Engine(client, store, 30);
  const run1 = worker1.runWorker();
  await waitUntil(async () => {
    const s = await store.load();
    return s.tasks.some((t) => ['stopping', 'stopped', 'starting'].includes(t.status));
  });
  worker1.shutdown();
  await run1; // 等当前 tick 落盘后退出，不做任何额外清理

  // worker “退出”期间：夹具仍在服务，查询入口正常响应
  const qDuringOutage = await client.queryEntry('entry-orders');
  assert.ok(qDuringOutage.servedBy.startsWith('inst-'));
  assert.ok(qDuringOutage.availableMembers.length >= 3);

  // 快照里确实留着在途任务
  const snapshot = await store.load();
  assert.ok(snapshot.tasks.some((t) => !['done', 'rolled_back', 'cancelled'].includes(t.status)));

  // 重启 worker（新进程的等价物：新 Engine 实例读取同一份持久化状态）
  const worker2 = new Engine(new FixtureClient(url), store, 30);
  await worker2.runWorker();

  const finalState = await store.load();
  assert.equal(finalState.phase, 'complete');
  assert.ok(finalState.tasks.every((t) => t.status === 'done'));
  const live = await client.listInstances();
  for (const id of ['inst-a', 'inst-b', 'inst-c', 'inst-d']) {
    assert.equal(live.find((x) => x.id === id)!.activeVersion, 'v2');
  }

  // 事件日志包含完整的推进轨迹
  const { readFile } = await import('node:fs/promises');
  const journal = await readFile(`${stateRoot}/${state.id}/events.jsonl`, 'utf8');
  assert.ok(journal.includes('"type":"created"'));
  assert.ok(journal.includes('"type":"stop_requested"'));
  assert.ok(journal.includes('"type":"task_done"'));
});

test('worker 退出时实例最终停在 stopped：接手后自动补发生启动并完成', async () => {
  const topology = fastTopology({
    instances: fastTopology().instances.map((i) =>
      i.id === 'inst-a' ? { ...i, drainMs: 400, startMs: 100 } : i,
    ),
  });
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  stateRoot = await mkdtemp(path.join(tmpdir(), 'relcrash-'));

  const state = await Engine.create({
    fixtureUrl: url,
    targetVersion: 'v2',
    targetInstances: ['inst-a'],
    maxParallel: 1,
    stateRoot,
  });
  const store = new DeploymentStore(`${stateRoot}/${state.id}`);
  const client = new FixtureClient(url);

  // worker 在 stopping 阶段退出：此时启动请求还没发出
  const engine = new Engine(client, store, 20);
  const run = engine.runWorker();
  await waitUntil(async () => task(await store.load(), 'inst-a').status === 'stopping');
  engine.shutdown();
  await run;

  // 夹具按自身时序排空到 stopped，然后一直停在那里（没人发启动）
  await waitUntil(async () => (await client.getInstance('inst-a')).status === 'stopped', 5000);
  const abandoned = await store.load();
  assert.equal(task(abandoned, 'inst-a').status, 'stopping'); // 快照停在退出前的状态

  // 新 worker 接手：对账后应补发启动并完成
  const recovery = new Engine(new FixtureClient(url), store, 20);
  await recovery.runWorker();
  const done = await store.load();
  assert.equal(done.phase, 'complete');
  assert.equal(task(done, 'inst-a').lastConfirmedVersion, 'v2');
  assert.equal((await client.getInstance('inst-a')).status, 'in_service');
});
