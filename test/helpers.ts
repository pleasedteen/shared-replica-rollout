import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FixtureServer } from '../src/fixture/server.js';
import { Engine } from '../src/deploy/engine.js';
import { FixtureClient } from '../src/deploy/client.js';
import { DeploymentStore } from '../src/deploy/store.js';
import type { Topology } from '../src/shared/types.js';
import type { DeploymentState } from '../src/deploy/types.js';

/** 测试用高速拓扑：毫秒级时序，整组测试可在 80 秒内完成 */
export function fastTopology(overrides?: Partial<Topology>): Topology {
  return {
    instances: [
      { id: 'inst-a', initialVersion: 'v1', drainMs: 60, startMs: 100 },
      { id: 'inst-b', initialVersion: 'v1', drainMs: 60, startMs: 100 },
      { id: 'inst-c', initialVersion: 'v1', drainMs: 60, startMs: 100 },
      { id: 'inst-d', initialVersion: 'v1', drainMs: 60, startMs: 100 },
      { id: 'inst-e', initialVersion: 'v1', drainMs: 60, startMs: 100 },
      { id: 'inst-f', initialVersion: 'v1', drainMs: 60, startMs: 100 },
    ],
    entries: [
      { id: 'entry-orders', members: ['inst-a', 'inst-b', 'inst-c', 'inst-d'], minAvailable: 3 },
      { id: 'entry-billing', members: ['inst-c', 'inst-d', 'inst-e', 'inst-f'], minAvailable: 2 },
      { id: 'entry-search', members: ['inst-a', 'inst-e'], minAvailable: 1 },
    ],
    faults: { stuckStartInstances: [] },
    ...overrides,
  };
}

/** 慢时序拓扑：停服/启动各 300ms，用于稳定观察“排队阻塞”窗口 */
export function slowTopology(overrides?: Partial<Topology>): Topology {
  const topology = fastTopology(overrides);
  topology.instances = topology.instances.map((i) => ({ ...i, drainMs: 300, startMs: 300 }));
  return topology;
}

export interface TestHarness {
  url: string;
  client: FixtureClient;
  stateRoot: string;
  engine: Engine;
  store: DeploymentStore;
  state: DeploymentState;
  /** 注册过的 worker 引擎，cleanup 时统一停止，防止失败用例留下空转循环 */
  workers: Set<Engine>;
  /** 驻留模式启动 worker（complete 后仍接收回退指令） */
  runWorker: () => Promise<void>;
  cleanup: () => Promise<void>;
}

export async function setupHarness(opts: {
  topology?: Topology;
  targets?: string[];
  version?: string;
  parallel?: number;
}): Promise<TestHarness> {
  const topology = opts.topology ?? fastTopology();
  const server = new FixtureServer(topology);
  const port = await server.start(0);
  const url = `http://127.0.0.1:${port}`;

  const stateRoot = await mkdtemp(path.join(tmpdir(), 'reltest-'));
  const state = await Engine.create({
    fixtureUrl: url,
    targetVersion: opts.version ?? 'v2',
    targetInstances: opts.targets ?? topology.instances.map((i) => i.id),
    maxParallel: opts.parallel ?? 2,
    stateRoot,
  });
  const dir = `${stateRoot}/${state.id}`;
  const client = new FixtureClient(url);
  const store = new DeploymentStore(dir);
  const engine = new Engine(client, store, 30);
  const workers = new Set<Engine>([engine]);

  return {
    url,
    client,
    stateRoot,
    engine,
    store,
    state,
    workers,
    /** 测试默认驻留：complete 后仍可在同一 worker 上发起回退 */
    runWorker: () => engine.runWorker(undefined, true),
    cleanup: async () => {
      for (const w of workers) w.shutdown();
      await new Promise((r) => setTimeout(r, 80));
      await server.stop();
      await rm(stateRoot, { recursive: true, force: true });
    },
  };
}

/** 轮询直到断言通过或超时 */
export async function waitUntil(
  pred: () => Promise<boolean> | boolean,
  timeoutMs = 10_000,
  intervalMs = 40,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      if (await pred()) return;
    } catch (err) {
      lastError = err;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`waitUntil 超时${lastError ? `: ${(lastError as Error).message}` : ''}`);
}

export async function loadState(store: DeploymentStore): Promise<DeploymentState> {
  return store.load();
}

/** 等待发布进入指定阶段（驻留 worker 不会在 complete 时自行退出） */
export async function waitForPhase(
  store: DeploymentStore,
  phase: DeploymentState['phase'] | DeploymentState['phase'][],
  timeoutMs = 15_000,
): Promise<DeploymentState> {
  const wanted = Array.isArray(phase) ? phase : [phase];
  await waitUntil(async () => wanted.includes((await store.load()).phase), timeoutMs);
  return store.load();
}

export function task(state: DeploymentState, id: string): DeploymentState['tasks'][number] {
  const t = state.tasks.find((x) => x.instanceId === id);
  if (!t) throw new Error(`任务 ${id} 不存在`);
  return t;
}
