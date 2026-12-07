import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, type ChildProcess } from 'node:child_process';
import { FixtureServer } from '../src/fixture/server.js';
import { Engine } from '../src/deploy/engine.js';
import { FixtureClient } from '../src/deploy/client.js';
import { DeploymentStore } from '../src/deploy/store.js';
import type { DeploymentState, InstanceTask } from '../src/deploy/types.js';
import type { Topology } from '../src/shared/types.js';
import { waitUntil } from './helpers.js';

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

const cliPath = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'cli', 'relctl.ts');
const nodeOptions = ['--import', 'tsx', cliPath];

/** 与引擎 OCCUPYING 同口径的在途任务状态（用于采样并行上限） */
const OCCUPYING_STATUSES = [
  'stopping',
  'stopped',
  'starting',
  'stuck',
  'rollback_stopping',
  'rollback_stopped',
  'rollback_starting',
] as const;

/**
 * 中途回退专用拓扑：
 *  - inst-d 预置“每次启动卡住”故障；
 *  - inst-e 的启动很长，用于稳定捕获“启动在途、待生效版本还是新版”与回退相遇的窗口；
 *  - 各实例发布前版本刻意不同，验证“各自的发布前版本”；
 *  - inst-f 排在队尾，受理时仍 queued，应被直接取消。
 */
function midRollbackTopology(eStartMs = 1600): Topology {
  return {
    instances: [
      { id: 'inst-a', initialVersion: 'v1', drainMs: 40, startMs: 70 },
      { id: 'inst-b', initialVersion: 'v1-hotfix', drainMs: 40, startMs: 70 },
      { id: 'inst-c', initialVersion: 'v1', drainMs: 40, startMs: 70 },
      { id: 'inst-d', initialVersion: 'v1', drainMs: 40, startMs: 120 },
      { id: 'inst-e', initialVersion: 'v1-legacy', drainMs: 40, startMs: eStartMs },
      { id: 'inst-f', initialVersion: 'v1', drainMs: 40, startMs: 70 },
    ],
    entries: [
      { id: 'entry-orders', members: ['inst-a', 'inst-b', 'inst-c', 'inst-d'], minAvailable: 3 },
      { id: 'entry-billing', members: ['inst-c', 'inst-d', 'inst-e', 'inst-f'], minAvailable: 2 },
      { id: 'entry-search', members: ['inst-a', 'inst-e'], minAvailable: 1 },
    ],
    faults: { stuckStartInstances: ['inst-d'] },
  };
}

const EXPECTED_FROM: Record<string, string> = {
  'inst-a': 'v1',
  'inst-b': 'v1-hotfix',
  'inst-c': 'v1',
  'inst-d': 'v1',
  'inst-e': 'v1-legacy',
  'inst-f': 'v1',
};

function taskOf(state: DeploymentState, id: string): InstanceTask {
  const t = state.tasks.find((x) => x.instanceId === id);
  if (!t) throw new Error(`任务 ${id} 不存在`);
  return t;
}

let fixture: FixtureServer | null = null;
let stateRoot = '';
const children: ChildProcess[] = [];

afterEach(async () => {
  for (const child of children) child.kill('SIGKILL');
  children.length = 0;
  await fixture?.stop();
  fixture = null;
  if (stateRoot) await rm(stateRoot, { recursive: true, force: true });
  stateRoot = '';
});

function runCli(args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [...nodeOptions, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    children.push(child);
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => (stdout += d.toString()));
    child.stderr.on('data', (d) => (stderr += d.toString()));
    child.on('error', reject);
    child.on('exit', (code) => resolve({ code: code ?? -1, stdout, stderr }));
  });
}

function spawnWorker(args: string[]): { child: ChildProcess; output: string[]; exit: Promise<number> } {
  const child = spawn(process.execPath, [...nodeOptions, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
  children.push(child);
  const output: string[] = [];
  child.stdout?.on('data', (d) => output.push(d.toString()));
  child.stderr?.on('data', (d) => output.push(d.toString()));
  const exit = new Promise<number>((resolve) => child.on('exit', (code) => resolve(code ?? -1)));
  return { child, output, exit };
}

async function waitChildExit(exit: Promise<number>, timeoutMs: number, label: string): Promise<number> {
  return await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} 未在 ${timeoutMs}ms 内退出`)), timeoutMs);
    void exit.then(
      (code) => {
        clearTimeout(timer);
        resolve(code);
      },
      reject,
    );
  });
}

async function startFixture(topology: Topology): Promise<{ url: string; client: FixtureClient }> {
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  return { url, client: new FixtureClient(url) };
}

/** 门限 + 版本轨迹采样器：返回违例列表、d/e 受理后是否曾以 v2 在服、等待原因样本 */
async function startGateGuard(
  client: FixtureClient,
  store: DeploymentStore,
  maxParallel: number,
): Promise<{
  violations: string[];
  dSawV2AfterAccept: boolean;
  eSawV2AfterAccept: boolean;
  sawRollbackInflight: boolean;
  reasons: string[];
  stop: () => void;
  done: Promise<void>;
}> {
  const violations: string[] = [];
  const reasons: string[] = [];
  let dSawV2 = false;
  let eSawV2 = false;
  let sawInflight = false;
  let stopFlag = false;

  const done = (async () => {
    while (!stopFlag) {
      try {
        const s = await store.load();
        const occ = s.tasks.filter((t) => (OCCUPYING_STATUSES as readonly string[]).includes(t.status)).length;
        if (occ > maxParallel) violations.push(`并行在途 ${occ} 超过上限 ${maxParallel}`);
        const live = await client.listInstances();
        const availableOf = (ids: string[]): number =>
          ids.filter((id) => live.find((i) => i.id === id)?.status === 'in_service').length;
        if (availableOf(['inst-a', 'inst-b', 'inst-c', 'inst-d']) < 3) {
          violations.push(`entry-orders 可用数 ${availableOf(['inst-a', 'inst-b', 'inst-c', 'inst-d'])} < 3`);
        }
        if (availableOf(['inst-c', 'inst-d', 'inst-e', 'inst-f']) < 2) {
          violations.push('entry-billing 可用数低于 2');
        }
        if (availableOf(['inst-a', 'inst-e']) < 1) {
          violations.push('entry-search 可用数低于 1');
        }
        const d = live.find((i) => i.id === 'inst-d');
        const e = live.find((i) => i.id === 'inst-e');
        if (d?.status === 'in_service' && d.activeVersion === 'v2') dSawV2 = true;
        if (e?.status === 'in_service' && e.activeVersion === 'v2') eSawV2 = true;
        if (s.tasks.some((t) => t.status.startsWith('rollback_') && t.status !== 'rolled_back')) {
          sawInflight = true;
        }
        for (const t of s.tasks) if (t.waitingReason) reasons.push(`${t.instanceId}: ${t.waitingReason}`);
      } catch {
        // 采样期间的瞬时读取失败忽略，下一轮继续
      }
      await sleep(25);
    }
  })();

  return {
    violations,
    get dSawV2AfterAccept() {
      return dSawV2;
    },
    get eSawV2AfterAccept() {
      return eSawV2;
    },
    get sawRollbackInflight() {
      return sawInflight;
    },
    reasons,
    stop: () => {
      stopFlag = true;
    },
    done,
  };
}

test('中途回退（进程内精确时序）：卡住/在途启动与回退相遇，受理后 worker 退出、新 worker 接手，首次接流即各自原版，重新摘流守门限', async () => {
  const topology = midRollbackTopology(1600);
  const { url, client } = await startFixture(topology);
  stateRoot = await mkdtemp(path.join(tmpdir(), 'rel-midrb-'));
  const targets = ['inst-a', 'inst-b', 'inst-c', 'inst-d', 'inst-e', 'inst-f'];
  const created = await Engine.create({
    fixtureUrl: url,
    targetVersion: 'v2',
    targetInstances: targets,
    maxParallel: 3,
    stateRoot,
  });
  const store = new DeploymentStore(`${stateRoot}/${created.id}`);

  // 第一个 worker 把发布推到“回退受理窗口”：
  // a/b/c 已用 v2 接流；d 启动卡住；e 启动在途（待生效仍是 v2）；f 尚未开始
  const worker1 = new Engine(client, store, 20);
  const run1 = worker1.runWorker();
  await waitUntil(async () => {
    const s = await store.load();
    return (
      ['inst-a', 'inst-b', 'inst-c'].every((id) => taskOf(s, id).status === 'done')
      && taskOf(s, 'inst-d').status === 'stuck'
      && taskOf(s, 'inst-e').status === 'starting'
      && taskOf(s, 'inst-f').status === 'queued'
    );
  }, 12_000);

  const eAtCatch = await client.getInstance('inst-e');
  assert.equal(eAtCatch.status, 'starting');
  assert.equal(eAtCatch.desiredVersion, 'v2', '窗口时刻 e 的在途启动仍指向新版');
  assert.equal((await client.getInstance('inst-d')).status, 'stuck_starting');

  // 等价于 `rollback --no-wait`：由一个短生命周期的新 Engine（新进程的等价物）
  // 执行受理。受理必须在 d 卡住、e 未就绪时成功落盘并完成归位。
  const acceptor = new Engine(client, store, 20);
  const accepted = await acceptor.rollback();
  assert.equal(accepted.phase, 'rolling_back');
  const acceptedSnap = await store.load();
  assert.equal(acceptedSnap.phase, 'rolling_back');
  assert.equal(taskOf(acceptedSnap, 'inst-f').status, 'cancelled', '未开始的 f 受理时直接取消');
  assert.equal(taskOf(acceptedSnap, 'inst-d').status, 'rollback_starting');
  assert.equal(taskOf(acceptedSnap, 'inst-e').status, 'rollback_starting');
  // 受理即把在途重启的待生效版本改回各自发布前版本（夹具侧不重置重启进度）
  assert.equal((await client.getInstance('inst-d')).desiredVersion, 'v1');
  assert.equal((await client.getInstance('inst-e')).desiredVersion, 'v1-legacy');

  // 受理后旧 worker 退出（模拟发布进程终止），快照保持回退状态
  worker1.shutdown();
  await run1;
  const afterExit = await store.load();
  assert.equal(afterExit.phase, 'rolling_back');
  assert.ok(
    afterExit.tasks.some((t) => ['rollback_pending', 'rollback_starting'].includes(t.status)),
    '退出时仍有回退在途任务',
  );

  // 全程门限 + 版本轨迹采样
  const guard = await startGateGuard(client, store, 3);

  // 新 worker 凭同一份快照接手；随后解除 d 的卡住故障，制造“卡住恢复与回退相遇”
  const worker2 = new Engine(new FixtureClient(url), store, 20);
  const run2 = worker2.runWorker();
  await sleep(150);
  await client.clearStuck('inst-d');

  await waitUntil(async () => (await store.load()).phase === 'rolled_back', 25_000);
  worker2.shutdown();
  await run2;
  guard.stop();
  await guard.done;

  assert.deepEqual(guard.violations, [], `门限采样违例: ${guard.violations.join('; ')}`);
  assert.equal(guard.dSawV2AfterAccept, false, 'inst-d 受理后曾以新版 v2 接流');
  assert.equal(guard.eSawV2AfterAccept, false, 'inst-e 受理后曾以新版 v2 接流');
  assert.ok(
    guard.reasons.some((r) => /entry-search|entry-orders|entry-billing|并行重启已达上限/.test(r)),
    `应采样到回退重新摘流被门限阻塞的原因，实际样本: ${[...new Set(guard.reasons)].slice(0, 8).join(' | ')}`,
  );
  assert.ok(guard.sawRollbackInflight, '应采样到回退在途任务');

  // 最终状态：5 台受影响实例全部 rolled_back 且确认版本为各自发布前版本；f 取消且未被改动
  const final = await store.load();
  assert.equal(final.phase, 'rolled_back');
  for (const id of ['inst-a', 'inst-b', 'inst-c', 'inst-d', 'inst-e']) {
    const t = taskOf(final, id);
    assert.equal(
      t.status,
      'rolled_back',
      `${id} 应为 rolled_back，实际 ${t.status}（${t.waitingReason ?? ''}）`,
    );
    assert.equal(t.lastConfirmedVersion, EXPECTED_FROM[id]);
  }
  assert.equal(taskOf(final, 'inst-f').status, 'cancelled');

  const live = await client.listInstances();
  const byId = new Map(live.map((i) => [i.id, i]));
  for (const [id, version] of Object.entries(EXPECTED_FROM)) {
    const inst = byId.get(id)!;
    assert.equal(inst.status, 'in_service', `${id} 最终应在服`);
    assert.equal(inst.activeVersion, version, `${id} 最终生效版本应为各自发布前版本 ${version}`);
  }

  // 入口查询始终可用，响应版本符合入口成员顺序的实际处理实例
  const qOrders = await client.queryEntry('entry-orders');
  assert.ok(qOrders.availableMembers.length >= 3);
  assert.equal(qOrders.activeVersion, 'v1'); // available[0] = inst-a（v1）
  const qBilling = await client.queryEntry('entry-billing');
  assert.ok(qBilling.availableMembers.length >= 2);
  assert.equal(qBilling.activeVersion, 'v1'); // available[0] = inst-c（v1）
  const qSearch = await client.queryEntry('entry-search');
  assert.ok(qSearch.availableMembers.length >= 1);
  assert.equal(qSearch.activeVersion, 'v1'); // available[0] = inst-a（v1）

  // 事件日志保留完整受理/归位/取消/回退轨迹
  const journal = await readFile(path.join(stateRoot, final.id, 'events.jsonl'), 'utf8');
  assert.ok(journal.includes('"type":"rollback_requested"'));
  assert.ok(journal.includes('"type":"rollback_adopted"'));
  assert.ok(journal.includes('"type":"task_cancelled"'));
  assert.equal((journal.match(/"type":"task_rolled_back"/g) ?? []).length, 5);

  console.log('\n[TEST1-PASS] 进程内场景：d 卡住解除后以 v1 接流；e 在途启动修正为 v1-legacy 且沿用进度；'
    + 'f 直接取消；a/b/c 按并行/入口门限重新摘流；worker1 退出后 worker2 接手完成。');
});

test('CLI 端到端：rollback --no-wait 在卡住窗口受理，SIGTERM 旧 worker 后新 worker 命令接手完成回退', async () => {
  const topology = midRollbackTopology(5000);
  const { url, client } = await startFixture(topology);
  stateRoot = await mkdtemp(path.join(tmpdir(), 'rel-midrb-cli-'));
  const targets = ['inst-a', 'inst-b', 'inst-c', 'inst-d', 'inst-e', 'inst-f'];

  // 1) deploy --no-wait：只创建发布单
  const created = await runCli([
    'deploy', '--fixture', url, '--targets', targets.join(','),
    '--version', 'v2', '--parallel', '3', '--state-dir', stateRoot, '--no-wait',
  ]);
  assert.equal(created.code, 0, `deploy --no-wait 失败: ${created.stderr}`);
  assert.match(created.stdout, /已创建发布/);

  const dirs = await DeploymentStore.listStateDirs(stateRoot);
  assert.equal(dirs.length, 1);
  const depDir = dirs[0]!;
  const store = new DeploymentStore(depDir);

  // 2) 真实 worker 子进程驱动正向发布到卡住/相遇窗口
  const worker1 = spawnWorker(['worker', '--state-dir', stateRoot]);
  await waitUntil(async () => {
    const s = await store.load();
    return (
      ['inst-a', 'inst-b', 'inst-c'].every((id) => taskOf(s, id).status === 'done')
      && taskOf(s, 'inst-d').status === 'stuck'
      && taskOf(s, 'inst-e').status === 'starting'
      && taskOf(s, 'inst-f').status === 'queued'
    );
  }, 25_000);
  assert.equal((await client.getInstance('inst-d')).status, 'stuck_starting');

  // 3) 关键命令：rollback --no-wait 在 d 卡住、e 未就绪时受理
  const rb = await runCli(['rollback', '--state-dir', stateRoot, '--no-wait']);
  assert.equal(rb.code, 0, `rollback --no-wait 失败: ${rb.stderr}`);
  assert.match(rb.stdout, /回退已落盘/);
  assert.match(rb.stdout, /phase|阶段.*rolling_back|当前阶段: rolling_back/);
  assert.match(rb.stdout, /--no-wait/);

  const rbSnap = await store.load();
  assert.equal(rbSnap.phase, 'rolling_back');
  assert.equal(taskOf(rbSnap, 'inst-f').status, 'cancelled');
  assert.equal((await client.getInstance('inst-d')).desiredVersion, 'v1');
  assert.equal((await client.getInstance('inst-e')).desiredVersion, 'v1-legacy');

  // 4) 受理后 SIGTERM 旧 worker（模拟发布进程退出），确认其优雅退出
  worker1.child.kill('SIGTERM');
  const code1 = await waitChildExit(worker1.exit, 10_000, '旧 worker 退出');
  assert.ok([0, 1].includes(code1), `旧 worker 退出码异常: ${code1}`);

  // 退出期间夹具查询不中断
  const qOutage = await client.queryEntry('entry-orders');
  assert.ok(qOutage.servedBy.startsWith('inst-'));

  // 5) 新 worker 子进程凭快照接手；解除 d 故障后推进到回退结束（CLI 退出码 2）
  const worker2 = spawnWorker(['worker', '--state-dir', stateRoot]);
  await sleep(500);
  await client.clearStuck('inst-d');
  const code2 = await waitChildExit(worker2.exit, 45_000, '新 worker 接手完成');
  const worker2Output = worker2.output.join('');
  assert.equal(code2, 2, `新 worker 应以退出码 2 表示回退完成；输出:\n${worker2Output}\nSTDERR 见上`);
  assert.match(worker2Output, /阶段=rolled_back/);

  const final = await store.load();
  assert.equal(final.phase, 'rolled_back');
  for (const id of ['inst-a', 'inst-b', 'inst-c', 'inst-d', 'inst-e']) {
    assert.equal(taskOf(final, id).status, 'rolled_back', `${id}: ${taskOf(final, id).waitingReason ?? ''}`);
  }
  assert.equal(taskOf(final, 'inst-f').status, 'cancelled');

  const live = await client.listInstances();
  const byId = new Map(live.map((i) => [i.id, i]));
  for (const id of targets) {
    const inst = byId.get(id)!;
    assert.equal(inst.status, 'in_service', `${id} 最终在服`);
    assert.equal(inst.activeVersion, EXPECTED_FROM[id], `${id} 最终版本应为 ${EXPECTED_FROM[id]}`);
  }

  // status 命令输出可读，包含每台实例的最终回退状态
  const status = await runCli(['status', '--state-dir', stateRoot]);
  assert.equal(status.code, 0, status.stderr);
  assert.match(status.stdout, /阶段=rolled_back/);
  assert.match(status.stdout, /inst-d/);
  assert.match(status.stdout, /rolled_back/);

  console.log('\n[TEST2-PASS] CLI 链路：rollback --no-wait 于卡住窗口受理 → SIGTERM 旧 worker → '
    + '新 worker 接手（退出码 2）→ 六台实例全部回到各自发布前版本，f 取消。');
});
