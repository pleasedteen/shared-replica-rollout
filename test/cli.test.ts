import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, type ChildProcess } from 'node:child_process';
import { FixtureServer } from '../src/fixture/server.js';
import { FixtureClient } from '../src/deploy/client.js';
import { fastTopology, waitUntil } from './helpers.js';

const cliPath = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'cli', 'relctl.ts');
const nodeOptions = ['--import', 'tsx', cliPath];

let fixture: FixtureServer | null = null;
let stateRoot = '';

afterEach(async () => {
  await fixture?.stop();
  fixture = null;
  if (stateRoot) await rm(stateRoot, { recursive: true, force: true });
});

function runCli(args: string[], opts: { signal?: AbortSignal } = {}): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [...nodeOptions, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => (stdout += d.toString()));
    child.stderr.on('data', (d) => (stderr += d.toString()));
    opts.signal?.addEventListener('abort', () => child.kill('SIGTERM'));
    child.on('error', reject);
    child.on('exit', (code) => resolve({ code: code ?? -1, stdout, stderr }));
  });
}

function spawnWorker(args: string[]): ChildProcess {
  return spawn(process.execPath, [...nodeOptions, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
}

test('CLI 端到端：fixture + deploy + status + query 一条链路', async () => {
  const topology = fastTopology();
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  stateRoot = await mkdtemp(path.join(tmpdir(), 'relcli-'));

  const deploy = await runCli([
    'deploy',
    '--fixture', url,
    '--targets', 'inst-a,inst-b',
    '--version', 'v2',
    '--parallel', '1',
    '--state-dir', stateRoot,
  ]);
  assert.equal(deploy.code, 0, deploy.stderr);
  assert.match(deploy.stdout, /阶段=complete/);
  assert.match(deploy.stdout, /v2/);

  const status = await runCli(['status', '--state-dir', stateRoot]);
  assert.equal(status.code, 0);
  assert.match(status.stdout, /inst-a/);
  assert.match(status.stdout, /done/);

  const query = await runCli(['query', '--fixture', url, '--entry', 'entry-orders']);
  assert.equal(query.code, 0);
  const body = JSON.parse(query.stdout);
  assert.ok(body.servedBy);
  assert.equal(body.activeVersion, 'v2');
});

test('CLI：worker 被 SIGTERM 终止后，重新执行 worker 命令从快照接手完成', async () => {
  const topology = fastTopology();
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  stateRoot = await mkdtemp(path.join(tmpdir(), 'relcli-'));

  // 先建单但不挂 worker
  const created = await runCli([
    'deploy',
    '--fixture', url,
    '--targets', 'inst-a,inst-b,inst-c',
    '--version', 'v2',
    '--parallel', '1',
    '--state-dir', stateRoot,
    '--no-wait',
  ]);
  assert.equal(created.code, 0);

  // 启动 worker，跑一下再 SIGTERM
  const worker1 = spawnWorker(['worker', '--state-dir', stateRoot]);
  const client = new FixtureClient(url);
  await waitUntil(async () => {
    const instances = await client!.listInstances();
    return instances.some((i) => i.status !== 'in_service' || i.activeVersion === 'v2');
  }, 8000);
  worker1.kill('SIGTERM');
  await new Promise((r) => worker1.on('exit', r));

  // worker 退出期间夹具继续响应查询
  const q = await client!.queryEntry('entry-orders');
  assert.ok(q.servedBy);

  // 新 worker 进程接手
  const worker2 = await runCli(['worker', '--state-dir', stateRoot]);
  assert.equal(worker2.code, 0, worker2.stderr);
  assert.match(worker2.stdout, /阶段=complete/);

  const status = await runCli(['status', '--state-dir', stateRoot]);
  assert.match(status.stdout, /完成=3/);
});

test('CLI：暂停/继续/回退命令落盘后由 worker 执行，最终回到发布前版本', async () => {
  const topology = fastTopology();
  fixture = new FixtureServer(topology);
  const port = await fixture.start(0);
  const url = `http://127.0.0.1:${port}`;
  stateRoot = await mkdtemp(path.join(tmpdir(), 'relcli-'));

  const created = await runCli([
    'deploy',
    '--fixture', url,
    '--targets', 'inst-a,inst-b,inst-c',
    '--version', 'v2',
    '--parallel', '1',
    '--state-dir', stateRoot,
    '--no-wait',
  ]);
  assert.equal(created.code, 0);

  const worker = spawnWorker(['worker', '--state-dir', stateRoot]);
  let workerOut = '';
  worker.stdout?.on('data', (d) => (workerOut += d.toString()));

  const { FixtureClient: ClientCtor } = await import('../src/deploy/client.js');
  const client = new ClientCtor(url);

  // 在发布中途暂停：已有实例切到 v2，但仍有实例未开始
  await waitUntil(async () => (await client.listInstances()).some((i) => i.activeVersion === 'v2'), 8000);
  const paused = await runCli(['pause', '--state-dir', stateRoot]);
  assert.equal(paused.code, 0);
  assert.match(paused.stdout, /paused/);

  // 暂停期间不再有新的停服：统计非在服实例数保持稳定
  const live1 = await client.listInstances();
  const busy1 = live1.filter((i) => i.status !== 'in_service').length;
  await new Promise((r) => setTimeout(r, 250));
  const live2 = await client.listInstances();
  const busy2 = live2.filter((i) => i.status !== 'in_service').length;
  assert.equal(busy2, busy1, '暂停后仍发起了新的停服');

  const resumed = await runCli(['resume', '--state-dir', stateRoot]);
  assert.equal(resumed.code, 0);

  // 等 worker 自己跑到 complete 后退出
  await new Promise((r) => worker.on('exit', r));
  assert.match(workerOut, /阶段=complete/);

  // worker 已退出：rollback 命令自己驱动回退到结束（退出码 2 表示回退完成）
  const rolled = await runCli(['rollback', '--state-dir', stateRoot]);
  assert.equal(rolled.code, 2, rolled.stderr);
  assert.match(rolled.stdout, /阶段=rolled_back/);

  const instances = await client.listInstances();
  assert.ok(
    instances.filter((i) => ['inst-a', 'inst-b', 'inst-c'].includes(i.id)).every((i) => i.activeVersion === 'v1'),
  );
});
