#!/usr/bin/env node
import path from 'node:path';
import { FixtureServer } from '../fixture/server.js';
import { FixtureClient } from '../deploy/client.js';
import { Engine } from '../deploy/engine.js';
import { DeploymentStore } from '../deploy/store.js';
import type { DeploymentState } from '../deploy/types.js';

interface ParsedArgs {
  flags: Map<string, string>;
  positional: string[];
}

function parseArgs(argv: string[]): ParsedArgs {
  const flags = new Map<string, string>();
  const positional: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]!;
    if (token.startsWith('--')) {
      const key = token.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('--')) {
        flags.set(key, 'true');
      } else {
        flags.set(key, next);
        i++;
      }
    } else {
      positional.push(token);
    }
  }
  return { flags, positional };
}

function requireFlag(flags: Map<string, string>, key: string): string {
  const value = flags.get(key);
  if (!value) throw new Error(`缺少必填参数 --${key}`);
  return value;
}

const DEFAULT_STATE_ROOT = path.join(process.cwd(), '.state');

async function resolveDeployment(stateRoot: string, id?: string): Promise<{ dir: string; state: DeploymentState }> {
  const dir = id
    ? path.join(stateRoot, id)
    : (await DeploymentStore.listStateDirs(stateRoot))[0];
  if (!dir) throw new Error('找不到任何发布记录（先执行 deploy，或用 --id 指定）');
  const store = new DeploymentStore(dir);
  const state = await store.load();
  return { dir, state };
}

function printState(state: DeploymentState): void {
  const summary = DeploymentStore.summarize(state);
  console.log(`发布 ${summary.id}  阶段=${summary.phase}  目标版本=${summary.targetVersion}  并行上限=${summary.maxParallel}`);
  console.log(
    `实例: 共 ${summary.targets}  完成=${summary.done}  回退=${summary.rolledBack}  取消=${summary.cancelled}  在途/等待=${summary.inFlight}`,
  );
  console.log('');
  console.log(['实例', '任务状态', '夹具状态', '确认版本', '目标/原版本', '等待原因'].join(' | '));
  for (const p of DeploymentStore.progress(state)) {
    console.log(
      [
        p.instanceId,
        p.taskStatus,
        p.observedStatus ?? '-',
        p.lastConfirmedVersion ?? '-',
        `${p.targetVersion}/${p.fromVersion}`,
        p.waitingReason ?? '-',
      ].join(' | '),
    );
  }
}

async function main(): Promise<void> {
  const { flags, positional } = parseArgs(process.argv.slice(2));
  const command = positional[0];

  if (!command || command === 'help' || flags.has('help')) {
    printHelp();
    return;
  }

  switch (command) {
    case 'fixture': {
      const topologyPath = path.resolve(requireFlag(flags, 'topology'));
      const port = Number(flags.get('port') ?? '4730');
      const topology = await FixtureServer.loadTopology(topologyPath);
      const server = new FixtureServer(topology);
      const actualPort = await server.start(port);
      console.log(`[fixture] 查询服务夹具已启动: http://127.0.0.1:${actualPort}`);
      console.log(`[fixture] 拓扑文件: ${topologyPath}`);
      console.log(
        `[fixture] 实例 ${topology.instances.length} 台, 入口 ${topology.entries.length} 个, 启动卡住故障: ${topology.faults.stuckStartInstances.join(', ') || '无'}`,
      );
      const shutdown = async (): Promise<void> => {
        console.log('\n[fixture] 收到退出信号，关闭服务');
        await server.stop();
        process.exit(0);
      };
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
      return;
    }

    case 'deploy': {
      const fixtureUrl = requireFlag(flags, 'fixture');
      const targetVersion = requireFlag(flags, 'version');
      const targets = requireFlag(flags, 'targets')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const maxParallel = Number(requireFlag(flags, 'parallel'));
      const stateRoot = path.resolve(flags.get('state-dir') ?? DEFAULT_STATE_ROOT);
      const state = await Engine.create({
        fixtureUrl,
        targetVersion,
        targetInstances: targets,
        maxParallel,
        stateRoot,
      });
      console.log(`已创建发布 ${state.id}（目标 ${targets.length} 台, 并行上限 ${maxParallel}, 目标版本 ${targetVersion}）`);
      if (flags.has('no-wait')) return;
      const store = new DeploymentStore(path.join(stateRoot, state.id));
      const engine = new Engine(new FixtureClient(fixtureUrl), store, 250);
      await runWorkerWithSignals(engine, state.id);
      const finalState = await store.load();
      printState(finalState);
      process.exit(finalState.phase === 'complete' ? 0 : finalState.phase === 'rolled_back' ? 2 : 1);
      return;
    }

    case 'worker': {
      const stateRoot = path.resolve(flags.get('state-dir') ?? DEFAULT_STATE_ROOT);
      const { dir, state } = await resolveDeployment(stateRoot, flags.get('id'));
      const store = new DeploymentStore(dir);
      const engine = new Engine(new FixtureClient(state.fixtureUrl), store, 250);
      await runWorkerWithSignals(engine, state.id);
      const finalState = await store.load();
      printState(finalState);
      process.exit(finalState.phase === 'complete' ? 0 : finalState.phase === 'rolled_back' ? 2 : 1);
      return;
    }

    case 'pause':
    case 'resume': {
      const stateRoot = path.resolve(flags.get('state-dir') ?? DEFAULT_STATE_ROOT);
      const { dir, state: existing } = await resolveDeployment(stateRoot, flags.get('id'));
      const store = new DeploymentStore(dir);
      const engine = new Engine(new FixtureClient(existing.fixtureUrl), store);
      const state = command === 'pause' ? await engine.pause() : await engine.resume();
      console.log(`操作 ${command} 已落盘，当前阶段: ${state.phase}`);
      console.log('worker 仍在运行则会自动接管；若已退出，执行 worker 命令即可接手。');
      return;
    }

    case 'rollback': {
      const stateRoot = path.resolve(flags.get('state-dir') ?? DEFAULT_STATE_ROOT);
      const { dir, state: existing } = await resolveDeployment(stateRoot, flags.get('id'));
      const store = new DeploymentStore(dir);
      const engine = new Engine(new FixtureClient(existing.fixtureUrl), store);
      const state = await engine.rollback();
      console.log(`回退已落盘，当前阶段: ${state.phase}`);
      if (flags.has('no-wait')) {
        console.log('--no-wait：仅落盘。执行 worker 命令可接手回退流程。');
        return;
      }
      // 回退命令直接驱动到结束；目录锁保证与其他在跑的 worker 互斥
      console.log('开始执行回退（Ctrl-C 可中断，之后执行 worker 即可接手）...');
      await runWorkerWithSignals(engine, state.id);
      const finalState = await store.load();
      printState(finalState);
      process.exit(finalState.phase === 'rolled_back' ? 2 : 1);
      return;
    }

    case 'status': {
      const stateRoot = path.resolve(flags.get('state-dir') ?? DEFAULT_STATE_ROOT);
      const { state } = await resolveDeployment(stateRoot, flags.get('id'));
      printState(state);
      return;
    }

    case 'query': {
      const fixtureUrl = requireFlag(flags, 'fixture');
      const entry = requireFlag(flags, 'entry');
      const client = new FixtureClient(fixtureUrl);
      const res = await client.queryEntry(entry);
      console.log(JSON.stringify(res, null, 2));
      return;
    }

    case 'instances': {
      const fixtureUrl = requireFlag(flags, 'fixture');
      const client = new FixtureClient(fixtureUrl);
      const instances = await client.listInstances();
      for (const i of instances) {
        console.log(
          `${i.id.padEnd(10)} ${i.status.padEnd(15)} active=${i.activeVersion.padEnd(6)} desired=${i.desiredVersion} stuck=${i.stuckOnStart}`,
        );
      }
      return;
    }

    case 'fault': {
      const fixtureUrl = requireFlag(flags, 'fixture');
      const instanceId = requireFlag(flags, 'instance');
      const client = new FixtureClient(fixtureUrl);
      const inst = flags.has('clear')
        ? await client.clearStuck(instanceId)
        : await client.armStuck(instanceId);
      console.log(`实例 ${inst.id} 启动卡住故障: ${inst.stuckOnStart ? '已注入' : '已解除'}`);
      return;
    }

    default:
      throw new Error(`未知命令: ${command}`);
  }
}

async function runWorkerWithSignals(engine: Engine, depId: string): Promise<void> {
  const shutdown = (signal: string): void => {
    console.log(`\n[worker ${depId}] 收到 ${signal}，当前周期结束后退出；状态已持久化，重启 worker 即可接手`);
    engine.shutdown();
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  await engine.runWorker();
  console.log(`[worker ${depId}] worker 已退出/发布流程结束`);
}

function printHelp(): void {
  console.log(`relctl — 分批发布工具 + 本地查询服务夹具

用法:
  relctl fixture --topology <topology.json> [--port 4730]
      独立启动查询服务夹具（实例与入口的模拟 HTTP 服务）

  relctl deploy --fixture <url> --targets a,b,c --version v2 --parallel 2
                [--state-dir .state] [--no-wait]
      选择目标实例、配置版本、并行重启上限并启动发布（默认前台运行 worker）

  relctl worker [--id <dep-id>] [--state-dir .state]
      接手/继续一个已存在的发布（worker 崩溃退出后用它恢复）

  relctl pause | resume | rollback [--id <dep-id>] [--state-dir .state] [--no-wait]
      暂停（不再发起新停服，已停服实例继续恢复）/ 继续 / 回退。
      rollback 默认在前台驱动到回退结束（退出码 2）；--no-wait 仅落盘，由 worker 接手。

  relctl status [--id <dep-id>] [--state-dir .state]
      查看每台实例的切换进度、最近确认版本与等待原因

  relctl query --fixture <url> --entry <entry-id>
      通过查询入口发一次请求，响应含实际处理实例与生效版本

  relctl instances --fixture <url>
      查看夹具中全部实例的真实状态

  relctl fault --fixture <url> --instance <id> [--clear]
      注入/解除“启动卡住”故障（用于复现故障场景）
`);
}

main().catch((err) => {
  console.error(`错误: ${(err as Error).message}`);
  process.exit(1);
});
