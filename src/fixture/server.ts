import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { AddressInfo } from 'node:net';
import { readFile } from 'node:fs/promises';
import type {
  Entry,
  EntryQueryResponse,
  FixtureInstance,
  InstanceStatus,
  Topology,
} from '../shared/types.js';

interface InternalInstance extends FixtureInstance {
  timer?: NodeJS.Timeout;
}

/**
 * 本地查询服务夹具：用一个独立 HTTP 服务模拟一组实例与查询入口。
 * 数据保存在内存里，进程重启后按 topology 重新初始化 —— 发布工具的
 * 持久化在自己这边，夹具只负责如实反映实例当前状态。
 */
export class FixtureServer {
  private readonly instances = new Map<string, InternalInstance>();
  private readonly entries: Entry[];
  private readonly topology: Topology;
  private server?: Server;

  constructor(topology: Topology) {
    this.topology = topology;
    this.entries = topology.entries;
    for (const spec of topology.instances) {
      this.instances.set(spec.id, {
        id: spec.id,
        status: 'in_service',
        activeVersion: spec.initialVersion,
        desiredVersion: spec.initialVersion,
        stuckOnStart: topology.faults.stuckStartInstances.includes(spec.id),
        drainMs: spec.drainMs ?? 500,
        startMs: spec.startMs ?? 800,
        changedAt: Date.now(),
      });
    }
  }

  static async loadTopology(path: string): Promise<Topology> {
    const raw = await readFile(path, 'utf8');
    const topology = JSON.parse(raw) as Topology;
    validateTopology(topology);
    return topology;
  }

  start(port = 0): Promise<number> {
    return new Promise((resolve) => {
      this.server = createServer((req, res) => {
        this.handle(req, res).catch((err) => {
          sendJson(res, 500, { error: (err as Error).message });
        });
      });
      this.server.listen(port, '127.0.0.1', () => {
        resolve((this.server!.address() as AddressInfo).port);
      });
    });
  }

  async stop(): Promise<void> {
    for (const inst of this.instances.values()) {
      if (inst.timer) clearTimeout(inst.timer);
    }
    await new Promise<void>((resolve, reject) =>
      this.server?.close((err) => (err ? reject(err) : resolve())),
    );
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    const parts = url.pathname.split('/').filter(Boolean);
    const method = req.method ?? 'GET';
    const body = await readJsonBody(req);

    // GET /healthz
    if (method === 'GET' && parts[0] === 'healthz') {
      sendJson(res, 200, { ok: true });
      return;
    }

    // GET /topology
    if (method === 'GET' && parts[0] === 'topology') {
      sendJson(res, 200, this.topology);
      return;
    }

    // GET /instances, GET /instances/:id
    if (parts[0] === 'instances') {
      if (method === 'GET' && parts.length === 1) {
        sendJson(res, 200, [...this.instances.values()].map(publicView));
        return;
      }
      if (method === 'GET' && parts.length === 2) {
        const inst = this.requireInstance(parts[1]!);
        sendJson(res, 200, publicView(inst));
        return;
      }
      // POST /instances/:id/stop
      if (method === 'POST' && parts[2] === 'stop' && parts.length === 3) {
        const inst = this.requireInstance(parts[1]!);
        this.stopInstance(inst);
        sendJson(res, 200, publicView(inst));
        return;
      }
      // POST /instances/:id/start  body: { version }
      if (method === 'POST' && parts[2] === 'start' && parts.length === 3) {
        const inst = this.requireInstance(parts[1]!);
        const version = (body as { version?: string }).version;
        if (!version) throw new HttpError(400, 'body.version 必填');
        this.startInstance(inst, version);
        sendJson(res, 200, publicView(inst));
        return;
      }
      // POST /instances/:id/retarget  body: { version }
      // 仅修正“正在进行的重启”下次就绪时生效的版本：不重置计时、不改状态/故障，
      // 供回退受理时让已摘流但未恢复的实例第一次接流就回到发布前版本。
      if (method === 'POST' && parts[2] === 'retarget' && parts.length === 3) {
        const inst = this.requireInstance(parts[1]!);
        const version = (body as { version?: string }).version;
        if (!version) throw new HttpError(400, 'body.version 必填');
        this.retargetVersion(inst, version);
        sendJson(res, 200, publicView(inst));
        return;
      }
    }

    // GET /entries
    if (parts[0] === 'entries' && method === 'GET' && parts.length === 1) {
      sendJson(res, 200, this.entries);
      return;
    }

    // GET /entries/:id/query —— 发布期间仍然只把请求交给可用成员
    if (parts[0] === 'entries' && parts[2] === 'query' && parts.length === 3 && method === 'GET') {
      const entry = this.entries.find((e) => e.id === parts[1]);
      if (!entry) throw new HttpError(404, `入口 ${parts[1]} 不存在`);
      const available = entry.members
        .map((id) => this.instances.get(id)!)
        .filter((i) => i.status === 'in_service');
      if (available.length === 0) {
        throw new HttpError(503, `入口 ${entry.id} 当前没有可用成员`);
      }
      const picked = available[0]!;
      const payload: EntryQueryResponse = {
        entry: entry.id,
        servedBy: picked.id,
        activeVersion: picked.activeVersion,
        availableMembers: available.map((i) => i.id),
        minAvailable: entry.minAvailable,
      };
      sendJson(res, 200, payload);
      return;
    }

    // 故障注入：POST /faults/stuck-start {instanceId}，DELETE /faults/stuck-start/:id
    if (parts[0] === 'faults') {
      if (method === 'GET' && parts.length === 1) {
        sendJson(res, 200, {
          stuckStartInstances: [...this.instances.values()]
            .filter((i) => i.stuckOnStart)
            .map((i) => i.id),
        });
        return;
      }
      if (method === 'POST' && parts[1] === 'stuck-start' && parts.length === 2) {
        const inst = this.requireInstance((body as { instanceId?: string }).instanceId ?? '');
        inst.stuckOnStart = true;
        if (inst.status === 'starting') this.markStuck(inst);
        sendJson(res, 200, publicView(inst));
        return;
      }
      if (method === 'DELETE' && parts[1] === 'stuck-start' && parts.length === 3) {
        const inst = this.requireInstance(parts[2]!);
        inst.stuckOnStart = false;
        // 故障解除：当前卡住的实例继续启动，startMs 后就绪
        if (inst.status === 'stuck_starting') {
          inst.status = 'starting';
          inst.changedAt = Date.now();
          inst.timer = setTimeout(() => this.becomeInService(inst), inst.startMs);
        }
        sendJson(res, 200, publicView(inst));
        return;
      }
    }

    throw new HttpError(404, `未知路由: ${method} ${url.pathname}`);
  }

  private requireInstance(id: string): InternalInstance {
    const inst = this.instances.get(id);
    if (!inst) throw new HttpError(404, `实例 ${id} 不存在`);
    return inst;
  }

  /** 停服：in_service -> stopping(drainMs) -> stopped，全程不可接查询 */
  private stopInstance(inst: InternalInstance): void {
    if (inst.status !== 'in_service') {
      throw new HttpError(409, `实例 ${inst.id} 当前状态 ${inst.status}，无法停服`);
    }
    this.clearTimer(inst);
    inst.status = 'stopping';
    inst.changedAt = Date.now();
    inst.timer = setTimeout(() => {
      inst.status = 'stopped';
      inst.changedAt = Date.now();
      inst.timer = undefined;
    }, inst.drainMs);
  }

  /** 启动：stopped/stuck_starting -> starting ->(startMs) in_service；命中故障则卡住 */
  private startInstance(inst: InternalInstance, version: string): void {
    if (inst.status !== 'stopped' && inst.status !== 'stuck_starting' && inst.status !== 'starting') {
      throw new HttpError(409, `实例 ${inst.id} 当前状态 ${inst.status}，无法启动`);
    }
    this.clearTimer(inst);
    inst.desiredVersion = version;
    inst.changedAt = Date.now();
    if (inst.stuckOnStart) {
      this.markStuck(inst);
      return;
    }
    inst.status = 'starting';
    inst.timer = setTimeout(() => this.becomeInService(inst), inst.startMs);
  }
  private markStuck(inst: InternalInstance): void {
    this.clearTimer(inst);
    inst.status = 'stuck_starting';
    inst.changedAt = Date.now();
  }

  /**
   * 修正在途重启的待生效版本（回退受理用）。
   * 与重新 POST /start 不同：不清计时器、不重启进度、不改变卡住故障状态，
   * 实例沿用当前重启进度，只把“进入 in_service 后生效的版本”换掉。
   */
  private retargetVersion(inst: InternalInstance, version: string): void {
    if (inst.status !== 'starting' && inst.status !== 'stuck_starting') {
      throw new HttpError(
        409,
        `实例 ${inst.id} 当前状态 ${inst.status}，仅启动在途（starting/stuck_starting）可修正待生效版本`,
      );
    }
    inst.desiredVersion = version;
  }

  private becomeInService(inst: InternalInstance): void {
    inst.status = 'in_service';
    inst.activeVersion = inst.desiredVersion; // 重启完成后配置才生效
    inst.changedAt = Date.now();
    inst.timer = undefined;
  }

  private clearTimer(inst: InternalInstance): void {
    if (inst.timer) {
      clearTimeout(inst.timer);
      inst.timer = undefined;
    }
  }
}

function publicView(inst: InternalInstance): FixtureInstance {
  return {
    id: inst.id,
    status: inst.status,
    activeVersion: inst.activeVersion,
    desiredVersion: inst.desiredVersion,
    stuckOnStart: inst.stuckOnStart,
    drainMs: inst.drainMs,
    startMs: inst.startMs,
    changedAt: inst.changedAt,
  };
}

class HttpError extends Error {
  constructor(
    readonly statusCode: number,
    message: string,
  ) {
    super(message);
  }
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const data = JSON.stringify(payload);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(data);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  if (!req.headers['content-length']) return {};
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk as Buffer);
  const raw = Buffer.concat(chunks).toString('utf8');
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch {
    throw new HttpError(400, '请求体不是合法 JSON');
  }
}

export function validateTopology(topology: Topology): void {
  if (!topology.instances?.length) throw new Error('topology.instances 不能为空');
  const ids = new Set<string>();
  for (const i of topology.instances) {
    if (ids.has(i.id)) throw new Error(`实例 id 重复: ${i.id}`);
    ids.add(i.id);
  }
  for (const entry of topology.entries) {
    if (entry.minAvailable < 1) throw new Error(`入口 ${entry.id} 的 minAvailable 必须 >= 1`);
    for (const m of entry.members) {
      if (!ids.has(m)) throw new Error(`入口 ${entry.id} 引用了不存在的实例 ${m}`);
    }
    if (entry.minAvailable > entry.members.length) {
      throw new Error(`入口 ${entry.id} 的 minAvailable 超过成员数`);
    }
  }
  for (const id of topology.faults.stuckStartInstances) {
    if (!ids.has(id)) throw new Error(`故障配置引用了不存在的实例 ${id}`);
  }
}

export type { InstanceStatus };
