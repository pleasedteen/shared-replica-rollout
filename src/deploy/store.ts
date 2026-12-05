import { mkdir, readFile, readdir, rename, writeFile, rm, stat } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import type { DeploymentEvent, DeploymentState, DeploymentSummary, InstanceProgress, InstanceTask } from './types.js';

/**
 * 文件持久化：
 *  - snapshot.json：一次发布的完整状态，写入采用“临时文件 + rename”原子替换
 *  - events.jsonl：追加写的事件日志（审计/排障用；恢复以快照为准）
 *  - lock.dir：mkdir 互斥锁，保证同一状态目录下只有一个进程在改状态
 *
 * 发布进程在任意时刻退出后，worker 重新启动只需重新读取快照，
 * 再对照夹具真实状态继续推进即可。
 */
export class DeploymentStore {
  private readonly snapshotPath: string;
  private readonly eventsPath: string;
  private readonly lockPath: string;
  private lockToken: string | null = null;

  constructor(private readonly dir: string) {
    this.snapshotPath = path.join(dir, 'snapshot.json');
    this.eventsPath = path.join(dir, 'events.jsonl');
    this.lockPath = path.join(dir, 'lock.dir');
  }

  static async listStateDirs(rootDir: string): Promise<string[]> {
    if (!existsSync(rootDir)) return [];
    const entries = await readdir(rootDir, { withFileTypes: true });
    const dirs: Array<{ name: string; mtime: number }> = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || entry.name.startsWith('.') || entry.name === 'lock.dir') continue;
      const snap = path.join(rootDir, entry.name, 'snapshot.json');
      if (existsSync(snap)) {
        dirs.push({ name: entry.name, mtime: (await stat(snap)).mtimeMs });
      }
    }
    return dirs.sort((a, b) => b.mtime - a.mtime).map((d) => path.join(rootDir, d.name));
  }

  async init(state: DeploymentState): Promise<void> {
    await mkdir(this.dir, { recursive: true });
    await this.writeSnapshot(state);
    await this.appendEvent({ at: Date.now(), type: 'created', detail: { id: state.id } });
  }

  async load(): Promise<DeploymentState> {
    const raw = await readFile(this.snapshotPath, 'utf8');
    return JSON.parse(raw) as DeploymentState;
  }

  exists(): boolean {
    return existsSync(this.snapshotPath);
  }

  async save(state: DeploymentState, event?: DeploymentEvent): Promise<void> {
    state.updatedAt = Date.now();
    await this.writeSnapshot(state);
    if (event) await this.appendEvent(event);
  }

  async appendEvent(event: DeploymentEvent): Promise<void> {
    await mkdir(this.dir, { recursive: true });
    await writeFile(this.eventsPath, JSON.stringify(event) + '\n', { flag: 'a' });
  }

  private async writeSnapshot(state: DeploymentState): Promise<void> {
    const tmp = path.join(this.dir, `snapshot.${process.pid}.${randomUUID()}.tmp`);
    await writeFile(tmp, JSON.stringify(state, null, 2));
    await rename(tmp, this.snapshotPath);
  }

  /** 互斥锁：mkdir 原子性保证单写者；残留锁超过 staleMs 视为死进程遗留 */
  async withLock<T>(fn: () => Promise<T>, staleMs = 10_000): Promise<T> {
    await this.acquire(staleMs);
    try {
      return await fn();
    } finally {
      await this.release();
    }
  }

  private async acquire(staleMs: number): Promise<void> {
    await mkdir(this.dir, { recursive: true });
    const token = `${process.pid}-${randomUUID()}`;
    const start = Date.now();
    for (;;) {
      try {
        await mkdir(this.lockPath);
        this.lockToken = token;
        await writeFile(path.join(this.lockPath, 'token'), token);
        return;
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
        // 检查是否为死进程遗留的锁
        try {
          const st = await stat(this.lockPath);
          if (Date.now() - st.mtimeMs > staleMs) {
            await rm(this.lockPath, { recursive: true, force: true });
            continue;
          }
        } catch {
          // 锁目录刚好被持有者删掉，下一轮重试即可
        }
        if (Date.now() - start > staleMs * 6) {
          throw new Error(`获取状态锁超时: ${this.lockPath}`);
        }
        await sleep(100);
      }
    }
  }

  private async release(): Promise<void> {
    if (!this.lockToken) return;
    try {
      const token = await readFile(path.join(this.lockPath, 'token'), 'utf8');
      if (token === this.lockToken) {
        await rm(this.lockPath, { recursive: true, force: true });
      }
    } catch {
      // 锁已被清理（如被判定为 stale），忽略
    } finally {
      this.lockToken = null;
    }
  }

  // ---------- 只读视图（供 status/progress 命令，无需持锁） ----------

  static summarize(state: DeploymentState): DeploymentSummary {
    const inFlight = state.tasks.filter(
      (t) =>
        !['done', 'rolled_back', 'cancelled'].includes(t.status),
    ).length;
    return {
      id: state.id,
      phase: state.phase,
      targetVersion: state.targetVersion,
      maxParallel: state.maxParallel,
      targets: state.tasks.length,
      done: state.tasks.filter((t) => t.status === 'done').length,
      rolledBack: state.tasks.filter((t) => t.status === 'rolled_back').length,
      cancelled: state.tasks.filter((t) => t.status === 'cancelled').length,
      inFlight,
      updatedAt: state.updatedAt,
    };
  }

  static progress(state: DeploymentState): InstanceProgress[] {
    return state.tasks.map((t: InstanceTask): InstanceProgress => ({
      instanceId: t.instanceId,
      taskStatus: t.status,
      observedStatus: t.lastObservedStatus ?? null,
      lastConfirmedVersion: t.lastConfirmedVersion ?? null,
      targetVersion: t.targetVersion,
      fromVersion: t.fromVersion,
      waitingReason: t.waitingReason ?? null,
    }));
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
