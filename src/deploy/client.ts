import type { FixtureInstance, Topology } from '../shared/types.js';

/** 对夹具 HTTP 接口的薄封装，所有调用都按 url 显式传入 */
export class FixtureClient {
  constructor(private readonly baseUrl: string) {}

  private async call<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await fetch(new URL(path, this.baseUrl), {
      method,
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    const payload = text ? (JSON.parse(text) as unknown) : {};
    if (!res.ok) {
      const message = (payload as { error?: string }).error ?? `HTTP ${res.status}`;
      throw new FixtureError(res.status, message, method, path);
    }
    return payload as T;
  }

  getTopology(): Promise<Topology> {
    return this.call('GET', '/topology');
  }

  listInstances(): Promise<FixtureInstance[]> {
    return this.call('GET', '/instances');
  }

  getInstance(id: string): Promise<FixtureInstance> {
    return this.call('GET', `/instances/${encodeURIComponent(id)}`);
  }

  stop(id: string): Promise<FixtureInstance> {
    return this.call('POST', `/instances/${encodeURIComponent(id)}/stop`);
  }

  start(id: string, version: string): Promise<FixtureInstance> {
    return this.call('POST', `/instances/${encodeURIComponent(id)}/start`, { version });
  }

  /** 修正“在途重启”的待生效版本，不重置重启进度（回退受理时把版本改回发布前版本） */
  retarget(id: string, version: string): Promise<FixtureInstance> {
    return this.call('POST', `/instances/${encodeURIComponent(id)}/retarget`, { version });
  }

  armStuck(id: string): Promise<FixtureInstance> {
    return this.call('POST', '/faults/stuck-start', { instanceId: id });
  }

  clearStuck(id: string): Promise<FixtureInstance> {
    return this.call('DELETE', `/faults/stuck-start/${encodeURIComponent(id)}`);
  }

  queryEntry(entryId: string) {
    return this.call<{
      entry: string;
      servedBy: string;
      activeVersion: string;
      availableMembers: string[];
      minAvailable: number;
    }>('GET', `/entries/${encodeURIComponent(entryId)}/query`);
  }
}

export class FixtureError extends Error {
  constructor(
    readonly statusCode: number,
    message: string,
    readonly method: string,
    readonly path: string,
  ) {
    super(`${method} ${path} -> ${statusCode}: ${message}`);
    this.name = 'FixtureError';
  }

  /** 409 冲突（状态不允许该操作）——幂等重试场景下交给上层判断 */
  get isConflict(): boolean {
    return this.statusCode === 409;
  }
}
