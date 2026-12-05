/** 共享领域类型：夹具与发布工具共同使用 */

export type InstanceStatus =
  | 'in_service' // 正常在服，可处理查询
  | 'stopping' // 停服排空中（仍不可接新查询）
  | 'stopped' // 已停服
  | 'starting' // 启动中，尚未能接查询
  | 'stuck_starting'; // 启动卡住，在故障解除前永远不会就绪

/** 夹具中一台实例的完整视图 */
export interface FixtureInstance {
  id: string;
  status: InstanceStatus;
  /** 最近一次“已确认生效”的配置版本（只有真正进入 in_service 才会更新） */
  activeVersion: string;
  /** 下一次成功进入 in_service 后将生效的版本 */
  desiredVersion: string;
  /** 该实例是否被注入“启动卡住”故障 */
  stuckOnStart: boolean;
  /** 停服排空耗时（ms） */
  drainMs: number;
  /** 启动耗时（ms，不卡住时） */
  startMs: number;
  /** 当前状态最后一次变化的时间戳（epoch ms） */
  changedAt: number;
}

/** 查询入口：有自己的成员名单和最低可用实例数 */
export interface Entry {
  id: string;
  /** 成员实例 id 列表（同一实例可属于多个入口） */
  members: string[];
  /** 该入口要求的最低可用实例数 */
  minAvailable: number;
}

export interface FaultSpec {
  /** 命中实例 id 列表：这些实例每次启动都会卡住在 stuck_starting */
  stuckStartInstances: string[];
}

/** topology.json 的结构 */
export interface Topology {
  instances: Array<{
    id: string;
    initialVersion: string;
    drainMs?: number;
    startMs?: number;
  }>;
  entries: Entry[];
  faults: FaultSpec;
}

/** 入口查询响应（GET /entries/:id/query） */
export interface EntryQueryResponse {
  entry: string;
  /** 实际处理本次请求的实例 id */
  servedBy: string;
  /** 该实例当前生效的配置版本 */
  activeVersion: string;
  availableMembers: string[];
  minAvailable: number;
}
