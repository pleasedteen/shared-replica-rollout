import type { InstanceStatus } from '../shared/types.js';

/** 单台实例在一次发布中的任务状态机 */
export type TaskStatus =
  | 'queued' // 尚未开始正向切换
  | 'stopping' // 已发起停服，等待 stopped
  | 'stopped' // 已停服，等待发起启动
  | 'starting' // 已发起启动，等待就绪
  | 'stuck' // 启动卡住（夹具上报 stuck_starting）
  | 'done' // 正向完成：已确认目标版本生效
  | 'rollback_pending' // 回退阶段：已正向完成，需再停一次切回旧版本
  | 'rollback_stopping'
  | 'rollback_stopped'
  | 'rollback_starting'
  | 'rolled_back' // 回退完成：已确认恢复到发布前版本
  | 'cancelled'; // 回退时尚未开始正向切换，直接取消

export type DeploymentPhase = 'running' | 'paused' | 'rolling_back' | 'complete' | 'rolled_back';

export interface InstanceTask {
  instanceId: string;
  status: TaskStatus;
  /** 发布前该实例已确认生效的版本（回退目标） */
  fromVersion: string;
  /** 本次发布的目标版本 */
  targetVersion: string;
  /** 最近一次从夹具确认到的真实状态 */
  lastObservedStatus?: InstanceStatus;
  /** 最近一次确认的生效版本 */
  lastConfirmedVersion?: string;
  /** 最近一次被阻塞/等待的原因（供运维查询） */
  waitingReason?: string;
  waitingReasonAt?: number;
  /** 各阶段时间戳 */
  queuedAt: number;
  stoppedAt?: number;
  doneAt?: number;
  rolledBackAt?: number;
  cancelledAt?: number;
  attempts: number;
}

export interface DeploymentState {
  id: string;
  createdAt: number;
  updatedAt: number;
  fixtureUrl: string;
  targetVersion: string;
  /** 目标实例（运维选择） */
  targetInstances: string[];
  /** 全局并行重启上限 */
  maxParallel: number;
  phase: DeploymentPhase;
  pauseRequested: boolean;
  rollbackRequested: boolean;
  tasks: InstanceTask[];
}

export interface DeploymentSummary {
  id: string;
  phase: DeploymentPhase;
  targetVersion: string;
  maxParallel: number;
  targets: number;
  done: number;
  rolledBack: number;
  cancelled: number;
  inFlight: number;
  updatedAt: number;
}

/** 持久化的事件（JSONL 事件日志，便于审计与调试；状态以快照为准） */
export interface DeploymentEvent {
  at: number;
  type:
    | 'created'
    | 'stop_requested'
    | 'start_requested'
    | 'observed'
    | 'task_done'
    | 'paused'
    | 'resumed'
    | 'rollback_requested'
    | 'rollback_adopted'
    | 'task_rolled_back'
    | 'task_cancelled'
    | 'phase_change'
    | 'error';
  instanceId?: string;
  message?: string;
  detail?: unknown;
}

/** 对外查询用的单实例进度视图 */
export interface InstanceProgress {
  instanceId: string;
  taskStatus: TaskStatus;
  observedStatus: InstanceStatus | null;
  lastConfirmedVersion: string | null;
  targetVersion: string;
  fromVersion: string;
  waitingReason: string | null;
}
