import { FixtureClient, FixtureError } from './client.js';
import { DeploymentStore, sleep } from './store.js';
import type {
  DeploymentEvent,
  DeploymentState,
  InstanceProgress,
  InstanceTask,
  TaskStatus,
} from './types.js';
import type { Entry, FixtureInstance } from '../shared/types.js';

/** 占用并行额度/入口可用余量的任务状态：从停服发起直到重新在服 */
const OCCUPYING: ReadonlySet<TaskStatus> = new Set<TaskStatus>([
  'stopping',
  'stopped',
  'starting',
  'stuck',
  'rollback_stopping',
  'rollback_stopped',
  'rollback_starting',
]);

export interface CreateDeploymentOptions {
  fixtureUrl: string;
  targetVersion: string;
  targetInstances: string[];
  maxParallel: number;
  stateRoot: string;
}

export class Engine {
  private stopped = false;

  constructor(
    private readonly client: FixtureClient,
    private readonly store: DeploymentStore,
    private readonly tickMs = 250,
  ) {}

  /** 请求 worker 循环退出（模拟发布进程终止；状态全部在快照里，新 Engine 可直接接手） */
  shutdown(): void {
    this.stopped = true;
  }

  // ---------- 创建发布 ----------

  static async create(opts: CreateDeploymentOptions): Promise<DeploymentState> {
    const client = new FixtureClient(opts.fixtureUrl);
    const [topology, instances] = await Promise.all([client.getTopology(), client.listInstances()]);
    const byId = new Map(instances.map((i) => [i.id, i]));

    if (opts.maxParallel < 1) throw new Error('maxParallel 必须 >= 1');
    if (!opts.targetVersion) throw new Error('targetVersion 不能为空');
    if (opts.targetInstances.length === 0) throw new Error('至少选择一个目标实例');

    const seen = new Set<string>();
    for (const id of opts.targetInstances) {
      if (seen.has(id)) throw new Error(`目标实例重复: ${id}`);
      seen.add(id);
      const inst = byId.get(id);
      if (!inst) throw new Error(`夹具中不存在实例 ${id}`);
      if (inst.status !== 'in_service') {
        throw new Error(`实例 ${id} 当前为 ${inst.status}，只有在服实例可以发起发布`);
      }
      if (inst.activeVersion === opts.targetVersion) {
        throw new Error(`实例 ${id} 已在目标版本 ${opts.targetVersion}`);
      }
    }
    // 入口预检：当前已低于最低可用数、或门限数学上不可能满足时直接拒绝
    for (const entry of topology.entries) {
      const availableNow = entry.members.filter(
        (m) => byId.get(m)?.status === 'in_service',
      ).length;
      if (availableNow < entry.minAvailable) {
        throw new Error(`入口 ${entry.id} 当前可用数已低于最低要求 ${entry.minAvailable}`);
      }
      const targetedInEntry = entry.members.filter((m) => seen.has(m));
      if (targetedInEntry.length > 0 && entry.minAvailable >= entry.members.length) {
        throw new Error(
          `入口 ${entry.id} 的 minAvailable(${entry.minAvailable}) 等于成员数，任何成员都无法停服`,
        );
      }
    }

    const now = Date.now();
    const state: DeploymentState = {
      id: `dep-${now.toString(36)}-${Math.random().toString(36).slice(2, 8)}`,
      createdAt: now,
      updatedAt: now,
      fixtureUrl: opts.fixtureUrl,
      targetVersion: opts.targetVersion,
      targetInstances: [...opts.targetInstances],
      maxParallel: opts.maxParallel,
      phase: 'running',
      pauseRequested: false,
      rollbackRequested: false,
      tasks: opts.targetInstances.map(
        (id): InstanceTask => ({
          instanceId: id,
          status: 'queued',
          fromVersion: byId.get(id)!.activeVersion,
          targetVersion: opts.targetVersion,
          queuedAt: now,
          attempts: 0,
          waitingReason: '排队等待调度',
          waitingReasonAt: now,
        }),
      ),
    };

    const store = new DeploymentStore(`${opts.stateRoot}/${state.id}`);
    await store.init(state);
    return state;
  }

  // ---------- worker 主循环：崩溃后重启直接接着跑 ----------

  /**
   * worker 主循环。
   * @param stayOnComplete complete 后是否继续驻留（驻留时可直接接收后续回退请求）；
   *   默认 complete 即退出——之后若发起回退，重新执行 worker 命令即可从快照接手。
   */
  async runWorker(onTick?: (state: DeploymentState) => void, stayOnComplete = false): Promise<void> {
    let consecutiveErrors = 0;
    for (;;) {
      let state: DeploymentState;
      try {
        state = await this.tick();
        consecutiveErrors = 0;
      } catch (err) {
        // 夹具暂时不可用等错误：记录后下一轮重试；持续失败到上限则抛出，避免静默空转
        consecutiveErrors += 1;
        await this.store.appendEvent({
          at: Date.now(),
          type: 'error',
          message: (err as Error).message,
        }).catch(() => undefined);
        if (consecutiveErrors >= 50) throw err;
        await sleep(this.tickMs);
        continue;
      }
      onTick?.(state);
      if (this.stopped) return;
      // rolled_back 是不可再变的终态
      if (state.phase === 'rolled_back') return;
      // complete 后默认退出；驻留模式下继续轮询以接收回退等后续指令
      if (state.phase === 'complete' && !stayOnComplete) return;
      await sleep(this.tickMs);
    }
  }

  // ---------- 单个调度周期 ----------

  async tick(): Promise<DeploymentState> {
    return this.store.withLock(async () => {
      const state = await this.store.load();
      const observed = await this.client.listInstances();
      const obsMap = new Map(observed.map((i) => [i.id, i]));
      const topology = await this.client.getTopology();
      const events: DeploymentEvent[] = [];

      // 1) 用夹具真实状态刷新观察值，并对在途任务做对账
      for (const task of state.tasks) {
        const inst = obsMap.get(task.instanceId);
        if (!inst) continue;
        task.lastObservedStatus = inst.status;
        task.lastConfirmedVersion = inst.activeVersion;
        this.reconcile(task, inst, state, events);
      }

      // 2) 推进动作（停/启），受并行上限与各入口最低可用数约束
      await this.schedule(state, obsMap, topology.entries, events);

      // 3) 阶段自动收敛
      this.resolvePhase(state, events);

      if (events.length > 0) {
        for (const event of events) await this.store.appendEvent(event);
      }
      await this.store.save(state);
      return state;
    });
  }

  /** 按夹具真实状态把在途任务推到正确的任务状态（崩溃接手也走这里） */
  private reconcile(
    task: InstanceTask,
    inst: FixtureInstance,
    state: DeploymentState,
    events: DeploymentEvent[],
  ): void {
    const note = (reason: string): void => {
      if (task.waitingReason !== reason) {
        task.waitingReason = reason;
        task.waitingReasonAt = Date.now();
      }
    };

    switch (task.status) {
      case 'stopping': {
        if (inst.status === 'stopped') {
          task.status = 'stopped';
          task.stoppedAt = Date.now();
          note('已停服，等待发起启动');
          events.push(observed(task.instanceId, '停服完成'));
        } else if (inst.status === 'in_service') {
          note('夹具显示仍在服，等待下一周期重试停服');
        } else {
          note(`停服排空中（夹具状态: ${inst.status}）`);
        }
        break;
      }
      case 'stopped': {
        // 崩溃可能发生在“已发启动请求、未及落盘”之间
        if (inst.status === 'starting') task.status = 'starting';
        else if (inst.status === 'stuck_starting') task.status = 'stuck';
        else if (inst.status === 'in_service') {
          this.markDoneIfVersionMatches(task, inst, state, events);
        } else {
          note('已停服，等待发起启动');
        }
        break;
      }
      case 'starting': {
        if (inst.status === 'stuck_starting') {
          task.status = 'stuck';
          note('实例启动卡住，等待故障解除');
        } else if (inst.status === 'in_service') {
          this.markDoneIfVersionMatches(task, inst, state, events);
        } else if (inst.status === 'stopped') {
          note('夹具显示已停服，等待重新发起启动');
        } else {
          note(`启动中，等待恢复可接查询（夹具状态: ${inst.status}）`);
        }
        break;
      }
      case 'stuck': {
        if (inst.status === 'in_service') {
          this.markDoneIfVersionMatches(task, inst, state, events);
        } else if (inst.status === 'starting') {
          task.status = 'starting';
          note('故障已解除，实例继续启动中');
        } else {
          note('实例启动卡住，持续占用并行额度与入口余量，等待故障解除');
        }
        break;
      }
      case 'rollback_stopping': {
        if (inst.status === 'stopped') {
          task.status = 'rollback_stopped';
          note('回退停服完成，等待以发布前版本启动');
        } else if (inst.status === 'in_service') {
          note('夹具显示仍在服，等待下一周期重试回退停服');
        } else {
          note(`回退停服排空中（夹具状态: ${inst.status}）`);
        }
        break;
      }
      case 'rollback_stopped': {
        if (inst.status === 'starting' || inst.status === 'stuck_starting') {
          task.status = 'rollback_starting';
        } else if (inst.status === 'in_service') {
          this.markRolledBackIfVersionMatches(task, inst, events);
        } else {
          note('等待以发布前版本启动');
        }
        break;
      }
      case 'rollback_starting': {
        if (inst.status === 'stuck_starting') {
          note('回退启动卡住，等待故障解除');
        } else if (inst.status === 'in_service') {
          this.markRolledBackIfVersionMatches(task, inst, events);
        } else if (inst.status === 'stopped') {
          task.status = 'rollback_stopped';
          note('夹具显示已停服，等待重新发起回退启动');
        } else {
          note(`回退启动中（夹具状态: ${inst.status}）`);
        }
        break;
      }
      case 'queued': {
        // 崩溃接手：请求可能已发出但状态没落盘
        if (inst.status === 'stopping') {
          task.status = 'stopping';
          note('停服排空中');
        } else if (inst.status === 'stopped') {
          task.status = 'stopped';
          task.stoppedAt = Date.now();
        }
        break;
      }
      default:
        break;
    }
  }

  private markDoneIfVersionMatches(
    task: InstanceTask,
    inst: FixtureInstance,
    state: DeploymentState,
    events: DeploymentEvent[],
  ): void {
    if (inst.activeVersion === state.targetVersion) {
      task.status = 'done';
      task.doneAt = Date.now();
      task.waitingReason = undefined;
      task.waitingReasonAt = undefined;
      task.lastConfirmedVersion = inst.activeVersion;
      events.push({ at: Date.now(), type: 'task_done', instanceId: task.instanceId });
    } else {
      task.waitingReason = `实例已在服但版本为 ${inst.activeVersion}，期望 ${state.targetVersion}`;
      task.waitingReasonAt = Date.now();
    }
  }

  private markRolledBackIfVersionMatches(
    task: InstanceTask,
    inst: FixtureInstance,
    events: DeploymentEvent[],
  ): void {
    if (inst.activeVersion === task.fromVersion) {
      task.status = 'rolled_back';
      task.rolledBackAt = Date.now();
      task.waitingReason = undefined;
      task.waitingReasonAt = undefined;
      task.lastConfirmedVersion = inst.activeVersion;
      events.push({ at: Date.now(), type: 'task_rolled_back', instanceId: task.instanceId });
    } else {
      task.waitingReason = `实例已在服但版本为 ${inst.activeVersion}，期望回退到 ${task.fromVersion}`;
      task.waitingReasonAt = Date.now();
    }
  }

  private async schedule(
    state: DeploymentState,
    obsMap: Map<string, FixtureInstance>,
    entries: Entry[],
    events: DeploymentEvent[],
  ): Promise<void> {
    const occupying = () => state.tasks.filter((t) => OCCUPYING.has(t.status)).length;

    if (state.phase === 'rolling_back') {
      // 受理时已归位一次；每个周期再幂等归位，覆盖崩溃接手与“就绪/回退相遇”竞态
      await this.adoptRollback(state, obsMap, events);

      // 2.1r 已停服的回退任务立即以“各自发布前版本”发起启动（不新增占用）
      for (const task of state.tasks) {
        const inst = obsMap.get(task.instanceId);
        if (!inst) continue;
        if (task.status === 'rollback_stopped' && inst.status === 'stopped') {
          await this.issueStart(task, task.fromVersion, 'rollback_starting', events);
        }
      }

      // 2.2 回退：已用新版接流的实例重新摘流，停服同样受全局并行上限和
      // 各入口最低可用数约束；未开始的目标已在归位时直接取消
      const pending = state.tasks.filter((t) => t.status === 'rollback_pending');
      for (const task of pending) {
        const inst = obsMap.get(task.instanceId);
        if (!inst) continue;
        if (inst.status !== 'in_service') {
          this.setWait(task, '等待实例回到可停服状态');
          continue;
        }
        const block = this.gateBlockReason(task.instanceId, occupying(), state.maxParallel, entries, state);
        if (block) {
          this.setWait(task, `回退等待：${block}`);
          continue;
        }
        await this.issueStop(task, 'rollback_stopping', events);
      }
      return;
    }

    // 2.1 正向发布/暂停：已停服的实例立即以目标版本发起启动
    // （启动不新增占用——它本就占着额度与余量，直到重新 in_service 才释放）
    for (const task of state.tasks) {
      const inst = obsMap.get(task.instanceId);
      if (!inst) continue;
      if (task.status === 'stopped' && inst.status === 'stopped') {
        await this.issueStart(task, state.targetVersion, 'starting', events);
      }
    }

    // 2.3 暂停：不再发起新的停服；已停服实例的恢复由上面的立即启动继续
    if (state.phase === 'paused') {
      for (const task of state.tasks) {
        if (task.status === 'queued') this.setWait(task, '发布已暂停，不再发起新的停服');
      }
      return;
    }

    // 2.4 正向发布：严格按排队顺序，队首被阻塞则本轮不发起新的停服
    const queued = state.tasks.filter((t) => t.status === 'queued');
    for (let i = 0; i < queued.length; i++) {
      const task = queued[i]!;
      const inst = obsMap.get(task.instanceId);
      if (!inst) continue;
      if (inst.status !== 'in_service') {
        // 对账未覆盖的边角：等下一周期
        this.setWait(task, `夹具状态为 ${inst.status}，等待在服后停服`);
        break;
      }
      const block = this.gateBlockReason(task.instanceId, occupying(), state.maxParallel, entries, state);
      if (block) {
        this.setWait(task, block);
        for (let j = i + 1; j < queued.length; j++) {
          this.setWait(queued[j]!, '排队中（前序实例受并行额度或入口余量限制）');
        }
        break;
      }
      await this.issueStop(task, 'stopping', events);
    }
  }

  /** 并行额度 + 每个相关入口最低可用数的统一门限，返回阻塞原因；null 表示放行 */
  private gateBlockReason(
    candidateId: string,
    occupyingCount: number,
    maxParallel: number,
    entries: Entry[],
    state: DeploymentState,
  ): string | null {
    if (occupyingCount >= maxParallel) {
      return `并行重启已达上限（${occupyingCount}/${maxParallel}）`;
    }
    for (const entry of entries) {
      if (!entry.members.includes(candidateId)) continue;
      // 口径：入口内“未在服”的成员即已占用的可用余量。
      // 用任务状态统计在途占用（不会把无关的外部停服误记到本发布头上），
      // 候选自身停服再新增一个占用。
      const occupied = entry.members.filter((m) => {
        if (m === candidateId) return false;
        const t = state.tasks.find((x) => x.instanceId === m);
        return t ? OCCUPYING.has(t.status) : false;
      }).length;
      const afterStop = entry.members.length - occupied - 1;
      if (afterStop < entry.minAvailable) {
        return `入口 ${entry.id} 停服后可用数将为 ${afterStop}，低于最低要求 ${entry.minAvailable}`;
      }
    }
    return null;
  }

  private async issueStop(
    task: InstanceTask,
    nextStatus: TaskStatus,
    events: DeploymentEvent[],
  ): Promise<void> {
    try {
      task.attempts += 1;
      await this.client.stop(task.instanceId);
      task.status = nextStatus;
      task.waitingReason = '停服排空中';
      task.waitingReasonAt = Date.now();
      events.push({ at: Date.now(), type: 'stop_requested', instanceId: task.instanceId });
    } catch (err) {
      if (err instanceof FixtureError && err.isConflict) {
        task.waitingReason = `停服请求冲突（${err.message}），下一周期按夹具状态对账`;
        task.waitingReasonAt = Date.now();
        return;
      }
      throw err;
    }
  }

  private async issueStart(
    task: InstanceTask,
    version: string,
    nextStatus: TaskStatus,
    events: DeploymentEvent[],
  ): Promise<void> {
    try {
      task.attempts += 1;
      await this.client.start(task.instanceId, version);
      task.status = nextStatus;
      task.waitingReason = '启动中，等待恢复可接查询';
      task.waitingReasonAt = Date.now();
      events.push({
        at: Date.now(),
        type: 'start_requested',
        instanceId: task.instanceId,
        detail: { version },
      });
    } catch (err) {
      if (err instanceof FixtureError && err.isConflict) {
        task.waitingReason = `启动请求冲突（${err.message}），下一周期按夹具状态对账`;
        task.waitingReasonAt = Date.now();
        return;
      }
      throw err;
    }
  }

  private setWait(task: InstanceTask, reason: string): void {
    if (task.waitingReason !== reason) {
      task.waitingReason = reason;
      task.waitingReasonAt = Date.now();
    }
  }

  private resolvePhase(state: DeploymentState, events: DeploymentEvent[]): void {
    const all = (pred: (t: InstanceTask) => boolean): boolean => state.tasks.every(pred);

    if (state.phase === 'running' && all((t) => t.status === 'done')) {
      state.phase = 'complete';
      events.push({ at: Date.now(), type: 'phase_change', message: 'complete' });
    } else if (
      state.phase === 'rolling_back' &&
      all((t) => t.status === 'rolled_back' || t.status === 'cancelled')
    ) {
      state.phase = 'rolled_back';
      events.push({ at: Date.now(), type: 'phase_change', message: 'rolled_back' });
    }
  }

  // ---------- 暂停 / 继续 / 回退 ----------

  async pause(): Promise<DeploymentState> {
    return this.store.withLock(async () => {
      const state = await this.store.load();
      if (state.phase === 'rolling_back') {
        throw new Error('回退进行中不能暂停（回退会自动执行到结束）');
      }
      if (state.phase === 'complete' || state.phase === 'rolled_back') {
        throw new Error(`发布已结束（${state.phase}），无需暂停`);
      }
      if (!state.pauseRequested) {
        state.pauseRequested = true;
        state.phase = 'paused';
        await this.store.save(state, { at: Date.now(), type: 'paused' });
      }
      return state;
    });
  }

  async resume(): Promise<DeploymentState> {
    return this.store.withLock(async () => {
      const state = await this.store.load();
      if (state.phase !== 'paused') throw new Error(`当前阶段 ${state.phase}，无需继续`);
      state.pauseRequested = false;
      state.phase = 'running';
      await this.store.save(state, { at: Date.now(), type: 'resumed' });
      return state;
    });
  }

  async rollback(): Promise<DeploymentState> {
    return this.store.withLock(async () => {
      const state = await this.store.load();
      if (state.phase === 'rolled_back' || state.phase === 'rolling_back') {
        throw new Error('发布已处于回退状态');
      }
      state.rollbackRequested = true;
      state.pauseRequested = false;
      state.phase = 'rolling_back';

      // 受理时就按夹具真实状态完成“回退归位”并落盘：
      //  - 尚未开始正向切换的目标直接取消；
      //  - 已用新版接流（done）的转为 rollback_pending，稍后按门限重新摘流；
      //  - 已摘流但未恢复（stopping/stopped/starting/stuck）的并入回退轨道，
      //    沿用当前重启进度，并把第一次接流的版本修正为各自发布前版本。
      // 这样即使 rollback --no-wait 后 worker 立刻退出，新 worker 也能依据
      // 同一份快照 + 夹具状态接手并完成回退。
      const observed = await this.client.listInstances();
      const obsMap = new Map(observed.map((i) => [i.id, i]));
      const events: DeploymentEvent[] = [];
      await this.adoptRollback(state, obsMap, events);
      for (const event of events) await this.store.appendEvent(event);
      await this.store.save(state, { at: Date.now(), type: 'rollback_requested' });
      return state;
    });
  }

  /**
   * 回退归位（幂等）：把正向发布遗留的任务状态统一并入回退状态机。
   * 在 rollback 受理时执行一次；worker 每个 rolling_back 周期再执行作为
   * 崩溃接手/竞态兜底。已处于回退轨道或终态的任务保持不变。
   */
  private async adoptRollback(
    state: DeploymentState,
    obsMap: Map<string, FixtureInstance>,
    events: DeploymentEvent[],
  ): Promise<void> {
    if (state.phase !== 'rolling_back') return;
    const at = Date.now();

    for (const task of state.tasks) {
      const inst = obsMap.get(task.instanceId);
      switch (task.status) {
        case 'queued': {
          task.status = 'cancelled';
          task.cancelledAt = at;
          task.waitingReason = undefined;
          task.waitingReasonAt = undefined;
          events.push({
            at,
            type: 'task_cancelled',
            instanceId: task.instanceId,
            message: '回退受理：尚未开始正向切换，直接取消',
          });
          break;
        }
        case 'done': {
          // 已经以新版重新接流：必须再摘一次流，切回各自发布前版本
          task.status = 'rollback_pending';
          task.waitingReason = `已以新版 ${task.targetVersion} 接流，等待按并行上限与入口最低可用数重新摘流`;
          task.waitingReasonAt = at;
          events.push({
            at,
            type: 'rollback_adopted',
            instanceId: task.instanceId,
            message: `回退受理：新版已生效，将重新摘流回退到发布前版本 ${task.fromVersion}`,
          });
          break;
        }
        case 'stopping': {
          // 正向停服排空与回退摘流是同一个动作，直接沿用
          task.status = 'rollback_stopping';
          this.noteAdoption(task, `回退受理：已摘流（停服排空中），沿用本次停服进度，恢复时回到 ${task.fromVersion}`);
          events.push(adoptionEvent(task.instanceId, '正向停服在途，并入回退停服轨道'));
          break;
        }
        case 'stopped': {
          task.status = 'rollback_stopped';
          this.noteAdoption(task, `回退受理：已停服，将以发布前版本 ${task.fromVersion} 启动`);
          events.push(adoptionEvent(task.instanceId, '正向已停服，并入回退启动轨道'));
          break;
        }
        case 'starting':
        case 'stuck': {
          // 已摘流、重启在途（之前的启动请求带的是新版）。
          // 不重新停服、不重置重启计时：只把“下次就绪生效的版本”改回原版本。
          if (inst?.status === 'stopped') {
            // 启动请求实际未生效（崩溃边角）：走回退的正常启动补发
            task.status = 'rollback_stopped';
            this.noteAdoption(task, '夹具显示已停服，将以发布前版本发起回退启动');
            events.push(adoptionEvent(task.instanceId, '在途任务对应实例已停服，改走回退启动'));
          } else if (inst?.status === 'in_service') {
            // 竞态：归位前重启已经就绪
            if (inst.activeVersion === task.fromVersion) {
              this.markRolledBackIfVersionMatches(task, inst, events);
            } else {
              task.status = 'rollback_pending';
              this.setWait(task, `归位前已以新版 ${inst.activeVersion} 接流，需重新摘流回退到 ${task.fromVersion}`);
              events.push(adoptionEvent(task.instanceId, '重启已按新版就绪，转为重新摘流回退'));
            }
          } else {
            task.status = 'rollback_starting';
            this.noteAdoption(task, `回退受理：沿用当前重启进度，第一次接流即使用发布前版本 ${task.fromVersion}`);
            await this.ensurePendingVersion(task, inst, events);
            events.push(adoptionEvent(task.instanceId, `在途重启并入回退，待生效版本修正为 ${task.fromVersion}`));
          }
          break;
        }
        case 'rollback_starting': {
          // 竞态修复：修正版本晚于就绪、实例已以错误（新）版本在服时，
          // 不能直接判回退完成，转为受门限约束的重新摘流。
          if (inst?.status === 'in_service' && inst.activeVersion !== task.fromVersion) {
            task.status = 'rollback_pending';
            this.setWait(task, `实例已以 ${inst.activeVersion} 接流，按门限重新摘流回退到 ${task.fromVersion}`);
            events.push(adoptionEvent(task.instanceId, '回退启动先以非原版本就绪，转为重新摘流'));
          } else if (inst && (inst.status === 'starting' || inst.status === 'stuck_starting')) {
            await this.ensurePendingVersion(task, inst, events);
          }
          break;
        }
        case 'rollback_stopped': {
          if (inst?.status === 'in_service' && inst.activeVersion !== task.fromVersion) {
            task.status = 'rollback_pending';
            this.setWait(task, '等待启动窗口内实例已以非原版本在服，重新摘流回退');
          }
          break;
        }
        default:
          // rollback_stopping / rollback_pending / rolled_back / cancelled：
          // 由 reconcile 与调度继续推进，归位不重复处理。
          break;
      }
    }
  }

  /** 把在途重启的待生效版本修正为任务的发布前版本；夹具侧不重置重启进度 */
  private async ensurePendingVersion(
    task: InstanceTask,
    inst: FixtureInstance | undefined,
    events: DeploymentEvent[],
  ): Promise<void> {
    if (!inst) return;
    if (inst.status !== 'starting' && inst.status !== 'stuck_starting') return;
    if (inst.desiredVersion === task.fromVersion) return;
    try {
      await this.client.retarget(task.instanceId, task.fromVersion);
      events.push({
        at: Date.now(),
        type: 'rollback_adopted',
        instanceId: task.instanceId,
        message: `修正在途重启的待生效版本为 ${task.fromVersion}（不重置重启进度）`,
        detail: { retarget: true, version: task.fromVersion },
      });
      task.waitingReason = `沿用当前重启进度，待生效版本已修正为发布前版本 ${task.fromVersion}`;
      task.waitingReasonAt = Date.now();
    } catch (err) {
      if (err instanceof FixtureError && err.isConflict) {
        // 状态恰好在请求间变化（可能已就绪）：下一周期对账 + 归位会改走重新摘流
        task.waitingReason = `版本修正请求冲突（${err.message}），下一周期按夹具状态对账`;
        task.waitingReasonAt = Date.now();
        return;
      }
      throw err;
    }
  }

  private noteAdoption(task: InstanceTask, reason: string): void {
    task.waitingReason = reason;
    task.waitingReasonAt = Date.now();
  }
}

function observed(instanceId: string, message: string): DeploymentEvent {
  return { at: Date.now(), type: 'observed', instanceId, message };
}

function adoptionEvent(instanceId: string, message: string): DeploymentEvent {
  return { at: Date.now(), type: 'rollback_adopted', instanceId, message };
}

export type { InstanceProgress };
