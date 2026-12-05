import { createHash, randomUUID } from 'node:crypto';
import {
  copyFileSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import {
  CircuitOpenError,
  ProbeInProgressError,
  ProbeTimeoutError,
} from './errors';

export const LEDGER_FORMAT = 'portkey-reliability-health-ledger';
export const LEDGER_VERSION = 1;
export const PROBE_CLAIM_FORMAT = 'portkey-health-probe-claim';

export const DEFAULT_FAILURE_THRESHOLD = 5;
export const DEFAULT_COOLDOWN_MS = 30_000;
export const DEFAULT_PROBE_TIMEOUT_MS = 10_000;

export type TargetHealthState = 'closed' | 'open' | 'half-open';

/** Durable health record for one routing target (provider / endpoint). */
export interface TargetHealthRecord {
  target: string;
  /** `closed` = healthy and serving traffic; `open` = removed after threshold; `half-open` = one probe in flight. */
  state: TargetHealthState;
  consecutiveFailures: number;
  threshold: number;
  cooldownMs: number;
  /** Epoch ms when the circuit last opened. */
  openedAt: number | null;
  /** Epoch ms when the current probe started. */
  probeStartedAt: number | null;
  /** Epoch ms by which the current probe must have settled. */
  probeDeadline: number | null;
  totalSuccesses: number;
  totalFailures: number;
  lastError: string | null;
  updatedAt: number;
  /** Monotonic revision for this target record. */
  revision: number;
}

export interface HealthLedgerLogger {
  warn?: (message: string, ...args: unknown[]) => void;
  info?: (message: string, ...args: unknown[]) => void;
}

export interface HealthLedgerOptions {
  /** Directory that holds `health-ledger.json`, its backup and probe claims. */
  dir: string;
  /** Ledger file name inside `dir`. Defaults to `health-ledger.json`. */
  fileName?: string;
  /** Consecutive failures before a target is removed. Defaults to `5`. */
  failureThreshold?: number;
  /** Cooldown in ms before a single probe is allowed. Defaults to `30000`. */
  cooldownMs?: number;
  /** Time budget in ms for the single probe. Defaults to `10000`. */
  probeTimeoutMs?: number;
  /** Clock injection (epoch ms). Defaults to `Date.now`. */
  now?: () => number;
  /** Keep a `.<fileName>.bak` last-good copy. Defaults to `true`. */
  backup?: boolean;
  logger?: HealthLedgerLogger;
}

export interface LedgerRecoveryInfo {
  source: 'backup' | 'quarantine';
  ledgerPath: string;
  backupPath?: string;
  quarantinedPath?: string;
  reason: string;
  message: string;
  at: number;
}

export interface TargetSnapshot {
  target: string;
  state: TargetHealthState;
  consecutiveFailures: number;
  failureThreshold: number;
  cooldownMs: number;
  openedAt: number | null;
  cooldownRemainingMs: number;
  probeInProgress: boolean;
  probeDeadline: number | null;
  totalSuccesses: number;
  totalFailures: number;
  lastError: string | null;
  revision: number;
}

export interface ExecuteTargetOptions {
  /** Caller cancellation signal; it also aborts the guarded call/probe. */
  signal?: AbortSignal;
  /** Per-call override of the probe time budget. */
  probeTimeoutMs?: number;
}

export type GuardedTargetFn<T> = (signal: AbortSignal) => Promise<T> | T;

/** A held probe slot. Pass it to {@link HealthLedger.releaseProbe}. */
export interface ProbeLease {
  target: string;
  deadline: number;
  /** @internal */
  slot: ProbeSlot;
}

type GateDecision =
  | { kind: 'allow' }
  | { kind: 'probe'; lease: ProbeLease }
  | { kind: 'reject'; error: CircuitOpenError };

interface LedgerEnvelope {
  format: string;
  version: number;
  updatedAt: number;
  checksum: string;
  records: Record<string, TargetHealthRecord>;
}

interface ProbeClaim {
  format: typeof PROBE_CLAIM_FORMAT;
  target: string;
  ownerId: string;
  nonce: string;
  pid: number;
  startedAt: number;
  deadline: number;
}

interface ProbeSlot {
  target: string;
  startedAt: number;
  deadline: number;
  claim: ProbeClaim;
}

interface ReadResult<T> {
  ok: true;
  value: T;
}

interface ReadFailure {
  ok: false;
  missing: boolean;
  reason: string;
}

// Duck-typed on `code` rather than `instanceof Error`: fs errors can originate
// from another realm (e.g. Jest's vm test environment) where `instanceof`
// against the local Error constructor is false.
const isErrnoCode = (error: unknown, code: string): boolean =>
  typeof error === 'object' &&
  error !== null &&
  (error as { code?: unknown }).code === code;

const toErrorMessage = (error: unknown): string | null => {
  if (typeof error === 'string') return error;
  if (typeof error === 'object' && error !== null) {
    const message = (error as { message?: unknown }).message;
    if (typeof message === 'string' && message.length > 0) {
      return message;
    }
    try {
      return JSON.stringify(error);
    } catch {
      return String(error);
    }
  }
  if (error === null || error === undefined) return null;
  return String(error);
};

const checksumOf = (records: unknown): string =>
  createHash('sha256')
    .update(JSON.stringify(records ?? {}))
    .digest('hex');

const requirePositiveInteger = (
  value: number | undefined,
  fallback: number,
  name: string
): number => {
  if (value === undefined) return fallback;
  if (!Number.isInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive integer`);
  }
  return value;
};

const requireNonNegativeNumber = (
  value: number | undefined,
  fallback: number,
  name: string
): number => {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative number`);
  }
  return value;
};

const asNonNegativeInteger = (value: unknown, field: string): number => {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) {
    throw new Error(`record field "${field}" must be a non-negative integer`);
  }
  return value;
};

const asFiniteNumber = (value: unknown, field: string): number => {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new Error(`record field "${field}" must be a finite number`);
  }
  return value;
};

const asNullableFiniteNumber = (
  value: unknown,
  field: string
): number | null => {
  if (value === null || value === undefined) return null;
  return asFiniteNumber(value, field);
};

function validateRecord(raw: unknown): TargetHealthRecord {
  if (typeof raw !== 'object' || raw === null) {
    throw new Error('record is not an object');
  }
  const record = raw as RawHealthRecord;
  if (
    typeof record['target'] !== 'string' ||
    record['target'].trim().length === 0
  ) {
    throw new Error('record.target must be a non-empty string');
  }
  const state = record['state'];
  if (state !== 'closed' && state !== 'open' && state !== 'half-open') {
    throw new Error(`record.state is invalid: ${String(state)}`);
  }
  return {
    target: record['target'],
    state,
    consecutiveFailures: asNonNegativeInteger(
      record['consecutiveFailures'],
      'consecutiveFailures'
    ),
    threshold:
      asNonNegativeInteger(record['threshold'], 'threshold') ||
      DEFAULT_FAILURE_THRESHOLD,
    cooldownMs: (() => {
      const value = record['cooldownMs'];
      if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) {
        throw new Error('record.cooldownMs must be a non-negative number');
      }
      return value;
    })(),
    openedAt: asNullableFiniteNumber(record['openedAt'], 'openedAt'),
    probeStartedAt: asNullableFiniteNumber(
      record['probeStartedAt'],
      'probeStartedAt'
    ),
    probeDeadline: asNullableFiniteNumber(
      record['probeDeadline'],
      'probeDeadline'
    ),
    totalSuccesses: asNonNegativeInteger(
      record['totalSuccesses'],
      'totalSuccesses'
    ),
    totalFailures: asNonNegativeInteger(
      record['totalFailures'],
      'totalFailures'
    ),
    lastError:
      typeof record['lastError'] === 'string' ? record['lastError'] : null,
    updatedAt: asFiniteNumber(record['updatedAt'], 'updatedAt'),
    revision: asNonNegativeInteger(record['revision'], 'revision'),
  };
}

interface RawHealthRecord {
  target?: unknown;
  state?: unknown;
  consecutiveFailures?: unknown;
  threshold?: unknown;
  cooldownMs?: unknown;
  openedAt?: unknown;
  probeStartedAt?: unknown;
  probeDeadline?: unknown;
  totalSuccesses?: unknown;
  totalFailures?: unknown;
  lastError?: unknown;
  updatedAt?: unknown;
  revision?: unknown;
}

function validateEnvelope(parsed: unknown): LedgerEnvelope {
  if (typeof parsed !== 'object' || parsed === null) {
    throw new Error('ledger document is not a JSON object');
  }
  const envelope = parsed as Partial<LedgerEnvelope>;
  if (envelope.format !== LEDGER_FORMAT) {
    throw new Error(`unexpected format "${String(envelope.format)}"`);
  }
  if (envelope.version !== LEDGER_VERSION) {
    throw new Error(`unsupported ledger version ${String(envelope.version)}`);
  }
  if (typeof envelope.checksum !== 'string' || envelope.checksum.length === 0) {
    throw new Error('ledger checksum is missing');
  }
  if (typeof envelope.records !== 'object' || envelope.records === null) {
    throw new Error('ledger records are missing');
  }
  const records = envelope.records as Record<string, unknown>;
  if (checksumOf(records) !== envelope.checksum) {
    throw new Error('checksum mismatch (ledger may be torn or tampered)');
  }
  const validated: Record<string, TargetHealthRecord> = {};
  for (const [key, rawRecord] of Object.entries(records)) {
    const record = validateRecord(rawRecord);
    if (key !== record.target) {
      throw new Error(
        `record key "${key}" does not match target "${record.target}"`
      );
    }
    validated[key] = record;
  }
  return {
    format: LEDGER_FORMAT,
    version: LEDGER_VERSION,
    updatedAt: asFiniteNumber(envelope.updatedAt, 'updatedAt'),
    checksum: envelope.checksum,
    records: validated,
  };
}

/**
 * Disk-backed health ledger for model provider targets.
 *
 * State machine per target:
 * - `closed`: normal traffic; consecutive failures accumulate.
 * - `open`: once failures reach the threshold the target is removed and all
 *   calls fail fast with {@link CircuitOpenError} until `cooldownMs` elapses.
 * - `half-open`: exactly one time-bounded probe is admitted. The probe slot is
 *   guarded in-process (synchronous single-flight map) and across instances
 *   sharing the ledger directory (exclusive claim file with a TTL). Concurrent
 *   callers are rejected with {@link ProbeInProgressError} until the probe
 *   settles; success closes the target, failure reopens a fresh cooldown.
 *
 * The ledger document is written atomically (temp file + rename) with a
 * SHA-256 checksum and a last-good backup. A torn/corrupt document is restored
 * from the backup or quarantined and replaced with an empty ledger, so a bad
 * file is never interpreted as "all healthy".
 */
export class HealthLedger {
  /** Recovery performed during construction or a later disk reload, if any. */
  recovery: LedgerRecoveryInfo | null = null;

  private readonly dir: string;
  private readonly fileName: string;
  private readonly filePath: string;
  private readonly backupPath: string;
  private readonly claimsDir: string;
  private readonly defaultThreshold: number;
  private readonly defaultCooldownMs: number;
  private readonly defaultProbeTimeoutMs: number;
  private readonly nowFn: () => number;
  private readonly backupEnabled: boolean;
  private readonly logger: HealthLedgerLogger | undefined;
  private readonly ownerId: string;

  private readonly records = new Map<string, TargetHealthRecord>();
  private readonly slots = new Map<string, ProbeSlot>();
  private docMtimeMs = 0;
  private docSize = 0;
  private writeSequence = 0;

  constructor(options: HealthLedgerOptions) {
    if (
      !options ||
      typeof options.dir !== 'string' ||
      options.dir.length === 0
    ) {
      throw new RangeError('HealthLedger requires a non-empty "dir" option');
    }
    this.dir = options.dir;
    this.fileName = options.fileName ?? 'health-ledger.json';
    this.filePath = join(this.dir, this.fileName);
    this.backupPath = `${this.filePath}.bak`;
    this.claimsDir = join(this.dir, 'claims');
    this.defaultThreshold = requirePositiveInteger(
      options.failureThreshold,
      DEFAULT_FAILURE_THRESHOLD,
      'failureThreshold'
    );
    this.defaultCooldownMs = requireNonNegativeNumber(
      options.cooldownMs,
      DEFAULT_COOLDOWN_MS,
      'cooldownMs'
    );
    this.defaultProbeTimeoutMs = requirePositiveInteger(
      options.probeTimeoutMs,
      DEFAULT_PROBE_TIMEOUT_MS,
      'probeTimeoutMs'
    );
    this.nowFn = options.now ?? (() => Date.now());
    this.backupEnabled = options.backup ?? true;
    this.logger = options.logger;
    this.ownerId = `${process.pid}-${randomUUID().slice(0, 8)}`;

    mkdirSync(this.dir, { recursive: true });
    mkdirSync(this.claimsDir, { recursive: true });
    this.removeStaleTempFiles();
    this.recovery = this.loadFromDisk();
  }

  /** All targets currently known to the ledger. */
  listTargets(): string[] {
    this.syncFromDisk();
    return Array.from(this.records.keys());
  }

  /** Durable snapshot of one target's health state. */
  snapshot(target: string): TargetSnapshot {
    this.syncFromDisk();
    const record = this.getOrCreateRecord(target);
    const now = this.nowFn();
    const slot = this.slots.get(target);
    const cooldownRemainingMs =
      record.state === 'open'
        ? Math.max(
            0,
            record.cooldownMs - (now - (record.openedAt ?? record.updatedAt))
          )
        : 0;
    return {
      target: record.target,
      state: record.state,
      consecutiveFailures: record.consecutiveFailures,
      failureThreshold: record.threshold,
      cooldownMs: record.cooldownMs,
      openedAt: record.openedAt,
      cooldownRemainingMs,
      probeInProgress: Boolean(slot) || record.state === 'half-open',
      probeDeadline: record.probeDeadline,
      totalSuccesses: record.totalSuccesses,
      totalFailures: record.totalFailures,
      lastError: record.lastError,
      revision: record.revision,
    };
  }

  getState(target: string): TargetHealthState {
    return this.snapshot(target).state;
  }

  /** True while the target is removed or a probe is still in flight. */
  isOpen(target: string): boolean {
    const snapshot = this.snapshot(target);
    if (snapshot.probeInProgress) return true;
    return snapshot.state === 'open' && snapshot.cooldownRemainingMs > 0;
  }

  /** True only for a healthy `closed` target that may take normal traffic. */
  canSend(target: string): boolean {
    return this.snapshot(target).state === 'closed';
  }

  /**
   * Run `fn` behind the ledger gate.
   *
   * - Healthy target: `fn` runs as a normal call; its outcome updates the
   *   consecutive-failure counter and may trip the circuit.
   * - Open target inside cooldown: rejects with {@link CircuitOpenError}
   *   without invoking `fn`.
   * - Cooldown elapsed: this caller becomes the single time-bounded probe;
   *   every concurrent caller (same process or another ledger instance on
   *   the same directory) gets {@link ProbeInProgressError}.
   */
  async execute<T>(
    target: string,
    fn: GuardedTargetFn<T>,
    options: ExecuteTargetOptions = {}
  ): Promise<T> {
    if (typeof target !== 'string' || target.trim().length === 0) {
      throw new RangeError('target must be a non-empty string');
    }
    if (typeof fn !== 'function') {
      throw new TypeError('execute requires a function');
    }
    const decision = this.decide(target, options.probeTimeoutMs);
    if (decision.kind === 'reject') {
      throw decision.error;
    }
    if (decision.kind === 'probe') {
      return this.runProbe(target, fn, options, decision.lease);
    }
    return this.runNormal(target, fn, options);
  }

  /**
   * Manually report a successful observation for a target. This closes the
   * circuit and resets the failure streak; also useful for integrations that
   * own their own request loop.
   */
  recordSuccess(target: string): TargetHealthRecord {
    this.syncFromDisk();
    const record = this.getOrCreateRecord(target);
    const now = this.nowFn();
    record.totalSuccesses += 1;
    record.updatedAt = now;
    if (record.state !== 'closed' || record.consecutiveFailures > 0) {
      record.state = 'closed';
      record.consecutiveFailures = 0;
      record.openedAt = null;
      record.probeStartedAt = null;
      record.probeDeadline = null;
      record.lastError = null;
      record.revision += 1;
      this.persist();
    }
    return record;
  }

  /**
   * Manually report a failed observation. The streak is persisted; reaching
   * the target threshold removes the target and starts the cooldown.
   */
  recordFailure(target: string, error?: unknown): TargetHealthRecord {
    this.syncFromDisk();
    const record = this.getOrCreateRecord(target);
    const now = this.nowFn();
    record.consecutiveFailures += 1;
    record.totalFailures += 1;
    record.lastError = toErrorMessage(error);
    record.updatedAt = now;
    record.revision += 1;
    if (
      record.state === 'closed' &&
      record.consecutiveFailures >= record.threshold
    ) {
      record.state = 'open';
      record.openedAt = now;
      record.probeStartedAt = null;
      record.probeDeadline = null;
    }
    this.persist();
    return record;
  }

  /**
   * Acquire the exclusive probe slot for a target after cooldown.
   * Throws {@link CircuitOpenError} while cooling down or
   * {@link ProbeInProgressError} when another probe owns the slot.
   */
  acquireProbe(
    target: string,
    options: { probeTimeoutMs?: number } = {}
  ): ProbeLease {
    const decision = this.decide(target, options.probeTimeoutMs);
    if (decision.kind === 'reject') {
      throw decision.error;
    }
    if (decision.kind === 'allow') {
      throw new Error(
        `Target "${target}" is healthy (closed); a probe is only acquired after the cooldown elapses.`
      );
    }
    return decision.lease;
  }

  /** Settle a lease returned by {@link acquireProbe} and persist the result. */
  releaseProbe(
    lease: ProbeLease,
    outcome: 'success' | 'failure',
    error?: unknown
  ): TargetHealthRecord {
    const { target, slot } = lease;
    const record = this.records.get(target) ?? this.getOrCreateRecord(target);
    const now = this.nowFn();
    if (outcome === 'success') {
      record.state = 'closed';
      record.consecutiveFailures = 0;
      record.openedAt = null;
      record.probeStartedAt = null;
      record.probeDeadline = null;
      record.lastError = null;
      record.totalSuccesses += 1;
    } else {
      record.state = 'open';
      record.consecutiveFailures += 1;
      record.openedAt = now;
      record.probeStartedAt = null;
      record.probeDeadline = null;
      record.lastError = toErrorMessage(error);
      record.totalFailures += 1;
    }
    record.updatedAt = now;
    record.revision += 1;
    if (this.slots.get(target) === slot) {
      this.slots.delete(target);
    }
    this.releaseClaim(target, slot.claim);
    try {
      this.persist();
    } catch (persistError) {
      this.logger?.warn?.(
        'HealthLedger failed to persist probe outcome',
        persistError
      );
    }
    return record;
  }

  /** Drop one target (or every target) from the ledger and persist the reset. */
  reset(target?: string): void {
    if (target === undefined) {
      for (const slot of this.slots.values()) {
        this.releaseClaim(slot.target, slot.claim);
      }
      this.slots.clear();
      this.records.clear();
    } else {
      this.records.delete(target);
      const slot = this.slots.get(target);
      if (slot) {
        this.releaseClaim(target, slot.claim);
        this.slots.delete(target);
      }
      rmSync(this.claimPath(target), { force: true });
    }
    this.persist();
  }

  // ---------------------------------------------------------------------
  // Gate / state machine
  // ---------------------------------------------------------------------

  private decide(target: string, probeTimeoutOverride?: number): GateDecision {
    this.syncFromDisk();
    const now = this.nowFn();

    const localSlot = this.slots.get(target);
    if (localSlot) {
      return {
        kind: 'reject',
        error: new ProbeInProgressError(target, localSlot.deadline - now),
      };
    }

    const record = this.getOrCreateRecord(target);
    if (record.state === 'open') {
      const openedAt = record.openedAt ?? record.updatedAt;
      const remaining = record.cooldownMs - (now - openedAt);
      if (remaining > 0) {
        return {
          kind: 'reject',
          error: new CircuitOpenError(target, remaining),
        };
      }
    }

    if (record.state === 'closed') {
      return { kind: 'allow' };
    }

    // `half-open` without a local slot means a reloaded record (restart) or
    // a stale in-memory transition; the claim file TTL decides liveness.
    const probeTimeoutMs = requirePositiveInteger(
      probeTimeoutOverride,
      this.defaultProbeTimeoutMs,
      'probeTimeoutMs'
    );
    const deadline = now + probeTimeoutMs;
    const claim = this.acquireClaim(target, deadline);
    if (!claim) {
      const heldDeadline = this.readClaimDeadline(target);
      return {
        kind: 'reject',
        error: new ProbeInProgressError(
          target,
          (heldDeadline ?? deadline) - now
        ),
      };
    }

    record.state = 'half-open';
    record.probeStartedAt = now;
    record.probeDeadline = deadline;
    record.updatedAt = now;
    record.revision += 1;
    const slot: ProbeSlot = { target, startedAt: now, deadline, claim };
    this.slots.set(target, slot);

    try {
      this.persist();
    } catch (persistError) {
      this.slots.delete(target);
      this.releaseClaim(target, claim);
      this.logger?.warn?.(
        'HealthLedger failed to persist probe claim',
        persistError
      );
      throw persistError;
    }

    return { kind: 'probe', lease: { target, deadline, slot } };
  }

  private async runNormal<T>(
    target: string,
    fn: GuardedTargetFn<T>,
    options: ExecuteTargetOptions
  ): Promise<T> {
    const controller = new AbortController();
    const detach = this.linkExternalSignal(options.signal, controller);
    try {
      const result = await Promise.resolve().then(() => fn(controller.signal));
      this.recordSuccess(target);
      return result;
    } catch (error) {
      this.recordFailure(target, error);
      throw error;
    } finally {
      detach();
    }
  }

  private async runProbe<T>(
    target: string,
    fn: GuardedTargetFn<T>,
    options: ExecuteTargetOptions,
    lease: ProbeLease
  ): Promise<T> {
    const timeoutMs = options.probeTimeoutMs ?? this.defaultProbeTimeoutMs;
    const controller = new AbortController();
    const detach = this.linkExternalSignal(options.signal, controller);
    let timedOut = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const work = Promise.resolve().then(() => fn(controller.signal));
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        const timeoutError = new ProbeTimeoutError(target, timeoutMs);
        controller.abort(timeoutError);
        reject(timeoutError);
      }, timeoutMs);
    });

    try {
      const result = await Promise.race([work, timeout]);
      this.releaseProbe(lease, 'success');
      return result;
    } catch (error) {
      const settledError = timedOut
        ? new ProbeTimeoutError(target, timeoutMs, error)
        : error;
      this.releaseProbe(lease, 'failure', settledError);
      throw settledError;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      detach();
    }
  }

  private linkExternalSignal(
    external: AbortSignal | undefined,
    controller: AbortController
  ): () => void {
    if (!external) {
      return () => undefined;
    }
    if (external.aborted) {
      controller.abort(external.reason);
      return () => undefined;
    }
    const onAbort = (): void => controller.abort(external.reason);
    external.addEventListener('abort', onAbort, { once: true });
    return () => external.removeEventListener('abort', onAbort);
  }

  // ---------------------------------------------------------------------
  // Disk persistence, validation and self-recovery
  // ---------------------------------------------------------------------

  private getOrCreateRecord(target: string): TargetHealthRecord {
    const existing = this.records.get(target);
    if (existing) {
      return existing;
    }
    const now = this.nowFn();
    const record: TargetHealthRecord = {
      target,
      state: 'closed',
      consecutiveFailures: 0,
      threshold: this.defaultThreshold,
      cooldownMs: this.defaultCooldownMs,
      openedAt: null,
      probeStartedAt: null,
      probeDeadline: null,
      totalSuccesses: 0,
      totalFailures: 0,
      lastError: null,
      updatedAt: now,
      revision: 0,
    };
    this.records.set(target, record);
    return record;
  }

  private persist(): void {
    const recordsObject: Record<string, TargetHealthRecord> = {};
    for (const [key, record] of this.records) {
      recordsObject[key] = record;
    }
    const updatedAt = this.nowFn();
    const envelope: LedgerEnvelope = {
      format: LEDGER_FORMAT,
      version: LEDGER_VERSION,
      updatedAt,
      checksum: checksumOf(recordsObject),
      records: recordsObject,
    };
    const payload = `${JSON.stringify(envelope, null, 2)}\n`;
    const tempPath = join(
      this.dir,
      `.${this.fileName}.tmp-${process.pid}-${this.ownerId}-${++this
        .writeSequence}`
    );
    writeFileSync(tempPath, payload, 'utf8');
    renameSync(tempPath, this.filePath);
    if (this.backupEnabled) {
      try {
        copyFileSync(this.filePath, this.backupPath);
      } catch (error) {
        this.logger?.warn?.(
          'HealthLedger could not update the backup file',
          error
        );
      }
    }
    this.rememberFileStat();
  }

  private rememberFileStat(): void {
    try {
      const stats = statSync(this.filePath);
      this.docMtimeMs = stats.mtimeMs;
      this.docSize = stats.size;
    } catch {
      this.docMtimeMs = 0;
      this.docSize = -1;
    }
  }

  /** Re-read the ledger when another process/instance replaced it. */
  private syncFromDisk(): void {
    let stats;
    try {
      stats = statSync(this.filePath);
    } catch {
      return;
    }
    if (stats.mtimeMs === this.docMtimeMs && stats.size === this.docSize) {
      return;
    }
    const result = this.readEnvelope(this.filePath);
    if (result.ok) {
      this.hydrate(result.value);
      this.docMtimeMs = stats.mtimeMs;
      this.docSize = stats.size;
    } else if (!result.missing) {
      this.recovery = this.loadFromDisk();
    }
  }

  private readEnvelope(path: string): ReadResult<LedgerEnvelope> | ReadFailure {
    let text: string;
    try {
      text = readFileSync(path, 'utf8');
    } catch (error) {
      if (isErrnoCode(error, 'ENOENT')) {
        return {
          ok: false,
          missing: true,
          reason: 'ledger file does not exist',
        };
      }
      return { ok: false, missing: false, reason: (error as Error).message };
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch (error) {
      return {
        ok: false,
        missing: false,
        reason: `invalid JSON: ${(error as Error).message}`,
      };
    }
    try {
      return { ok: true, value: validateEnvelope(parsed) };
    } catch (error) {
      return { ok: false, missing: false, reason: (error as Error).message };
    }
  }

  private hydrate(envelope: LedgerEnvelope): void {
    this.records.clear();
    for (const record of Object.values(envelope.records)) {
      // A `half-open` marker only exists while the owning process is alive.
      // After a restart the probe holder is gone, so the target is back to
      // `open` and the cooldown/claim logic decides the next probe.
      if (record.state === 'half-open') {
        record.state = 'open';
        record.probeStartedAt = null;
        record.probeDeadline = null;
        if (record.openedAt === null) {
          record.openedAt = record.updatedAt;
        }
      }
      this.records.set(record.target, record);
    }
  }

  private loadFromDisk(): LedgerRecoveryInfo | null {
    const main = this.readEnvelope(this.filePath);
    if (main.ok) {
      this.hydrate(main.value);
      this.rememberFileStat();
      return null;
    }
    if (main.missing) {
      this.rememberFileStat();
      return null;
    }

    this.logger?.warn?.(
      `Health ledger is corrupt (${main.reason}); attempting last-good backup.`
    );
    const backup = this.readEnvelope(this.backupPath);
    if (backup.ok) {
      this.hydrate(backup.value);
      try {
        this.persist();
      } catch (error) {
        this.logger?.warn?.(
          'HealthLedger could not repair the main ledger from backup',
          error
        );
      }
      this.rememberFileStat();
      return {
        source: 'backup',
        ledgerPath: this.filePath,
        backupPath: this.backupPath,
        reason: main.reason,
        message: 'Corrupt ledger was restored from the last-good backup.',
        at: this.nowFn(),
      };
    }

    const quarantinedPath = this.quarantineFile(this.filePath);
    this.quarantineFile(this.backupPath);
    this.records.clear();
    try {
      this.persist();
    } catch (error) {
      this.logger?.warn?.(
        'HealthLedger could not write a fresh ledger after quarantine',
        error
      );
    }
    this.rememberFileStat();
    return {
      source: 'quarantine',
      ledgerPath: this.filePath,
      reason: main.reason,
      message: 'Corrupt ledger was quarantined; starting from an empty ledger.',
      at: this.nowFn(),
      ...(quarantinedPath ? { quarantinedPath } : {}),
    };
  }

  private quarantineFile(path: string): string | null {
    if (!this.fileExists(path)) {
      return null;
    }
    const quarantinedPath = `${path}.corrupt-${this.nowFn()}-${randomUUID().slice(
      0,
      8
    )}`;
    try {
      renameSync(path, quarantinedPath);
      return quarantinedPath;
    } catch {
      try {
        rmSync(path, { force: true });
      } catch {
        // Best effort; the fresh ledger write is what matters.
      }
      return null;
    }
  }

  private fileExists(path: string): boolean {
    try {
      statSync(path);
      return true;
    } catch {
      return false;
    }
  }

  private removeStaleTempFiles(): void {
    let entries: string[];
    try {
      entries = readdirSync(this.dir);
    } catch {
      return;
    }
    const prefix = `.${this.fileName}.tmp-`;
    for (const entry of entries) {
      if (entry.startsWith(prefix)) {
        try {
          rmSync(join(this.dir, entry), { force: true });
        } catch {
          // Leftover temp files are harmless; a future write uses a new name.
        }
      }
    }
  }

  // ---------------------------------------------------------------------
  // Cross-instance probe claims (exclusive create with a TTL)
  // ---------------------------------------------------------------------

  private claimPath(target: string): string {
    const safe =
      target.replace(/[^A-Za-z0-9_.-]+/g, '_').slice(0, 120) || 'target';
    const hash = createHash('sha1').update(target).digest('hex').slice(0, 8);
    return join(this.claimsDir, `${safe}-${hash}.claim`);
  }

  private readClaim(path: string): ProbeClaim | null {
    let text: string;
    try {
      text = readFileSync(path, 'utf8');
    } catch {
      return null;
    }
    try {
      const claim = JSON.parse(text) as Partial<ProbeClaim>;
      if (
        claim.format === PROBE_CLAIM_FORMAT &&
        typeof claim.target === 'string' &&
        typeof claim.nonce === 'string' &&
        typeof claim.deadline === 'number' &&
        Number.isFinite(claim.deadline)
      ) {
        return claim as ProbeClaim;
      }
      return null;
    } catch {
      return null;
    }
  }

  private readClaimDeadline(target: string): number | null {
    return this.readClaim(this.claimPath(target))?.deadline ?? null;
  }

  private removeClaimFile(path: string): void {
    try {
      rmSync(path, { force: true });
    } catch {
      // Ignored: the exclusive create retry will surface a persistent failure.
    }
  }

  /**
   * Atomically claim the probe slot on disk. Returns the claim when this
   * caller owns it, or `null` when a live probe (or an unreadable claim that
   * could not be stolen) blocks the target.
   */
  private acquireClaim(target: string, deadline: number): ProbeClaim | null {
    const path = this.claimPath(target);
    mkdirSync(this.claimsDir, { recursive: true });

    const claim: ProbeClaim = {
      format: PROBE_CLAIM_FORMAT,
      target,
      ownerId: this.ownerId,
      nonce: randomUUID(),
      pid: process.pid,
      startedAt: this.nowFn(),
      deadline,
    };
    try {
      writeFileSync(path, JSON.stringify(claim), { flag: 'wx' });
      return claim;
    } catch (error) {
      if (!isErrnoCode(error, 'EEXIST')) {
        throw error;
      }
    }

    const existing = this.readClaim(path);
    if (
      existing &&
      existing.target === target &&
      this.nowFn() < existing.deadline
    ) {
      return null;
    }

    // Stale claim (holder crashed or probe overran its deadline): steal it.
    this.removeClaimFile(path);
    const replacement: ProbeClaim = {
      ...claim,
      nonce: randomUUID(),
      startedAt: this.nowFn(),
    };
    try {
      writeFileSync(path, JSON.stringify(replacement), { flag: 'wx' });
      return replacement;
    } catch (error) {
      if (isErrnoCode(error, 'EEXIST')) {
        return null;
      }
      throw error;
    }
  }

  private releaseClaim(target: string, claim: ProbeClaim): void {
    const path = this.claimPath(target);
    const current = this.readClaim(path);
    if (current && current.nonce === claim.nonce) {
      this.removeClaimFile(path);
    }
  }
}
