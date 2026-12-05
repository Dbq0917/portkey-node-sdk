export type ReliabilityErrorCode =
  | 'CIRCUIT_OPEN'
  | 'PROBE_IN_PROGRESS'
  | 'PROBE_TIMEOUT'
  | 'LEDGER_CORRUPT'
  | 'RETRY_BUDGET_EXHAUSTED';

/** Base class for every error produced by the reliability primitives. */
export class ReliabilityError extends Error {
  readonly code: ReliabilityErrorCode;

  constructor(code: ReliabilityErrorCode, message: string, cause?: unknown) {
    super(message);
    this.name = 'ReliabilityError';
    this.code = code;
    if (cause !== undefined) {
      Object.defineProperty(this, 'cause', { value: cause, enumerable: false });
    }
  }
}

type CircuitErrorCode = 'CIRCUIT_OPEN' | 'PROBE_IN_PROGRESS';

/**
 * Thrown (or rejected) when a target is temporarily removed from routing.
 * `ProbeInProgressError` is a subclass so callers can handle both with one
 * `instanceof CircuitOpenError` check.
 */
export class CircuitOpenError extends ReliabilityError {
  readonly target: string;
  readonly retryAfterMs: number;

  constructor(
    target: string,
    retryAfterMs: number,
    code: CircuitErrorCode = 'CIRCUIT_OPEN'
  ) {
    const probeInProgress = code === 'PROBE_IN_PROGRESS';
    const waitMs = Math.max(0, Math.ceil(retryAfterMs));
    super(
      code,
      probeInProgress
        ? `A probe for target "${target}" is already in flight; no other caller may grab it (${waitMs}ms of probe budget left).`
        : `Health ledger for target "${target}" is open: the target is temporarily removed and a single time-bounded probe will be allowed after ${waitMs}ms cooldown.`
    );
    this.name = probeInProgress ? 'ProbeInProgressError' : 'CircuitOpenError';
    this.target = target;
    this.retryAfterMs = waitMs;
  }
}

/** Raised when a caller tries to start a probe while one is already running. */
export class ProbeInProgressError extends CircuitOpenError {
  constructor(target: string, retryAfterMs: number) {
    super(target, retryAfterMs, 'PROBE_IN_PROGRESS');
  }
}

/** Raised when the single recovery probe exceeds its time budget. */
export class ProbeTimeoutError extends ReliabilityError {
  readonly target: string;
  readonly timeoutMs: number;

  constructor(target: string, timeoutMs: number, cause?: unknown) {
    super(
      'PROBE_TIMEOUT',
      `The time-bounded probe for target "${target}" exceeded ${timeoutMs}ms and was abandoned.`,
      cause
    );
    this.name = 'ProbeTimeoutError';
    this.target = target;
    this.timeoutMs = timeoutMs;
  }
}

/** Raised while validating a ledger document that cannot be trusted. */
export class LedgerCorruptionError extends ReliabilityError {
  readonly ledgerPath: string;

  constructor(ledgerPath: string, detail: string, cause?: unknown) {
    super(
      'LEDGER_CORRUPT',
      `Health ledger "${ledgerPath}" is unreadable or inconsistent: ${detail}`,
      cause
    );
    this.name = 'LedgerCorruptionError';
    this.ledgerPath = ledgerPath;
  }
}

/**
 * Optional error thrown by `RetryBudget.run` when the window budget is spent
 * and `throwBudgetError` is enabled. By default the original last error is
 * handed back to the caller unchanged.
 */
export class RetryBudgetExhaustedError extends ReliabilityError {
  readonly used: number;
  readonly maxRetries: number;
  readonly windowMs: number;
  readonly retryAfterMs: number;
  readonly lastError: unknown;

  constructor(params: {
    used: number;
    maxRetries: number;
    windowMs: number;
    retryAfterMs: number;
    lastError?: unknown;
  }) {
    super(
      'RETRY_BUDGET_EXHAUSTED',
      `Retry budget exhausted: ${params.used}/${params.maxRetries} retries consumed within a ${params.windowMs}ms window; the last error is returned to the caller.`
    );
    this.name = 'RetryBudgetExhaustedError';
    this.used = params.used;
    this.maxRetries = params.maxRetries;
    this.windowMs = params.windowMs;
    this.retryAfterMs = params.retryAfterMs;
    this.lastError = params.lastError;
  }
}
