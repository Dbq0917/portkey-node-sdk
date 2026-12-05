import { RetryBudgetExhaustedError } from './errors';

export interface RetryBudgetOptions {
  /** Retry tokens available per window. Every actual retry deducts one. */
  maxRetries: number;
  /** Fixed window length in milliseconds. Defaults to `60000`. */
  windowMs?: number;
  /** Clock injection (epoch milliseconds). Defaults to `Date.now`. */
  now?: () => number;
}

export interface RetryBudgetSnapshot {
  maxRetries: number;
  windowMs: number;
  used: number;
  remaining: number;
  windowStart: number;
  /** Milliseconds until the current window resets. `0` when tokens remain. */
  retryAfterMs: number;
}

export interface RetryAttemptInfo {
  /** 1-based retry ordinal (the first retry is `1`). */
  attempt: number;
  error: unknown;
  delayMs: number;
  remaining: number;
}

export interface RetryRunOptions {
  /** Return `false` to propagate the error immediately without consuming a token. */
  isRetryable?: (error: unknown, attempt: number) => boolean;
  /** Backoff before retry `retryIndex` (1-based). Defaults to no delay. */
  delayMs?: (retryIndex: number, error: unknown) => number;
  /** Scheduler used to wait for backoff. Defaults to `setTimeout`. */
  sleep?: (delayMs: number) => Promise<void>;
  /** Invoked after a retry token has been consumed and before the wait. */
  onRetry?: (info: RetryAttemptInfo) => void;
  /**
   * When `true`, throw {@link RetryBudgetExhaustedError} once the window
   * budget is spent. Defaults to `false`, in which case the original last
   * error is handed back to the caller.
   */
  throwBudgetError?: boolean;
}

const defaultSleep = (delayMs: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, delayMs);
  });

/**
 * Process-local, fixed-window retry budget.
 *
 * The counter lives in memory only (as required: the retry cap is per process)
 * and is shared by every request that draws from the same instance, so one
 * pathological request cannot drain the retry headroom of the whole chain.
 */
export class RetryBudget {
  readonly maxRetries: number;
  readonly windowMs: number;
  private readonly nowFn: () => number;
  private usedCount = 0;
  private windowStartedAt: number;

  constructor(options: RetryBudgetOptions) {
    if (!Number.isInteger(options.maxRetries) || options.maxRetries < 0) {
      throw new RangeError(
        'RetryBudget option "maxRetries" must be a non-negative integer'
      );
    }
    this.maxRetries = options.maxRetries;
    this.windowMs = options.windowMs ?? 60_000;
    if (!Number.isFinite(this.windowMs) || this.windowMs <= 0) {
      throw new RangeError(
        'RetryBudget option "windowMs" must be a positive number'
      );
    }
    this.nowFn = options.now ?? (() => Date.now());
    this.windowStartedAt = this.nowFn();
  }

  private rollWindowIfDue(): void {
    const current = this.nowFn();
    if (current - this.windowStartedAt >= this.windowMs) {
      this.windowStartedAt = current;
      this.usedCount = 0;
    }
  }

  /**
   * Deduct `count` retry tokens from the current window.
   * Returns `false` and deducts nothing when the budget is insufficient.
   */
  consume(count = 1): boolean {
    if (!Number.isInteger(count) || count <= 0) {
      throw new RangeError('consume count must be a positive integer');
    }
    this.rollWindowIfDue();
    if (this.usedCount + count > this.maxRetries) {
      return false;
    }
    this.usedCount += count;
    return true;
  }

  /** Alias for {@link consume} with one token. */
  acquire(): boolean {
    return this.consume(1);
  }

  /** Tokens still available in the current window. */
  remaining(): number {
    this.rollWindowIfDue();
    return Math.max(0, this.maxRetries - this.usedCount);
  }

  snapshot(): RetryBudgetSnapshot {
    this.rollWindowIfDue();
    const now = this.nowFn();
    return {
      maxRetries: this.maxRetries,
      windowMs: this.windowMs,
      used: this.usedCount,
      remaining: Math.max(0, this.maxRetries - this.usedCount),
      windowStart: this.windowStartedAt,
      retryAfterMs: Math.max(0, this.windowMs - (now - this.windowStartedAt)),
    };
  }

  /** Reset the counter and start a fresh window. */
  reset(): void {
    this.usedCount = 0;
    this.windowStartedAt = this.nowFn();
  }

  /**
   * Run `operation` with retries paid from this shared window budget.
   *
   * The first attempt is free; every retry consumes exactly one token. When
   * a retry is needed but the budget is empty, the last error is propagated
   * unchanged so the caller (or the next fallback layer) can handle it.
   */
  async run<T>(
    operation: (attempt: number) => Promise<T> | T,
    options: RetryRunOptions = {}
  ): Promise<T> {
    const sleep = options.sleep ?? defaultSleep;
    let attempt = 0;
    let lastError: unknown;

    for (;;) {
      try {
        return await operation(attempt);
      } catch (error) {
        lastError = error;
        const retryable = options.isRetryable
          ? options.isRetryable(error, attempt)
          : true;
        if (!retryable) {
          throw error;
        }

        if (!this.consume()) {
          if (options.throwBudgetError) {
            const snapshot = this.snapshot();
            throw new RetryBudgetExhaustedError({
              used: snapshot.used,
              maxRetries: this.maxRetries,
              windowMs: this.windowMs,
              retryAfterMs: snapshot.retryAfterMs,
              lastError,
            });
          }
          throw error;
        }

        const retryIndex = attempt + 1;
        const delayMs = options.delayMs
          ? options.delayMs(retryIndex, error)
          : 0;
        options.onRetry?.({
          attempt: retryIndex,
          error,
          delayMs,
          remaining: this.remaining(),
        });
        if (delayMs > 0) {
          await sleep(delayMs);
        }
        attempt = retryIndex;
      }
    }
  }
}

/** Functional wrapper around {@link RetryBudget.run}. */
export async function runWithRetryBudget<T>(
  budget: RetryBudget,
  operation: (attempt: number) => Promise<T> | T,
  options?: RetryRunOptions
): Promise<T> {
  return budget.run(operation, options);
}
