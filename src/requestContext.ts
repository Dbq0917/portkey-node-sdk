export type RequestAbortReason = 'user' | 'transport';

/**
 * Tracks the lifetime of a single request and distinguishes a caller initiated
 * cancellation from a transport level failure.
 */
export class RequestContext {
  readonly controller: AbortController;
  readonly signal: AbortSignal;

  private readonly userSignal?: AbortSignal;
  private userAbortListener: (() => void) | undefined;
  private abortReason?: RequestAbortReason;

  constructor(signal?: AbortSignal | null) {
    this.controller = new AbortController();
    this.signal = this.controller.signal;

    if (signal) {
      this.userSignal = signal;
      if (signal.aborted) {
        this.abort('user');
      } else {
        this.userAbortListener = () => this.abort('user');
        signal.addEventListener('abort', this.userAbortListener, {
          once: true,
        });
        // The caller may have aborted between the first check and the
        // listener registration.
        if (signal.aborted) {
          this.abort('user');
        }
      }
    }
  }

  get aborted(): boolean {
    return this.signal.aborted;
  }

  get abortedByUser(): boolean {
    return this.abortReason === 'user';
  }

  get abortedByTransport(): boolean {
    return this.abortReason === 'transport';
  }

  get abortedByJitter(): boolean {
    return this.abortedByTransport;
  }

  get reason(): RequestAbortReason | undefined {
    return this.abortReason;
  }

  abort(reason: RequestAbortReason = 'transport', cause?: unknown): void {
    if (this.signal.aborted) {
      return;
    }

    this.abortReason = reason;
    if (cause === undefined) {
      this.controller.abort();
      return;
    }

    const abortError =
      cause instanceof Error ? cause : new Error(String(cause));
    this.controller.abort(abortError);
  }

  whenAborted(): Promise<void> {
    if (this.signal.aborted) {
      return Promise.resolve();
    }

    return new Promise((resolve) => {
      const listener = () => {
        this.signal.removeEventListener('abort', listener);
        resolve();
      };
      this.signal.addEventListener('abort', listener, { once: true });
    });
  }

  dispose(): void {
    if (this.userSignal && this.userAbortListener) {
      this.userSignal.removeEventListener('abort', this.userAbortListener);
      this.userAbortListener = undefined;
    }
  }
}
