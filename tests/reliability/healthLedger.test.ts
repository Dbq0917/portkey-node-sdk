import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
    CircuitOpenError,
    HealthLedger,
    LEDGER_FORMAT,
    ProbeInProgressError,
    ProbeTimeoutError,
    RetryBudget,
} from '../../src/reliability';

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

interface Clock {
    now: number;
    tick: (ms: number) => void;
}

const createClock = (start = 1_000_000): Clock => {
    const clock: Clock = {
        now: start,
        tick(ms: number) {
            clock.now += ms;
        },
    };
    return clock;
};

interface Deferred<T> {
    promise: Promise<T>;
    resolve: (value: T) => void;
    reject: (error: unknown) => void;
}

function deferred<T>(): Deferred<T> {
    let resolve!: (value: T) => void;
    let reject!: (error: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
        resolve = res;
        reject = rej;
    });
    return { promise, resolve, reject };
}

describe('HealthLedger persistence and restart', () => {
    const dirs: string[] = [];

    const createDir = (): string => {
        const dir = mkdtempSync(join(tmpdir(), 'health-ledger-test-'));
        dirs.push(dir);
        return dir;
    };

    afterEach(() => {
        for (const dir of dirs.splice(0)) {
            rmSync(dir, { recursive: true, force: true });
        }
    });

    it('persists the failure streak and open circuit and restores them in a new instance', () => {
        const dir = createDir();
        const clock = createClock();
        const options = {
            dir,
            failureThreshold: 3,
            cooldownMs: 10_000,
            probeTimeoutMs: 5_000,
            now: () => clock.now,
        };

        const ledger = new HealthLedger(options);
        ledger.recordFailure('provider-a', new Error('boom-1'));
        ledger.recordFailure('provider-a', 'boom-2');

        const document = JSON.parse(readFileSync(join(dir, 'health-ledger.json'), 'utf8')) as {
            format: string;
            checksum: string;
            records: Record<string, { consecutiveFailures: number }>;
        };
        expect(document.format).toBe(LEDGER_FORMAT);
        expect(typeof document.checksum).toBe('string');
        expect(document.checksum.length).toBeGreaterThan(0);
        expect(document.records['provider-a']?.consecutiveFailures).toBe(2);

        // Simulate a process restart: a brand-new ledger over the same directory.
        const restarted = new HealthLedger(options);
        expect(restarted.snapshot('provider-a').consecutiveFailures).toBe(2);
        expect(restarted.getState('provider-a')).toBe('closed');

        restarted.recordFailure('provider-a', new Error('boom-3'));
        expect(restarted.getState('provider-a')).toBe('open');
        expect(restarted.snapshot('provider-a').openedAt).toBe(clock.now);

        // A second restart keeps the tripped state and the cooldown deadline.
        const restartedAgain = new HealthLedger(options);
        const snapshot = restartedAgain.snapshot('provider-a');
        expect(snapshot.state).toBe('open');
        expect(snapshot.openedAt).toBe(clock.now);
        expect(snapshot.cooldownRemainingMs).toBe(10_000);
        expect(restartedAgain.isOpen('provider-a')).toBe(true);
        expect(restartedAgain.canSend('provider-a')).toBe(false);
    });

    it('covers restart followed by concurrent probes with exactly one probe call', async () => {
        const dir = createDir();
        const clock = createClock();
        const options = {
            dir,
            failureThreshold: 1,
            cooldownMs: 50,
            probeTimeoutMs: 5_000,
            now: () => clock.now,
        };

        const beforeRestart = new HealthLedger(options);
        beforeRestart.recordFailure('recovered-provider', new Error('trip'));
        expect(beforeRestart.getState('recovered-provider')).toBe('open');

        // Process restarts with the durable ledger on disk.
        const afterRestart = new HealthLedger(options);
        expect(afterRestart.getState('recovered-provider')).toBe('open');
        clock.tick(50);

        const probe = jest.fn(async () => {
            await sleep(20);
            return 'probe-ok';
        });
        const calls = Array.from({ length: 8 }, () =>
            afterRestart.execute('recovered-provider', probe),
        );
        const results = await Promise.allSettled(calls);

        expect(probe).toHaveBeenCalledTimes(1);
        const fulfilled = results.filter(
            (result): result is PromiseFulfilledResult<string> => result.status === 'fulfilled',
        );
        const rejected = results.filter(
            (result): result is PromiseRejectedResult => result.status === 'rejected',
        );
        expect(fulfilled).toHaveLength(1);
        expect(fulfilled[0]?.value).toBe('probe-ok');
        expect(rejected).toHaveLength(7);
        for (const result of rejected) {
            expect(result.reason).toBeInstanceOf(ProbeInProgressError);
        }
        expect(afterRestart.getState('recovered-provider')).toBe('closed');
    });
});

describe('HealthLedger threshold and cooldown', () => {
    const dirs: string[] = [];
    const createDir = (): string => {
        const dir = mkdtempSync(join(tmpdir(), 'health-ledger-test-'));
        dirs.push(dir);
        return dir;
    };
    afterEach(() => {
        for (const dir of dirs.splice(0)) {
            rmSync(dir, { recursive: true, force: true });
        }
    });

    it('trips at the threshold and fast-fails while open without invoking the call', async () => {
        const dir = createDir();
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 2,
            cooldownMs: 10_000,
            now: () => clock.now,
        });
        const failing = jest.fn(async () => {
            throw new Error('500');
        });

        await expect(ledger.execute('p', failing)).rejects.toThrow('500');
        await expect(ledger.execute('p', failing)).rejects.toThrow('500');
        expect(failing).toHaveBeenCalledTimes(2);
        expect(ledger.getState('p')).toBe('open');
        expect(ledger.snapshot('p').consecutiveFailures).toBe(2);

        const blocked = jest.fn(async () => 'must not run');
        await expect(ledger.execute('p', blocked)).rejects.toBeInstanceOf(CircuitOpenError);
        expect(blocked).not.toHaveBeenCalled();
        expect(ledger.snapshot('p').cooldownRemainingMs).toBe(10_000);
    });

    it('allows one probe after cooldown and closes the target on success', async () => {
        const dir = createDir();
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 1,
            cooldownMs: 100,
            probeTimeoutMs: 5_000,
            now: () => clock.now,
        });

        await expect(
            ledger.execute('p', async () => {
                throw new Error('down');
            }),
        ).rejects.toThrow('down');
        expect(ledger.getState('p')).toBe('open');

        clock.tick(100);
        const probe = jest.fn(async () => 'healthy');
        await expect(ledger.execute('p', probe)).resolves.toBe('healthy');
        expect(probe).toHaveBeenCalledTimes(1);
        expect(ledger.getState('p')).toBe('closed');
        expect(ledger.snapshot('p').consecutiveFailures).toBe(0);

        const normal = jest.fn(async () => 'ok');
        await expect(ledger.execute('p', normal)).resolves.toBe('ok');
        expect(normal).toHaveBeenCalledTimes(1);
    });

    it('reopens a fresh cooldown when the probe fails', async () => {
        const dir = createDir();
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 1,
            cooldownMs: 100,
            now: () => clock.now,
        });

        await expect(
            ledger.execute('p', async () => {
                throw new Error('trip');
            }),
        ).rejects.toThrow('trip');

        clock.tick(100);
        await expect(
            ledger.execute('p', async () => {
                throw new Error('still down');
            }),
        ).rejects.toThrow('still down');

        const snapshot = ledger.snapshot('p');
        expect(snapshot.state).toBe('open');
        expect(snapshot.openedAt).toBe(clock.now);
        expect(snapshot.cooldownRemainingMs).toBe(100);

        const blocked = jest.fn(async () => 'no');
        await expect(ledger.execute('p', blocked)).rejects.toBeInstanceOf(CircuitOpenError);
        expect(blocked).not.toHaveBeenCalled();

        clock.tick(100);
        const probe = jest.fn(async () => 'recovered');
        await expect(ledger.execute('p', probe)).resolves.toBe('recovered');
        expect(probe).toHaveBeenCalledTimes(1);
        expect(ledger.getState('p')).toBe('closed');
    });

    it('rejects a late caller while the single probe is still pending', async () => {
        const dir = createDir();
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 1,
            cooldownMs: 0,
            probeTimeoutMs: 5_000,
            now: () => clock.now,
        });
        ledger.recordFailure('p', new Error('trip'));

        const gate = deferred<string>();
        const probe = jest.fn(() => gate.promise);
        const winner = ledger.execute('p', probe);
        await sleep(10);

        expect(probe).toHaveBeenCalledTimes(1);
        const lateCall = jest.fn(async () => 'late');
        await expect(ledger.execute('p', lateCall)).rejects.toBeInstanceOf(ProbeInProgressError);
        expect(lateCall).not.toHaveBeenCalled();
        expect(probe).toHaveBeenCalledTimes(1);
        expect(ledger.snapshot('p').probeInProgress).toBe(true);

        gate.resolve('done');
        await expect(winner).resolves.toBe('done');
        expect(ledger.getState('p')).toBe('closed');
    });

    it('coordinates one probe across two ledger instances sharing a directory', async () => {
        const dir = createDir();
        const clock = createClock();
        const options = {
            dir,
            failureThreshold: 1,
            cooldownMs: 1_000,
            probeTimeoutMs: 5_000,
            now: () => clock.now,
        };

        const machineA = new HealthLedger(options);
        machineA.recordFailure('shared-provider', new Error('trip'));

        // A second process/machine opening the same ledger directory.
        const machineB = new HealthLedger(options);
        expect(machineB.getState('shared-provider')).toBe('open');

        clock.tick(1_000);
        const probeA = jest.fn(async () => 'from-A');
        const probeB = jest.fn(async () => 'from-B');

        const results = await Promise.allSettled([
            machineA.execute('shared-provider', probeA),
            machineB.execute('shared-provider', probeB),
        ]);

        expect(probeA.mock.calls.length + probeB.mock.calls.length).toBe(1);
        const fulfilled = results.filter(
            (result): result is PromiseFulfilledResult<string> => result.status === 'fulfilled',
        );
        const rejected = results.filter(
            (result): result is PromiseRejectedResult => result.status === 'rejected',
        );
        expect(fulfilled).toHaveLength(1);
        expect(rejected).toHaveLength(1);
        expect(rejected[0]?.reason).toBeInstanceOf(ProbeInProgressError);

        const claimFiles = readdirSync(join(dir, 'claims')).filter((name) =>
            name.endsWith('.claim'),
        );
        expect(claimFiles).toHaveLength(0);

        const converged = new HealthLedger(options);
        expect(converged.getState('shared-provider')).toBe('closed');
    });

    it('steals an expired claim left by a crashed probe after restart', async () => {
        const dir = createDir();
        const clock = createClock(5_000);
        const options = {
            dir,
            failureThreshold: 1,
            cooldownMs: 0,
            probeTimeoutMs: 100,
            now: () => clock.now,
        };

        const crashed = new HealthLedger(options);
        crashed.recordFailure('p', new Error('trip'));
        // Acquire a probe slot and then "crash" without releasing it.
        crashed.acquireProbe('p');
        expect(readdirSync(join(dir, 'claims')).some((name) => name.endsWith('.claim'))).toBe(true);

        // New process, same directory; the claim deadline has passed.
        clock.tick(200);
        const restarted = new HealthLedger(options);
        const probe = jest.fn(async () => 'new-probe');
        await expect(restarted.execute('p', probe)).resolves.toBe('new-probe');
        expect(probe).toHaveBeenCalledTimes(1);
        expect(restarted.getState('p')).toBe('closed');
    });
});

describe('HealthLedger probe timeout', () => {
    const dirs: string[] = [];
    afterEach(() => {
        for (const dir of dirs.splice(0)) {
            rmSync(dir, { recursive: true, force: true });
        }
    });

    it('bounds the probe with a deadline, aborts its signal, and releases the slot', async () => {
        const dir = mkdtempSync(join(tmpdir(), 'health-ledger-timeout-'));
        dirs.push(dir);
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 1,
            cooldownMs: 0,
            probeTimeoutMs: 30,
            now: () => clock.now,
        });
        ledger.recordFailure('p', new Error('trip'));

        let capturedSignal: AbortSignal | undefined;
        const probe = jest.fn((signal: AbortSignal) => {
            capturedSignal = signal;
            return new Promise<never>((_resolve, reject) => {
                signal.addEventListener('abort', () => reject(new Error('probe ignored timeout')));
            });
        });

        await expect(ledger.execute('p', probe)).rejects.toBeInstanceOf(ProbeTimeoutError);
        expect(probe).toHaveBeenCalledTimes(1);
        expect(capturedSignal?.aborted).toBe(true);
        expect(ledger.getState('p')).toBe('open');

        // The slot/claim was released, so a fresh probe can run immediately.
        const recoveryProbe = jest.fn(async () => 'recovered');
        await expect(ledger.execute('p', recoveryProbe)).resolves.toBe('recovered');
        expect(recoveryProbe).toHaveBeenCalledTimes(1);
        expect(ledger.getState('p')).toBe('closed');
    }, 5_000);
});

describe('HealthLedger corruption recovery', () => {
    const dirs: string[] = [];
    const createDir = (): string => {
        const dir = mkdtempSync(join(tmpdir(), 'health-ledger-corrupt-'));
        dirs.push(dir);
        return dir;
    };
    afterEach(() => {
        for (const dir of dirs.splice(0)) {
            rmSync(dir, { recursive: true, force: true });
        }
    });

    it('restores a torn main ledger from the last-good backup', () => {
        const dir = createDir();
        const clock = createClock();
        const options = {
            dir,
            failureThreshold: 2,
            cooldownMs: 1_000,
            now: () => clock.now,
        };
        const ledger = new HealthLedger(options);
        ledger.recordFailure('p', new Error('one'));

        // Simulate an interrupted half-write to the main file.
        writeFileSync(join(dir, 'health-ledger.json'), '{"format":"portkey-reliability-health-ledger","version":1,"records":');

        const recovered = new HealthLedger(options);
        expect(recovered.recovery?.source).toBe('backup');
        expect(recovered.snapshot('p').consecutiveFailures).toBe(1);

        const repaired = JSON.parse(readFileSync(join(dir, 'health-ledger.json'), 'utf8')) as {
            format: string;
        };
        expect(repaired.format).toBe(LEDGER_FORMAT);

        recovered.recordFailure('p', new Error('two'));
        expect(recovered.getState('p')).toBe('open');
    });

    it('quarantines an unrecoverable ledger and starts from an empty book', () => {
        const dir = createDir();
        writeFileSync(join(dir, 'health-ledger.json'), 'this is not json');

        const ledger = new HealthLedger({ dir });
        expect(ledger.recovery?.source).toBe('quarantine');
        expect(ledger.recovery?.quarantinedPath).toContain('health-ledger.json.corrupt-');
        expect(
            readdirSync(dir).some((name) => name.includes('.corrupt-')),
        ).toBe(true);

        expect(ledger.listTargets()).toEqual([]);
        expect(ledger.canSend('fresh-target')).toBe(true);
        ledger.recordFailure('fresh-target', new Error('x'));

        const document = JSON.parse(readFileSync(join(dir, 'health-ledger.json'), 'utf8')) as {
            records: Record<string, { consecutiveFailures: number }>;
        };
        expect(document.records['fresh-target']?.consecutiveFailures).toBe(1);

        const restarted = new HealthLedger({ dir });
        expect(restarted.recovery).toBeNull();
        expect(restarted.snapshot('fresh-target').consecutiveFailures).toBe(1);
    });

    it('detects checksum tampering and falls back to the backup', () => {
        const dir = createDir();
        const ledger = new HealthLedger({ dir });
        ledger.recordFailure('p', new Error('recorded'));

        const path = join(dir, 'health-ledger.json');
        const document = JSON.parse(readFileSync(path, 'utf8')) as {
            records: Record<string, { consecutiveFailures: number }>;
        };
        const tamperedRecord = document.records['p'];
        if (!tamperedRecord) {
            throw new Error('expected record "p" in ledger document');
        }
        tamperedRecord.consecutiveFailures = 99;
        writeFileSync(path, JSON.stringify(document));

        const recovered = new HealthLedger({ dir });
        expect(recovered.recovery).not.toBeNull();
        expect(recovered.snapshot('p').consecutiveFailures).toBe(1);
    });

    it('never treats a truncated document as an all-healthy history', () => {
        const dir = createDir();
        writeFileSync(
            join(dir, 'health-ledger.json'),
            '{"records":{"p":{"state":"closed","consecutiveFailures":5',
        );

        const ledger = new HealthLedger({ dir, failureThreshold: 3 });
        expect(ledger.listTargets()).toEqual([]);
        expect(ledger.snapshot('p').consecutiveFailures).toBe(0);
    });

    it('supports the manual acquire/release probe lifecycle and reset', () => {
        const dir = createDir();
        const clock = createClock();
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 1,
            cooldownMs: 0,
            probeTimeoutMs: 1_000,
            now: () => clock.now,
        });
        ledger.recordFailure('p');

        const lease = ledger.acquireProbe('p');
        expect(lease.target).toBe('p');
        expect(ledger.snapshot('p').probeInProgress).toBe(true);
        expect(() => ledger.acquireProbe('p')).toThrow(ProbeInProgressError);

        ledger.releaseProbe(lease, 'success');
        expect(ledger.getState('p')).toBe('closed');
        expect(() => ledger.acquireProbe('p')).toThrow(/healthy/);

        ledger.reset('p');
        expect(ledger.listTargets()).toEqual([]);
        const restarted = new HealthLedger({ dir });
        expect(restarted.listTargets()).toEqual([]);
    });
});

describe('HealthLedger + RetryBudget composition', () => {
    it('does not burn retry budget on a circuit-open fast rejection', async () => {
        const dir = mkdtempSync(join(tmpdir(), 'health-ledger-combo-'));
        try {
            const clock = createClock();
            const ledger = new HealthLedger({
                dir,
                failureThreshold: 1,
                cooldownMs: 60_000,
                now: () => clock.now,
            });
            const budget = new RetryBudget({ maxRetries: 5, windowMs: 60_000, now: () => clock.now });
            const call = jest.fn(async () => {
                throw new Error('upstream 500');
            });
            const isRetryable = (error: unknown): boolean =>
                !(error instanceof CircuitOpenError || error instanceof ProbeInProgressError);

            // First attempt fails for real and trips the ledger; the paid retry
            // is rejected by the open circuit and the error propagates.
            await expect(
                budget.run(() => ledger.execute('p', call), {
                    isRetryable,
                    delayMs: () => 0,
                }),
            ).rejects.toBeInstanceOf(CircuitOpenError);
            expect(call).toHaveBeenCalledTimes(1);
            expect(budget.snapshot().used).toBe(1);
            expect(ledger.getState('p')).toBe('open');

            // Further requests fail fast without touching the provider or budget.
            const later = jest.fn(async () => 'served');
            await expect(
                budget.run(() => ledger.execute('p', later), { isRetryable }),
            ).rejects.toBeInstanceOf(CircuitOpenError);
            expect(later).not.toHaveBeenCalled();
            expect(budget.snapshot().used).toBe(1);
        } finally {
            rmSync(dir, { recursive: true, force: true });
        }
    });
});
