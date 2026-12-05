/**
 * Offline end-to-end example for the reliability primitives:
 *   - `HealthLedger`: per-target, disk-persisted health book with threshold
 *     tripping, cooldown and a single time-bounded probe;
 *   - `RetryBudget`: process-local, windowed retry deduction.
 *
 * The "model provider" is a local fake, so the script needs no API keys and
 * no network. It demonstrates the two scenarios called out in the task:
 *   1. restart: a brand-new `HealthLedger` over the same directory restores
 *      the accumulated health record instead of starting from zero;
 *   2. concurrent probes: 20 simultaneous calls after cooldown release exactly
 *      one probe; the other 19 are fast-rejected while the probe is in flight.
 * It also shows ledger self-recovery from a torn file and the retry budget
 * handing the last error back once its window tokens are spent.
 *
 * Run with: `npx ts-node examples/healthLedger.ts`
 */
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
    CircuitOpenError,
    HealthLedger,
    ProbeInProgressError,
    RetryBudget,
} from '../src/reliability';

const sleep = (ms: number): Promise<void> =>
    new Promise((resolve) => {
        setTimeout(resolve, ms);
    });

const section = (title: string): void => {
    console.log(`\n=== ${title} ===`);
};

async function main(): Promise<void> {
    const dir = mkdtempSync(join(tmpdir(), 'portkey-health-ledger-example-'));
    console.log(`Ledger directory: ${dir}`);

    try {
        // Phase 1: consecutive errors reach the threshold and the target is
        // removed. Every state transition is persisted to the ledger file.
        section('1. Consecutive failures remove the bad provider');
        const ledger = new HealthLedger({
            dir,
            failureThreshold: 3,
            cooldownMs: 150,
            probeTimeoutMs: 1_000,
        });
        const failingProvider = async (): Promise<never> => {
            throw new Error('upstream provider returned 500');
        };

        for (let attempt = 1; attempt <= 3; attempt += 1) {
            try {
                await ledger.execute('model-provider-a', failingProvider);
            } catch (error) {
                console.log(`  attempt ${attempt} returned: ${(error as Error).message}`);
            }
        }
        console.log(`  circuit state after threshold: ${ledger.snapshot('model-provider-a').state}`);

        // Phase 2: simulate a process restart by constructing a fresh ledger
        // against the same on-disk directory.
        section('2. Restart restores the persisted health record');
        const restarted = new HealthLedger({
            dir,
            failureThreshold: 3,
            cooldownMs: 150,
            probeTimeoutMs: 1_000,
        });
        const restored = restarted.snapshot('model-provider-a');
        console.log(
            `  restored state=${restored.state} consecutiveFailures=${restored.consecutiveFailures} openedAt=${restored.openedAt}`,
        );
        if (restored.state !== 'open' || restored.consecutiveFailures !== 3) {
            throw new Error('restart failed to restore the open circuit');
        }

        // Phase 3: after the cooldown, many concurrent requests arrive at the
        // same target. The gate admits exactly one probe with a time budget;
        // every other caller is rejected until the probe settles.
        section('3. Concurrent calls after cooldown -> exactly one probe');
        await sleep(180); // real elapsed time exceeds the 150ms cooldown

        let probeCalls = 0;
        let probeInFlight = 0;
        let maxProbeConcurrency = 0;
        const probingProvider = async (signal: AbortSignal): Promise<string> => {
            probeCalls += 1;
            probeInFlight += 1;
            maxProbeConcurrency = Math.max(maxProbeConcurrency, probeInFlight);
            console.log(`  probe #${probeCalls} started (time-bounded by probeTimeoutMs)`);
            await sleep(60); // simulate one probe round-trip
            probeInFlight -= 1;
            if (signal.aborted) {
                throw new Error('probe was aborted by its timeout');
            }
            return 'provider recovered';
        };

        const startedAt = Date.now();
        const outcomes = await Promise.allSettled(
            Array.from({ length: 20 }, () =>
                restarted.execute('model-provider-a', probingProvider),
            ),
        );
        const fulfilled = outcomes.filter((outcome) => outcome.status === 'fulfilled').length;
        const probeSlotRejected = outcomes.filter(
            (outcome) =>
                outcome.status === 'rejected' &&
                outcome.reason instanceof ProbeInProgressError,
        ).length;
        const cooldownRejected = outcomes.filter(
            (outcome) =>
                outcome.status === 'rejected' &&
                outcome.reason instanceof CircuitOpenError &&
                !(outcome.reason instanceof ProbeInProgressError),
        ).length;

        console.log(`  probe invocations: ${probeCalls} (max concurrent probes: ${maxProbeConcurrency})`);
        console.log(
            `  results: fulfilled=${fulfilled}, probe-slot-rejected=${probeSlotRejected}, cooldown-rejected=${cooldownRejected}`,
        );
        console.log(`  batch elapsed=${Date.now() - startedAt}ms, final state=${restarted.getState('model-provider-a')}`);

        if (probeCalls !== 1 || maxProbeConcurrency !== 1) {
            throw new Error('expected exactly one probe to run');
        }
        if (fulfilled !== 1 || probeSlotRejected !== 19) {
            throw new Error('expected one probe winner and nineteen slot rejections');
        }

        const normalTraffic = await restarted.execute(
            'model-provider-a',
            async () => 'normal traffic resumed',
        );
        console.log(`  traffic after successful probe: ${normalTraffic}`);

        // Phase 4: a interrupted write leaves a truncated ledger. The next
        // ledger detects the bad document, restores from the backup (or
        // quarantines and starts empty) and keeps serving.
        section('4. Corrupt ledger is detected and self-recovered');
        writeFileSync(
            join(dir, 'health-ledger.json'),
            '{"format":"portkey-reliability-health-ledger","version":1,"records":',
        );
        const recovered = new HealthLedger({ dir, failureThreshold: 3, cooldownMs: 150 });
        console.log(`  recovery source: ${recovered.recovery?.source ?? 'none needed'}`);
        console.log(`  recovery detail: ${recovered.recovery?.message ?? '-'}`);
        const freshTargetResult = await recovered.execute('model-provider-b', async () => 'fresh target ok');
        console.log(`  ledger remains usable after recovery: ${freshTargetResult}`);

        // Phase 5: the process-local retry budget deducts one token per retry
        // inside a window. Once the tokens are gone the original error is
        // handed back to the caller instead of retrying without limit.
        section('5. Windowed retry budget caps retries process-wide');
        const flakyBudget = new RetryBudget({ maxRetries: 2, windowMs: 60_000 });
        let flakyAttempts = 0;
        const flakyCall = async (): Promise<string> => {
            flakyAttempts += 1;
            if (flakyAttempts < 3) {
                throw new Error(`transient failure #${flakyAttempts}`);
            }
            return 'succeeded on the third attempt';
        };
        const flakyResult = await flakyBudget.run(flakyCall, { delayMs: () => 1 });
        console.log(
            `  flaky call: ${flakyResult} (attempts=${flakyAttempts}, retries charged=${flakyBudget.snapshot().used})`,
        );

        const exhaustedBudget = new RetryBudget({ maxRetries: 2, windowMs: 60_000 });
        let brokenAttempts = 0;
        const brokenCall = async (): Promise<never> => {
            brokenAttempts += 1;
            throw new Error('permanently broken request');
        };
        try {
            await exhaustedBudget.run(brokenCall, { delayMs: () => 1 });
        } catch (error) {
            console.log(
                `  always-failing call stopped after ${brokenAttempts} attempts and ${exhaustedBudget.snapshot().used} charged retries`,
            );
            console.log(`  error handed back to caller: ${(error as Error).message}`);
        }

        console.log('\nExample completed successfully.');
    } finally {
        rmSync(dir, { recursive: true, force: true });
        console.log(`Cleaned up temporary ledger directory: ${dir}`);
    }
}

main().catch((error: unknown) => {
    console.error('Example failed:', error);
    process.exitCode = 1;
});
