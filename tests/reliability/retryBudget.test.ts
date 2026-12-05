import { RetryBudget, RetryBudgetExhaustedError } from '../../src/reliability';

describe('RetryBudget', () => {
    it('deducts tokens inside a fixed window and resets when the window elapses', () => {
        let current = 1_000;
        const budget = new RetryBudget({ maxRetries: 3, windowMs: 1_000, now: () => current });

        expect(budget.consume()).toBe(true);
        expect(budget.consume()).toBe(true);
        expect(budget.consume()).toBe(true);
        expect(budget.remaining()).toBe(0);
        expect(budget.consume()).toBe(false);
        expect(budget.snapshot().used).toBe(3);

        current += 999;
        expect(budget.consume()).toBe(false);
        current += 1;
        expect(budget.consume()).toBe(true);
        expect(budget.snapshot().used).toBe(1);
        expect(budget.remaining()).toBe(2);
    });

    it('rejects invalid configuration', () => {
        expect(() => new RetryBudget({ maxRetries: -1 })).toThrow(RangeError);
        expect(() => new RetryBudget({ maxRetries: 1.5 })).toThrow(RangeError);
        expect(() => new RetryBudget({ maxRetries: 1, windowMs: 0 })).toThrow(RangeError);
        const budget = new RetryBudget({ maxRetries: 1 });
        expect(() => budget.consume(0)).toThrow(RangeError);
    });

    it('does not spend tokens when the first attempt succeeds', async () => {
        const budget = new RetryBudget({ maxRetries: 2, windowMs: 60_000 });
        const operation = jest.fn(async () => 'ok');

        const result = await budget.run(operation);

        expect(result).toBe('ok');
        expect(operation).toHaveBeenCalledTimes(1);
        expect(budget.remaining()).toBe(2);
    });

    it('retries failures until success and charges one token per retry', async () => {
        const budget = new RetryBudget({ maxRetries: 3, windowMs: 60_000 });
        const onRetry = jest.fn();
        const operation = jest
            .fn()
            .mockRejectedValueOnce(new Error('500'))
            .mockRejectedValueOnce(new Error('timeout'))
            .mockResolvedValueOnce('recovered');

        const result = await budget.run(operation, { onRetry, delayMs: () => 0 });

        expect(result).toBe('recovered');
        expect(operation).toHaveBeenCalledTimes(3);
        expect(budget.snapshot().used).toBe(2);
        expect(onRetry).toHaveBeenCalledTimes(2);
        expect(onRetry.mock.calls[0]?.[0]).toMatchObject({ attempt: 1, remaining: 2 });
        expect(onRetry.mock.calls[1]?.[0]).toMatchObject({ attempt: 2, remaining: 1 });
    });

    it('hands the original error back once the window budget is exhausted', async () => {
        const budget = new RetryBudget({ maxRetries: 2, windowMs: 60_000 });
        const boom = new Error('bad request');
        const operation = jest.fn(async () => {
            throw boom;
        });

        await expect(budget.run(operation, { delayMs: () => 0 })).rejects.toBe(boom);
        expect(operation).toHaveBeenCalledTimes(3);
        expect(budget.snapshot().used).toBe(2);
        expect(budget.remaining()).toBe(0);
    });

    it('can throw a structured exhaustion error carrying the last cause', async () => {
        const budget = new RetryBudget({ maxRetries: 1, windowMs: 1_000 });
        const boom = new Error('upstream down');

        await expect(
            budget.run(async () => {
                throw boom;
            }, { delayMs: () => 0, throwBudgetError: true }),
        ).rejects.toBeInstanceOf(RetryBudgetExhaustedError);

        try {
            await budget.run(async () => {
                throw boom;
            }, { delayMs: () => 0, throwBudgetError: true });
            throw new Error('expected run to reject');
        } catch (error) {
            expect(error).toBeInstanceOf(RetryBudgetExhaustedError);
            const exhausted = error as RetryBudgetExhaustedError;
            expect(exhausted.used).toBe(1);
            expect(exhausted.maxRetries).toBe(1);
            expect(exhausted.lastError).toBe(boom);
        }
    });

    it('does not retry non-retryable errors and does not consume budget', async () => {
        const budget = new RetryBudget({ maxRetries: 3 });
        const fatal = new Error('400 invalid request');
        const operation = jest.fn(async () => {
            throw fatal;
        });

        await expect(
            budget.run(operation, { isRetryable: () => false }),
        ).rejects.toBe(fatal);
        expect(operation).toHaveBeenCalledTimes(1);
        expect(budget.remaining()).toBe(3);
    });

    it('shares the window budget across concurrent calls so one bad chain cannot drain it', async () => {
        const budget = new RetryBudget({ maxRetries: 1, windowMs: 60_000 });
        const alwaysFails = jest.fn(async () => {
            throw new Error('provider failure');
        });

        const outcomes = await Promise.allSettled([
            budget.run(alwaysFails, { delayMs: () => 0 }),
            budget.run(alwaysFails, { delayMs: () => 0 }),
        ]);

        expect(outcomes.every((outcome) => outcome.status === 'rejected')).toBe(true);
        // Two initial attempts + exactly one shared retry = 3 calls total.
        expect(alwaysFails).toHaveBeenCalledTimes(3);
        expect(budget.snapshot().used).toBe(1);
    });

    it('uses the injected sleep for backoff', async () => {
        const budget = new RetryBudget({ maxRetries: 1 });
        const sleep = jest.fn(async () => undefined);

        await budget.run(
            jest
                .fn()
                .mockRejectedValueOnce(new Error('fail'))
                .mockResolvedValueOnce('ok'),
            { delayMs: (attempt) => attempt * 25, sleep },
        );

        expect(sleep).toHaveBeenCalledWith(25);
    });

    it('reset restores the full budget', () => {
        const budget = new RetryBudget({ maxRetries: 2 });
        expect(budget.consume(2)).toBe(true);
        expect(budget.remaining()).toBe(0);
        budget.reset();
        expect(budget.remaining()).toBe(2);
    });
});
