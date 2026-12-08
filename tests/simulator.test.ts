import { describe, expect, it } from 'vitest';
import { createMulberry32, simulateRetryStorm } from '../src/index.js';

describe('retry storm simulator', () => {
  it('produces identical deterministic results for the same Mulberry32 seed', () => {
    const rngA = createMulberry32(42);
    const rngB = createMulberry32(42);
    expect([rngA(), rngA(), rngA()]).toEqual([rngB(), rngB(), rngB()]);

    const runA = simulateRetryStorm({
      concurrency: 50,
      errorRate: 0.75,
      retries: 3,
      strategy: 'exponential-jitter',
      seed: 42,
    });
    const runB = simulateRetryStorm({
      concurrency: 50,
      errorRate: 0.75,
      retries: 3,
      strategy: 'exponential-jitter',
      seed: 42,
    });
    expect(runA).toEqual(runB);
  });

  it('returns baseline 1x amplification and zero duplicates when errorRate is 0', () => {
    const result = simulateRetryStorm({
      concurrency: 25,
      errorRate: 0,
      retries: 4,
      strategy: 'fixed',
      seed: 7,
    });

    expect(result.initialJobs).toBe(250);
    expect(result.totalAttempts).toBe(250);
    expect(result.succeededJobs).toBe(250);
    expect(result.deadLetteredJobs).toBe(0);
    expect(result.amplificationFactor).toBe(1);
    expect(result.peakQueueDepth).toBe(25);
    expect(result.duplicateDeliveriesWithoutIdempotency).toBe(0);
  });

  it('reduces peak runnable queue depth under exponential-jitter vs fixed retries', () => {
    const fixed = simulateRetryStorm({
      concurrency: 60,
      errorRate: 0.85,
      retries: 3,
      strategy: 'fixed',
      seed: 42,
    });

    const jitter = simulateRetryStorm({
      concurrency: 60,
      errorRate: 0.85,
      retries: 3,
      strategy: 'exponential-jitter',
      seed: 42,
    });

    expect(fixed.amplificationFactor).toBeGreaterThan(2.5);
    expect(fixed.peakQueueDepth).toBeGreaterThan(jitter.peakQueueDepth);
    expect(fixed.duplicateDeliveriesWithoutIdempotency).toBeGreaterThan(0);
  });

  it('caps total attempts, amplification, and duplicate deliveries when circuit-breaker trips', () => {
    const fixed = simulateRetryStorm({
      concurrency: 60,
      errorRate: 0.9,
      retries: 4,
      strategy: 'fixed',
      seed: 99,
    });

    const breaker = simulateRetryStorm({
      concurrency: 60,
      errorRate: 0.9,
      retries: 4,
      strategy: 'circuit-breaker',
      seed: 99,
    });

    expect(breaker.circuitShortCircuited).toBeGreaterThan(0);
    expect(breaker.totalAttempts).toBeLessThan(fixed.totalAttempts);
    expect(breaker.amplificationFactor).toBeLessThan(fixed.amplificationFactor);
    expect(breaker.duplicateDeliveriesWithoutIdempotency).toBeLessThan(
      fixed.duplicateDeliveriesWithoutIdempotency,
    );
  });
});
