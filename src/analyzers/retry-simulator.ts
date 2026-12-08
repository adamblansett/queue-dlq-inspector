import type {
  RetryStormOptions,
  RetryStormResult,
  RetryStrategy,
} from '../types.js';

interface SimJob {
  id: number;
  attempt: number;
  readyTick: number;
}

export function createMulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function validateSimulationOptions(options: RetryStormOptions): void {
  if (!Number.isFinite(options.concurrency) || options.concurrency < 1) {
    throw new Error('concurrency must be at least 1.');
  }
  if (
    !Number.isFinite(options.errorRate) ||
    options.errorRate < 0 ||
    options.errorRate > 1
  ) {
    throw new Error('errorRate must be between 0 and 1.');
  }
  if (!Number.isFinite(options.retries) || options.retries < 0) {
    throw new Error('retries must be 0 or greater.');
  }
  const validStrategies: RetryStrategy[] = [
    'fixed',
    'exponential-jitter',
    'circuit-breaker',
  ];
  if (!validStrategies.includes(options.strategy)) {
    throw new Error(`Invalid retry strategy: ${String(options.strategy)}`);
  }
}

export function simulateRetryStorm(
  options: RetryStormOptions,
): RetryStormResult {
  validateSimulationOptions(options);

  const concurrency = Math.round(options.concurrency);
  const retries = Math.round(options.retries);
  const errorRate = options.errorRate;
  const strategy = options.strategy;
  const seed = Math.round(options.seed ?? 42);
  const baseDelayTicks = Math.max(1, Math.round(options.baseDelayTicks ?? 1));
  const arrivalTicks = 10;
  const maxTicks = Math.max(60, Math.round(options.ticks ?? 240));
  const circuitFailureThreshold = options.circuitFailureThreshold ?? 0.5;
  const circuitCooldownTicks = Math.max(
    1,
    Math.round(options.circuitCooldownTicks ?? 5),
  );

  const rng = createMulberry32(seed);
  const queue: SimJob[] = [];
  let nextJobId = 1;

  const initialJobs = concurrency * arrivalTicks;
  let totalAttempts = 0;
  let succeededJobs = 0;
  let deadLetteredJobs = 0;
  let circuitShortCircuited = 0;
  let peakQueueDepth = 0;
  let duplicateDeliveriesWithoutIdempotency = 0;

  let circuitState: 'closed' | 'open' | 'half-open' = 'closed';
  let openUntilTick = -1;
  let ticksExecuted = 0;

  for (let tick = 0; tick < maxTicks; tick += 1) {
    ticksExecuted = tick + 1;

    if (tick < arrivalTicks) {
      for (let i = 0; i < concurrency; i += 1) {
        queue.push({ id: nextJobId, attempt: 1, readyTick: tick });
        nextJobId += 1;
      }
    }

    const readyJobs: SimJob[] = [];
    const deferredJobs: SimJob[] = [];

    for (const job of queue) {
      if (job.readyTick <= tick) {
        readyJobs.push(job);
      } else {
        deferredJobs.push(job);
      }
    }

    peakQueueDepth = Math.max(peakQueueDepth, readyJobs.length);

    if (readyJobs.length === 0 && deferredJobs.length === 0 && tick >= arrivalTicks) {
      ticksExecuted = tick;
      break;
    }

    queue.length = 0;
    for (const d of deferredJobs) {
      queue.push(d);
    }

    if (readyJobs.length === 0) {
      continue;
    }

    if (strategy === 'circuit-breaker' && circuitState === 'open') {
      if (tick < openUntilTick) {
        circuitShortCircuited += readyJobs.length;
        deadLetteredJobs += readyJobs.length;
        continue;
      }
      circuitState = 'half-open';
    }

    let tickAttempts = 0;
    let tickFailures = 0;

    const maxDispatch =
      strategy === 'circuit-breaker' && circuitState === 'half-open'
        ? Math.max(1, Math.min(readyJobs.length, Math.ceil(concurrency * 0.25)))
        : readyJobs.length;

    const toProcess = readyJobs.slice(0, maxDispatch);
    const postponed = readyJobs.slice(maxDispatch);
    for (const p of postponed) {
      p.readyTick = tick + 1;
      queue.push(p);
    }

    for (const job of toProcess) {
      totalAttempts += 1;
      tickAttempts += 1;

      if (job.attempt > 1 && rng() < 0.35) {
        duplicateDeliveriesWithoutIdempotency += 1;
      }

      const failed = rng() < errorRate;
      if (!failed) {
        succeededJobs += 1;
        continue;
      }

      tickFailures += 1;
      const retriesUsed = job.attempt - 1;
      if (retriesUsed >= retries) {
        deadLetteredJobs += 1;
        continue;
      }

      const nextAttempt = job.attempt + 1;
      let delayTicks = baseDelayTicks;

      if (strategy === 'exponential-jitter') {
        const exp = Math.pow(2, retriesUsed);
        const jitterFactor = 0.5 + rng();
        delayTicks = Math.max(1, Math.round(baseDelayTicks * exp * jitterFactor));
      } else if (strategy === 'circuit-breaker') {
        const exp = Math.pow(2, Math.min(retriesUsed, 4));
        delayTicks = Math.max(1, Math.round(baseDelayTicks * exp));
      }

      queue.push({
        id: job.id,
        attempt: nextAttempt,
        readyTick: tick + delayTicks,
      });
    }

    if (strategy === 'circuit-breaker' && tickAttempts > 0) {
      const failureRatio = tickFailures / tickAttempts;
      if (failureRatio >= circuitFailureThreshold) {
        circuitState = 'open';
        openUntilTick = tick + circuitCooldownTicks;
      } else if (circuitState === 'half-open') {
        circuitState = 'closed';
      }
    }
  }

  if (queue.length > 0) {
    deadLetteredJobs += queue.length;
  }

  const amplificationFactor = Number((totalAttempts / initialJobs).toFixed(3));

  return {
    strategy,
    seed,
    concurrency,
    errorRate,
    retries,
    ticksSimulated: ticksExecuted,
    initialJobs,
    totalAttempts,
    succeededJobs,
    deadLetteredJobs,
    circuitShortCircuited,
    amplificationFactor,
    peakQueueDepth,
    duplicateDeliveriesWithoutIdempotency,
  };
}

export function formatRetryStormMarkdown(result: RetryStormResult): string {
  const lines: string[] = [
    `# Retry Storm Simulation — \`${result.strategy}\` (seed=${result.seed})`,
    '',
    `- **Concurrency / Tick:** ${result.concurrency} (${result.initialJobs} initial jobs)`,
    `- **Error Rate:** ${(result.errorRate * 100).toFixed(1)}%`,
    `- **Max Retries:** ${result.retries}`,
    `- **Total Attempts:** ${result.totalAttempts}`,
    `- **Amplification Factor:** ${result.amplificationFactor}x`,
    `- **Peak Queue Depth:** ${result.peakQueueDepth}`,
    `- **Succeeded Jobs:** ${result.succeededJobs}`,
    `- **Dead-Lettered Jobs:** ${result.deadLetteredJobs}`,
    `- **Circuit Short-Circuited:** ${result.circuitShortCircuited}`,
    `- **Duplicate Deliveries (Without Idempotency):** ${result.duplicateDeliveriesWithoutIdempotency}`,
  ];
  return lines.join('\n');
}
