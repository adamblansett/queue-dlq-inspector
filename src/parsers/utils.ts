export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function asString(value: unknown): string | undefined {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed.length > 0 ? trimmed : undefined;
  }
  if (typeof value === 'number' || typeof value === 'boolean') {
    return String(value);
  }
  return undefined;
}

export function asNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'string' && value.trim().length > 0) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return undefined;
}

export function parsePayload(
  raw: unknown,
): Record<string, unknown> | string | null {
  if (raw === undefined || raw === null) {
    return null;
  }
  if (isRecord(raw)) {
    return raw;
  }
  if (typeof raw === 'string') {
    const trimmed = raw.trim();
    if (trimmed.length === 0) {
      return null;
    }
    if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
      try {
        const parsed: unknown = JSON.parse(trimmed);
        if (isRecord(parsed)) {
          return parsed;
        }
      } catch {
        // Keep malformed JSON as raw string so poison-message detectors can inspect it.
      }
    }
    return raw;
  }
  return String(raw);
}

export function pickFirstString(
  candidates: Array<unknown>,
  fallback: string,
): string {
  for (const candidate of candidates) {
    const str = asString(candidate);
    if (str !== undefined) {
      return str;
    }
  }
  return fallback;
}

export function resolveReferenceNowMs(
  capturedAt: string | undefined,
  explicitNowMs: number | undefined,
): number {
  if (explicitNowMs !== undefined && Number.isFinite(explicitNowMs)) {
    return explicitNowMs;
  }
  if (capturedAt !== undefined) {
    const parsed = Date.parse(capturedAt);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return Date.now();
}

export function parseTimestampMs(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value < 1_000_000_000_000 ? value * 1000 : value;
  }
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed.length === 0) {
      return undefined;
    }
    const numeric = Number(trimmed);
    if (Number.isFinite(numeric)) {
      return numeric < 1_000_000_000_000 ? numeric * 1000 : numeric;
    }
    const parsed = Date.parse(trimmed);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return undefined;
}

export function computeAgeSeconds(
  timestampValue: unknown,
  referenceNowMs: number,
  fallbackSeconds = 0,
): number {
  const tsMs = parseTimestampMs(timestampValue);
  if (tsMs === undefined) {
    return Math.max(0, Math.round(fallbackSeconds));
  }
  return Math.max(0, Math.round((referenceNowMs - tsMs) / 1000));
}

export function extractQueueNameFromUrl(urlOrName: string): string {
  const trimmed = urlOrName.trim();
  if (!trimmed.includes('/')) {
    return trimmed;
  }
  const parts = trimmed.split('/').filter((segment) => segment.length > 0);
  return parts[parts.length - 1] ?? trimmed;
}

export function extractMessageTypeFromPayload(
  payload: Record<string, unknown> | string | null,
): string | undefined {
  if (!isRecord(payload)) {
    return undefined;
  }
  return pickFirstStringOrUndefined([
    payload.messageType,
    payload.type,
    payload.event,
    payload.eventType,
    payload.job,
    payload.jobName,
    payload.command,
    payload.action,
  ]);
}

export function extractErrorFromPayload(
  payload: Record<string, unknown> | string | null,
): string | undefined {
  if (!isRecord(payload)) {
    return undefined;
  }
  return pickFirstStringOrUndefined([
    payload.errorMessage,
    payload.error,
    payload.failureReason,
    payload.lastError,
    payload.reason,
  ]);
}

function pickFirstStringOrUndefined(candidates: Array<unknown>): string | undefined {
  for (const candidate of candidates) {
    const str = asString(candidate);
    if (str !== undefined) {
      return str;
    }
  }
  return undefined;
}
