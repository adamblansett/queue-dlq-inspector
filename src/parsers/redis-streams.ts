import type { DlqMessage, NormalizedDlqSnapshot, ParseOptions } from '../types.js';
import {
  asNumber,
  asString,
  extractErrorFromPayload,
  extractMessageTypeFromPayload,
  isRecord,
  parsePayload,
  pickFirstString,
} from './utils.js';

function parseStreamIdTimestampMs(streamId: string): number | undefined {
  const dashIndex = streamId.indexOf('-');
  const prefix = dashIndex === -1 ? streamId : streamId.slice(0, dashIndex);
  if (!/^\d{10,16}$/.test(prefix)) {
    return undefined;
  }
  const ms = Number(prefix);
  return Number.isFinite(ms) ? ms : undefined;
}

function isTupleEntry(entry: unknown): entry is unknown[] {
  return (
    Array.isArray(entry) &&
    entry.length >= 4 &&
    typeof entry[0] === 'string' &&
    typeof entry[2] === 'number' &&
    typeof entry[3] === 'number'
  );
}

export function isRedisStreamsSnapshot(snapshot: unknown): boolean {
  if (Array.isArray(snapshot)) {
    return snapshot.some(
      (entry) =>
        isTupleEntry(entry) ||
        (isRecord(entry) &&
          ('idleMs' in entry || 'idle_ms' in entry || 'consumer' in entry)),
    );
  }
  if (!isRecord(snapshot)) {
    return false;
  }
  const broker = asString(snapshot.broker)?.toLowerCase();
  if (broker === 'redis-streams' || broker === 'redis') {
    return true;
  }
  if (typeof snapshot.stream === 'string') {
    return true;
  }
  const list = snapshot.entries ?? snapshot.pending ?? snapshot.messages;
  if (!Array.isArray(list)) {
    return false;
  }
  return list.some(
    (entry) =>
      isTupleEntry(entry) ||
      (isRecord(entry) &&
        ('idleMs' in entry || 'idle_ms' in entry || 'consumer' in entry)),
  );
}

export function parseRedisStreamsSnapshot(
  snapshot: unknown,
  options: ParseOptions = {},
): NormalizedDlqSnapshot {
  let rawEntries: unknown[];
  let capturedAt: string | undefined;
  let streamName: string | undefined;

  if (Array.isArray(snapshot)) {
    rawEntries = snapshot;
  } else if (isRecord(snapshot)) {
    capturedAt = asString(snapshot.capturedAt);
    streamName = asString(snapshot.stream ?? snapshot.queue ?? snapshot.streamKey);
    const list = snapshot.entries ?? snapshot.pending ?? snapshot.messages;
    if (!Array.isArray(list)) {
      throw new Error(
        'Invalid Redis Streams DLQ snapshot: expected "entries", "pending", or "messages" array.',
      );
    }
    rawEntries = list;
  } else {
    throw new Error(
      'Invalid Redis Streams DLQ snapshot: expected an object or array of pending/claimed entries.',
    );
  }

  const capturedAtMs =
    options.nowMs ?? (capturedAt !== undefined ? Date.parse(capturedAt) : undefined);
  const validCapturedMs =
    capturedAtMs !== undefined && Number.isFinite(capturedAtMs)
      ? capturedAtMs
      : undefined;

  const queue = options.queue ?? streamName ?? 'redis-stream-dlq';

  const messages: DlqMessage[] = rawEntries.map((rawEntry, index) => {
    if (isTupleEntry(rawEntry)) {
      const id = asString(rawEntry[0]) ?? `redis-msg-${index + 1}`;
      const idleMs = asNumber(rawEntry[2]) ?? 0;
      const deliveryCount = Math.max(1, Math.round(asNumber(rawEntry[3]) ?? 1));
      const extraFields = isRecord(rawEntry[4]) ? rawEntry[4] : undefined;
      const payload = parsePayload(extraFields?.payload ?? extraFields ?? null);
      const streamTs = parseStreamIdTimestampMs(id);
      const ageSeconds =
        validCapturedMs !== undefined && streamTs !== undefined
          ? Math.max(0, Math.round((validCapturedMs - streamTs) / 1000))
          : Math.max(0, Math.round(idleMs / 1000));

      return {
        id,
        broker: 'redis-streams',
        queue,
        messageType: pickFirstString(
          [extraFields?.messageType, extractMessageTypeFromPayload(payload)],
          'redis.stream.entry',
        ),
        errorMessage: pickFirstString(
          [extraFields?.errorMessage, extraFields?.error, extractErrorFromPayload(payload)],
          'Pending Redis Stream entry exceeded consumer retry budget',
        ),
        deliveryCount,
        ageSeconds,
        payload,
      };
    }

    const entry = isRecord(rawEntry) ? rawEntry : {};
    const fields = isRecord(entry.fields) ? entry.fields : undefined;
    const id = pickFirstString(
      [entry.id, entry.messageId, fields?.id],
      `redis-msg-${index + 1}`,
    );

    const payload = parsePayload(
      entry.payload ?? entry.message ?? fields?.payload ?? fields ?? null,
    );

    const deliveryCount = Math.max(
      1,
      Math.round(
        asNumber(
          entry.deliveryCount ??
            entry.deliveries ??
            entry.deliveredCount ??
            fields?.deliveryCount,
        ) ?? 1,
      ),
    );

    const explicitAge = asNumber(entry.ageSeconds);
    const idleMs = asNumber(entry.idleMs ?? entry.idle_ms ?? entry.idle);
    const streamTs = parseStreamIdTimestampMs(id);

    let ageSeconds: number;
    if (explicitAge !== undefined) {
      ageSeconds = Math.max(0, Math.round(explicitAge));
    } else if (validCapturedMs !== undefined && streamTs !== undefined) {
      ageSeconds = Math.max(0, Math.round((validCapturedMs - streamTs) / 1000));
    } else if (idleMs !== undefined) {
      ageSeconds = Math.max(0, Math.round(idleMs / 1000));
    } else {
      ageSeconds = 0;
    }

    const messageType = pickFirstString(
      [
        entry.messageType,
        entry.type,
        fields?.messageType,
        fields?.type,
        extractMessageTypeFromPayload(payload),
      ],
      'redis.stream.entry',
    );

    const errorMessage = pickFirstString(
      [
        entry.errorMessage,
        entry.error,
        fields?.errorMessage,
        fields?.error,
        extractErrorFromPayload(payload),
      ],
      typeof payload === 'string' && payload.trim().startsWith('{')
        ? 'Malformed JSON payload in Redis Stream entry'
        : 'Redis Stream entry claimed after consumer failure',
    );

    return {
      id,
      broker: 'redis-streams',
      queue: pickFirstString([entry.stream, entry.queue, queue], queue),
      messageType,
      errorMessage,
      deliveryCount,
      ageSeconds,
      payload,
    };
  });

  return {
    broker: 'redis-streams',
    queue,
    ...(capturedAt ? { capturedAt } : {}),
    messages,
  };
}
