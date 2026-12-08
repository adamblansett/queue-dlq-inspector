const UUID_PATTERN =
  /\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi;
const ISO_TIMESTAMP_PATTERN =
  /\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b/gi;
const REDIS_STREAM_ID_PATTERN = /\b\d{10,16}-\d+\b/g;
const EMAIL_PATTERN = /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g;
const IPV4_PATTERN = /\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b/g;
const HEX_ID_PATTERN = /\b0x[0-9a-f]{4,}\b|\b[0-9a-f]{16,}\b/gi;
const PREFIXED_ID_PATTERN =
  /\b(?:ord|usr|cust|inv|tx|txn|pay|acct|req|msg|job|sub|evt|ent|item)_[A-Za-z0-9_-]{3,}\b/gi;
const KEY_VALUE_NUM_PATTERN =
  /\b(id|user_id|order_id|account_id|customer_id|attempt|retry|port)\s*([=:])\s*\d+\b/gi;
const HASH_NUM_PATTERN = /#\d+\b/g;
const PATH_NUM_PATTERN = /\/\d+\b/g;
const LARGE_NUM_PATTERN = /\b\d{4,}\b/g;

export function normalizeErrorSignature(errorMessage: string): string {
  const normalized = errorMessage
    .trim()
    .replace(UUID_PATTERN, '<uuid>')
    .replace(ISO_TIMESTAMP_PATTERN, '<timestamp>')
    .replace(REDIS_STREAM_ID_PATTERN, '<stream-id>')
    .replace(EMAIL_PATTERN, '<email>')
    .replace(IPV4_PATTERN, '<ip>')
    .replace(PREFIXED_ID_PATTERN, '<id>')
    .replace(HEX_ID_PATTERN, '<hex>')
    .replace(KEY_VALUE_NUM_PATTERN, '$1$2<num>')
    .replace(HASH_NUM_PATTERN, '#<num>')
    .replace(PATH_NUM_PATTERN, '/<num>')
    .replace(LARGE_NUM_PATTERN, '<num>')
    .replace(/\s+/g, ' ');

  return normalized.length > 0 ? normalized : 'Unknown error';
}

export function hashSignature(input: string): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, '0');
}
