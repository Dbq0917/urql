import type { ExecutionResult, Operation } from '../types';
import type { FetchBody } from '../internal';

/** A resumable position in a subscription stream. */
export type SubscriptionCursor = string | number;

/** Minimal synchronous storage interface used for subscription checkpoints.
 *
 * @remarks
 * This matches the part of `localStorage` and `sessionStorage` that the
 * `subscriptionExchange` needs. Storage calls are always treated as best-effort;
 * a throwing or unavailable storage implementation never stops a subscription.
 */
export interface SubscriptionCheckpointStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

/** Configuration for persisted, resumable subscription checkpoints.
 *
 * @remarks
 * When this option is passed to {@link SubscriptionExchangeOpts.checkpoint},
 * `subscriptionExchange` records the last event of each subscription, resumes
 * failed subscriptions from that position, and filters duplicate or stale
 * events before they reach the client.
 */
export interface SubscriptionCheckpointOptions {
  /** Storage used for checkpoints. Defaults to `localStorage` when available. */
  storage?: SubscriptionCheckpointStorage | null;

  /** Prefix for the per-subscription storage keys. Defaults to `@urql/subscription`. */
  key?: string;

  /** Legacy key containing a single global counter or event ID.
   *
   * @remarks
   * If no checkpoint exists for an operation, a value stored under this key is
   * used as its initial cursor. Numbers, numeric strings, and objects containing
   * `count`, `cursor`, `eventId`, or `lastEventId` are supported.
   * Defaults to {@link SubscriptionCheckpointOptions.key}.
   */
  legacyKey?: string | null;

  /** Extracts a stable event ID from an execution result. */
  getEventId?: (
    result: ExecutionResult,
    operation: Operation
  ) => SubscriptionCursor | null | undefined;

  /** Extracts the resumable cursor from an execution result.
   *
   * @remarks
   * This defaults to {@link SubscriptionCheckpointOptions.getEventId}.
   */
  getCursor?: (
    result: ExecutionResult,
    operation: Operation
  ) => SubscriptionCursor | null | undefined;

  /** Compares two cursors. It should return a negative number if the first
   * cursor is older, a positive number if it is newer, and zero if equal.
   * Defaults to numeric comparison for numbers and numeric strings, and lexical
   * comparison for other strings.
   */
  compareCursor?: (a: SubscriptionCursor, b: SubscriptionCursor) => number;

  /** Adds the last checkpoint to the request sent for a (re)subscription.
   * Defaults to adding `extensions.lastEventId`.
   */
  applyCursor?: (
    request: FetchBody,
    cursor: SubscriptionCursor,
    operation: Operation
  ) => FetchBody;

  /** Reconnects failed subscriptions.
   *
   * @remarks
   * Reconnecting is enabled by default when checkpoints are configured. Pass
   * `false` to keep failures terminal.
   */
  reconnect?: boolean | SubscriptionReconnectOptions;

  /** Maximum number of recently seen event IDs retained per subscription.
   * Defaults to `100`.
   */
  maxSeenIds?: number;
}

/** Options controlling automatic reconnection. */
export interface SubscriptionReconnectOptions {
  /** Initial delay before reconnecting, in milliseconds. Defaults to `500`. */
  initialDelayMs?: number;

  /** Maximum delay between reconnection attempts, in milliseconds.
   * Defaults to `10_000`.
   */
  maxDelayMs?: number;

  /** Maximum number of consecutive reconnection attempts. Defaults to `Infinity`. */
  maxAttempts?: number;

  /** Called before reconnecting. Return `false` to make the error terminal. */
  retryIf?: (error: unknown, operation: Operation) => boolean;

  /** Reconnect when a transport completes without an error. Defaults to `false`. */
  reconnectOnComplete?: boolean;
}

/** Persisted checkpoint state for one subscription. */
export interface SubscriptionCheckpointState {
  cursor?: SubscriptionCursor;
  seenIds?: readonly string[];
}

interface PersistedCheckpoint extends SubscriptionCheckpointState {
  version: 1;
}

const DEFAULT_KEY = '@urql/subscription';
const DEFAULT_MAX_SEEN_IDS = 100;

const CURSOR_KEYS = [
  'cursor',
  'lastEventId',
  'lastEventID',
  'eventId',
  'eventID',
  'sequence',
  'seq',
  'offset',
  'id',
] as const;

const toCursor = (value: unknown): SubscriptionCursor | undefined => {
  if (typeof value === 'string') return value || undefined;
  if (typeof value === 'number' && isFinite(value)) return value;
  return undefined;
};

const primitiveId = (value: unknown): string | undefined => {
  if (typeof value === 'string') return value || undefined;
  if (typeof value === 'number' && isFinite(value)) return String(value);
  return undefined;
};

const readKey = (value: Record<string, any>, keys: readonly string[]) => {
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    if (key in value) {
      const cursor = toCursor(value[key]);
      if (cursor !== undefined) return cursor;
    }
  }
};

const readNestedCursor = (value: unknown): SubscriptionCursor | undefined => {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const cursor = readNestedCursor(value[i]);
      if (cursor !== undefined) return cursor;
    }
  } else if (value && typeof value === 'object') {
    const record = value as Record<string, any>;
    const direct = readKey(record, CURSOR_KEYS);
    if (direct !== undefined) return direct;

    for (const key in record) {
      if (Object.prototype.hasOwnProperty.call(record, key)) {
        const cursor = readNestedCursor(record[key]);
        if (cursor !== undefined) return cursor;
      }
    }
  }
};

const defaultEvent = (
  result: ExecutionResult
): { cursor?: SubscriptionCursor; id?: string } => {
  const payload = result.payload || result;
  const extensions = payload.extensions;
  let cursor: SubscriptionCursor | undefined;

  if (extensions) {
    cursor = readKey(extensions as Record<string, any>, CURSOR_KEYS);
  }

  if (cursor === undefined && payload.data) {
    cursor = readNestedCursor(payload.data);
  }

  return {
    cursor,
    id: primitiveId(cursor),
  };
};

/** Compares subscription cursors consistently for persisted watermarks. */
export const compareSubscriptionCursors = (
  a: SubscriptionCursor,
  b: SubscriptionCursor
): number => {
  if (a === b) return 0;
  if (typeof a === 'number' && typeof b === 'number') return a - b;

  const aNumber = typeof a === 'number' ? a : Number(a);
  const bNumber = typeof b === 'number' ? b : Number(b);
  if (
    isFinite(aNumber) &&
    isFinite(bNumber) &&
    String(a).trim() !== '' &&
    String(b).trim() !== ''
  ) {
    return aNumber - bNumber;
  }

  return a < b ? -1 : 1;
};

/** Adds a saved cursor to a subscription request. */
export const applySubscriptionCursor = (
  request: FetchBody,
  cursor: SubscriptionCursor
): FetchBody => ({
  ...request,
  extensions: {
    ...request.extensions,
    lastEventId: cursor,
  },
});

const safeStorage = (): SubscriptionCheckpointStorage | undefined => {
  try {
    if (typeof localStorage !== 'undefined') {
      const storage = localStorage;
      if (
        storage &&
        typeof storage.getItem === 'function' &&
        typeof storage.setItem === 'function'
      ) {
        return storage;
      }
    }
  } catch (_error) {
    // Accessing localStorage can throw in restricted browser contexts.
  }
};

const parseLegacyCursor = (value: unknown): SubscriptionCursor | undefined => {
  const cursor = toCursor(value);
  if (cursor !== undefined) return cursor;

  if (value && typeof value === 'object') {
    const record = value as Record<string, any>;
    const direct = readKey(record, [...CURSOR_KEYS, 'count', 'value']);
    if (direct !== undefined) return direct;

    if ('count' in record) return toCursor(record.count);
    if ('value' in record) return toCursor(record.value);
  }
};

const parseCheckpoint = (
  raw: string
): SubscriptionCheckpointState | undefined => {
  let parsed: any = raw;
  try {
    parsed = JSON.parse(raw);
  } catch (_error) {
    // Plain numeric/string counters are a supported legacy format.
  }

  const cursor = parseLegacyCursor(parsed);
  if (cursor !== undefined) {
    const seenIds =
      parsed && typeof parsed === 'object' && Array.isArray(parsed.seenIds)
        ? parsed.seenIds.filter((id: unknown) => typeof id === 'string' && id)
        : undefined;
    return { cursor, seenIds };
  }

  if (parsed && typeof parsed === 'object') {
    const seenIds = Array.isArray(parsed.seenIds)
      ? parsed.seenIds.filter((id: unknown) => typeof id === 'string' && id)
      : undefined;
    if (seenIds) return { seenIds };
  }
};

const mergeSeenIds = (
  current: readonly string[] | undefined,
  next: readonly string[] | undefined,
  limit: number
): string[] => {
  const seen: string[] = [];
  const add = (ids: readonly string[] | undefined) => {
    if (!ids) return;
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      if (id && seen.indexOf(id) < 0) seen.push(id);
    }
  };
  add(current);
  add(next);
  return seen.length > limit ? seen.slice(seen.length - limit) : seen;
};

/** Creates the best-effort checkpoint reader/writer used by `subscriptionExchange`. */
export const createSubscriptionCheckpointStore = (
  options: SubscriptionCheckpointOptions
) => {
  const storage =
    options.storage === undefined
      ? safeStorage()
      : options.storage || undefined;
  const key = options.key || DEFAULT_KEY;
  const legacyKey =
    options.legacyKey === undefined ? key : options.legacyKey || undefined;
  const maxSeenIds = options.maxSeenIds || DEFAULT_MAX_SEEN_IDS;
  const compareCursor = options.compareCursor || compareSubscriptionCursors;

  const operationKey = (operation: Operation) =>
    key + ':' + String(operation.key);

  const readRaw = (storageKey: string): string | null => {
    if (!storage) return null;
    try {
      return storage.getItem(storageKey);
    } catch (_error) {
      return null;
    }
  };

  const read = (operation: Operation): SubscriptionCheckpointState => {
    const current = storage ? readRaw(operationKey(operation)) : null;
    const legacy = legacyKey ? readRaw(legacyKey) : null;
    const parsed = current ? parseCheckpoint(current) : undefined;
    if (parsed) return parsed;
    if (legacy) return parseCheckpoint(legacy) || {};
    return {};
  };

  const write = (
    operation: Operation,
    state: SubscriptionCheckpointState
  ): SubscriptionCheckpointState => {
    const current = read(operation);
    const cursor =
      current.cursor !== undefined && state.cursor !== undefined
        ? compareCursor(current.cursor, state.cursor) >= 0
          ? current.cursor
          : state.cursor
        : state.cursor !== undefined
          ? state.cursor
          : current.cursor;
    const next: PersistedCheckpoint = {
      version: 1,
      cursor,
      seenIds: mergeSeenIds(current.seenIds, state.seenIds, maxSeenIds),
    };

    if (storage) {
      try {
        storage.setItem(operationKey(operation), JSON.stringify(next));
      } catch (_error) {
        // Storage may be full or disabled. Keep the in-memory checkpoint so
        // this subscription can still reconnect and emit results.
      }
    }

    return next;
  };

  return { read, write };
};

export const getSubscriptionEvent = (
  result: ExecutionResult,
  operation: Operation,
  options: SubscriptionCheckpointOptions
) => {
  const fallback = defaultEvent(result);
  const id = options.getEventId
    ? options.getEventId(result, operation)
    : fallback.id;
  const cursor = options.getCursor
    ? options.getCursor(result, operation)
    : options.getEventId
      ? id
      : fallback.cursor;
  const normalizedCursor = cursor == null ? undefined : toCursor(cursor);
  const normalizedId = id == null ? undefined : String(id);
  return {
    cursor: normalizedCursor,
    id:
      normalizedId ||
      (normalizedCursor !== undefined
        ? primitiveId(normalizedCursor)
        : undefined),
  };
};
