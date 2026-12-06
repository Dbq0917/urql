import { vi, expect, it } from 'vitest';

import { empty, fromValue, pipe, Source, subscribe } from 'wonka';

import type { Client } from '../client';
import type { Exchange, ExecutionResult, OperationResult } from '../types';
import { subscriptionOperation } from '../test-utils';
import type { FetchBody } from '../internal';
import type { SubscriptionForwarder, ObserverLike } from './subscription';
import type { SubscriptionCheckpointStorage } from './subscriptionCheckpoint';
import { subscriptionExchange } from './subscription';

class MemoryStorage implements SubscriptionCheckpointStorage {
  values = new Map<string, string>();

  getItem(key: string) {
    return this.values.has(key) ? this.values.get(key)! : null;
  }

  setItem(key: string, value: string) {
    this.values.set(key, value);
  }
}

type TestSubscriber = {
  observer: ObserverLike<ExecutionResult>;
  unsubscribe: ReturnType<typeof vi.fn>;
};

const event = (id: number): ExecutionResult => ({
  data: {
    event: {
      id,
      text: `Event ${id}`,
    },
  },
  extensions: {
    cursor: id,
  },
});

const flush = async () => {
  await Promise.resolve();
  await Promise.resolve();
};

const wait = (ms = 0) => new Promise(resolve => setTimeout(resolve, ms));

const connect = (
  exchange: Exchange,
  args: Parameters<Exchange>[0],
  results: OperationResult[]
) => {
  return pipe(
    fromValue(subscriptionOperation),
    exchange(args),
    subscribe(result => {
      results.push(result);
    })
  );
};

it('resumes from the last cursor and ignores duplicates after reconnecting', async () => {
  const subscribers: TestSubscriber[] = [];
  const requests: FetchBody[] = [];
  const storage = new MemoryStorage();
  const forwardSubscription: SubscriptionForwarder = request => ({
    subscribe(observer) {
      const unsubscribe = vi.fn();
      subscribers.push({ observer, unsubscribe });
      requests.push(request);
      return { unsubscribe };
    },
  });
  const client = { reexecuteOperation: vi.fn() } as unknown as Client;
  const exchange = subscriptionExchange({
    forwardSubscription,
    checkpoint: {
      key: 'monitor',
      storage,
      reconnect: { initialDelayMs: 0, maxDelayMs: 0, maxAttempts: 5 },
      applyCursor(request, cursor) {
        return {
          ...request,
          extensions: { ...request.extensions, cursor },
        };
      },
    },
  });
  const results: OperationResult[] = [];

  const subscription = connect(
    exchange,
    {
      client,
      dispatchDebug: vi.fn(),
      forward: () => empty as Source<OperationResult>,
    },
    results
  );

  await flush();
  expect(subscribers).toHaveLength(1);
  subscribers[0].observer.next(event(1));
  subscribers[0].observer.next(event(2));
  subscribers[0].observer.error(new Error('socket closed'));

  await wait();
  expect(subscribers).toHaveLength(2);
  expect(requests[1].extensions).toMatchObject({ cursor: 2 });

  subscribers[1].observer.next(event(2));
  subscribers[1].observer.next(event(1));
  subscribers[1].observer.next(event(3));

  expect(results).toHaveLength(3);
  expect(results[2].data).toMatchObject({ event: { id: 3 } });
  subscription.unsubscribe();
});

it('does not repeat writes or renders for the same event', async () => {
  const subscribers: TestSubscriber[] = [];
  const requests: FetchBody[] = [];
  const storage = new MemoryStorage();
  const setItem = vi.spyOn(storage, 'setItem');
  const forwardSubscription: SubscriptionForwarder = request => ({
    subscribe(observer) {
      subscribers.push({ observer, unsubscribe: vi.fn() });
      requests.push(request);
      return { unsubscribe: vi.fn() };
    },
  });
  const client = { reexecuteOperation: vi.fn() } as unknown as Client;
  const exchange = subscriptionExchange({
    forwardSubscription,
    checkpoint: {
      key: 'monitor',
      storage,
      reconnect: false,
    },
  });
  const results: OperationResult[] = [];

  const subscription = connect(
    exchange,
    {
      client,
      dispatchDebug: vi.fn(),
      forward: () => empty as Source<OperationResult>,
    },
    results
  );

  await flush();
  subscribers[0].observer.next(event(1));
  subscribers[0].observer.next(event(1));
  subscribers[0].observer.next(event(0));

  expect(results).toHaveLength(1);
  expect(setItem).toHaveBeenCalledTimes(1);
  subscription.unsubscribe();
});

it('keeps one shared watermark across tabs and browser restarts', async () => {
  const subscribers: TestSubscriber[] = [];
  const requests: FetchBody[] = [];
  const storage = new MemoryStorage();
  const forwardSubscription: SubscriptionForwarder = request => ({
    subscribe(observer) {
      subscribers.push({ observer, unsubscribe: vi.fn() });
      requests.push(request);
      return { unsubscribe: vi.fn() };
    },
  });
  const client = { reexecuteOperation: vi.fn() } as unknown as Client;
  const exchange = subscriptionExchange({
    forwardSubscription,
    checkpoint: {
      key: 'monitor',
      storage,
      reconnect: { initialDelayMs: 0, maxDelayMs: 0, maxAttempts: 5 },
      applyCursor(request, cursor) {
        return {
          ...request,
          extensions: { ...request.extensions, cursor },
        };
      },
    },
  });
  const args = {
    client,
    dispatchDebug: vi.fn(),
    forward: () => empty as Source<OperationResult>,
  };
  const results: OperationResult[] = [];

  const firstTab = connect(exchange, args, results);
  await flush();
  subscribers[0].observer.next(event(8));
  expect(subscribers[0].observer).toBeTruthy();

  const secondTab = connect(exchange, args, results);
  await flush();
  expect(subscribers).toHaveLength(2);

  subscribers[1].observer.error(new Error('socket closed'));
  await wait();

  expect(subscribers).toHaveLength(3);
  expect(requests[2].extensions).toMatchObject({ cursor: 8 });

  firstTab.unsubscribe();
  secondTab.unsubscribe();
});

it('uses a legacy global counter as the initial cursor', async () => {
  const subscribers: TestSubscriber[] = [];
  const requests: FetchBody[] = [];
  const storage = new MemoryStorage();
  storage.setItem('monitor-legacy', JSON.stringify({ count: 7 }));
  const forwardSubscription: SubscriptionForwarder = request => ({
    subscribe(observer) {
      subscribers.push({ observer, unsubscribe: vi.fn() });
      requests.push(request);
      return { unsubscribe: vi.fn() };
    },
  });
  const client = { reexecuteOperation: vi.fn() } as unknown as Client;
  const exchange = subscriptionExchange({
    forwardSubscription,
    checkpoint: {
      key: 'monitor',
      legacyKey: 'monitor-legacy',
      storage,
      reconnect: false,
      applyCursor(request, cursor) {
        return {
          ...request,
          extensions: { ...request.extensions, cursor },
        };
      },
    },
  });
  const results: OperationResult[] = [];

  const subscription = connect(
    exchange,
    {
      client,
      dispatchDebug: vi.fn(),
      forward: () => empty as Source<OperationResult>,
    },
    results
  );

  await flush();
  expect(requests[0].extensions).toMatchObject({ cursor: 7 });
  subscribers[0].observer.next(event(7));
  subscribers[0].observer.next(event(8));

  expect(results).toHaveLength(1);
  expect(results[0].data).toMatchObject({ event: { id: 8 } });
  subscription.unsubscribe();
});

it('keeps emitting and reconnecting when checkpoint storage is full', async () => {
  const subscribers: TestSubscriber[] = [];
  const requests: FetchBody[] = [];
  const storage = new MemoryStorage();
  vi.spyOn(storage, 'setItem').mockImplementation(() => {
    throw new Error('QuotaExceededError');
  });
  const forwardSubscription: SubscriptionForwarder = request => ({
    subscribe(observer) {
      subscribers.push({ observer, unsubscribe: vi.fn() });
      requests.push(request);
      return { unsubscribe: vi.fn() };
    },
  });
  const client = { reexecuteOperation: vi.fn() } as unknown as Client;
  const exchange = subscriptionExchange({
    forwardSubscription,
    checkpoint: {
      key: 'monitor',
      storage,
      reconnect: { initialDelayMs: 0, maxDelayMs: 0, maxAttempts: 5 },
      applyCursor(request, cursor) {
        return {
          ...request,
          extensions: { ...request.extensions, cursor },
        };
      },
    },
  });
  const results: OperationResult[] = [];

  const subscription = connect(
    exchange,
    {
      client,
      dispatchDebug: vi.fn(),
      forward: () => empty as Source<OperationResult>,
    },
    results
  );

  await flush();
  subscribers[0].observer.next(event(1));
  subscribers[0].observer.next(event(2));
  subscribers[0].observer.error(new Error('socket closed'));

  await wait();
  expect(results).toHaveLength(2);
  expect(subscribers).toHaveLength(2);
  expect(requests[1].extensions).toMatchObject({ cursor: 2 });

  subscription.unsubscribe();
});
