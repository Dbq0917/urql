import {
  makeSubject,
  map,
  pipe,
  publish,
  subscribe,
  Source,
  Subject,
  forEach,
  scan,
  toPromise,
} from 'wonka';
import { vi, expect, it, beforeEach, describe } from 'vitest';

import { Client } from '../client';
import {
  mutationOperation,
  mutationResponse,
  queryOperation,
  queryResponse,
  subscriptionOperation,
  subscriptionResult,
  undefinedQueryResponse,
} from '../test-utils';
import {
  Operation,
  OperationResult,
  ExchangeInput,
  ExchangeIO,
} from '../types';
import { makeOperation } from '../utils';
import { cacheExchange } from './cache';
import type { CacheExchangeStats } from './cache';

const reexecuteOperation = vi.fn();
const dispatchDebug = vi.fn();

let response;
let exchangeArgs: ExchangeInput;
let forwardedOperations: Operation[];
let input: Subject<Operation>;

beforeEach(() => {
  response = queryResponse;
  forwardedOperations = [];
  input = makeSubject<Operation>();

  // Collect all forwarded operations
  const forward = (s: Source<Operation>) => {
    return pipe(
      s,
      map(op => {
        forwardedOperations.push(op);
        return response;
      })
    );
  };

  const client = {
    reexecuteOperation: reexecuteOperation as any,
  } as Client;

  exchangeArgs = { forward, client, dispatchDebug };
});

describe('on query', () => {
  it('forwards to next exchange when no cache hit', () => {
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next(queryOperation);
    complete();
    expect(forwardedOperations.length).toBe(1);
    expect(reexecuteOperation).not.toBeCalled();
  });

  it('caches results', () => {
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next(queryOperation);
    next(queryOperation);
    complete();
    expect(forwardedOperations.length).toBe(1);
    expect(reexecuteOperation).not.toBeCalled();
  });

  it('respects cache-and-network', () => {
    const { source: ops$, next, complete } = input;
    const result = vi.fn();
    const exchange = cacheExchange(exchangeArgs)(ops$);

    pipe(exchange, forEach(result));
    next(queryOperation);

    next({
      ...queryOperation,
      context: {
        ...queryOperation.context,
        requestPolicy: 'cache-and-network',
      },
    });

    complete();
    expect(forwardedOperations.length).toBe(1);
    expect(reexecuteOperation).toHaveBeenCalledTimes(1);
    expect(result).toHaveBeenCalledTimes(2);
    expect(result.mock.calls[1][0].stale).toBe(true);

    expect(reexecuteOperation.mock.calls[0][0]).toEqual({
      ...queryOperation,
      context: { ...queryOperation.context, requestPolicy: 'network-only' },
    });
  });

  it('respects cache-only', () => {
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next({
      ...queryOperation,
      context: {
        ...queryOperation.context,
        requestPolicy: 'cache-only',
      },
    });
    complete();
    expect(forwardedOperations.length).toBe(0);
    expect(reexecuteOperation).not.toBeCalled();
  });

  describe('cache hit', () => {
    it('is miss when operation is forwarded', () => {
      const { source: ops$, next, complete } = input;
      const exchange = cacheExchange(exchangeArgs)(ops$);

      publish(exchange);
      next(queryOperation);
      complete();

      expect(forwardedOperations[0].context).toHaveProperty(
        'meta.cacheOutcome',
        'miss'
      );
    });

    it('is true when cached response is returned', async () => {
      const { source: ops$, next, complete } = input;
      const exchange = cacheExchange(exchangeArgs)(ops$);

      const results$ = pipe(
        exchange,
        scan((acc, x) => [...acc, x], [] as OperationResult[]),
        toPromise
      );

      publish(exchange);
      next(queryOperation);
      next(queryOperation);
      complete();

      const results = await results$;
      expect(results[1].operation.context).toHaveProperty(
        'meta.cacheOutcome',
        'hit'
      );
    });
  });
});

describe('on mutation', () => {
  it('does not cache', () => {
    response = mutationResponse;
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next(mutationOperation);
    next(mutationOperation);
    complete();
    expect(forwardedOperations.length).toBe(2);
    expect(reexecuteOperation).not.toBeCalled();
  });
});

describe('on subscription', () => {
  it('forwards subscriptions', () => {
    response = subscriptionResult;
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next(subscriptionOperation);
    next(subscriptionOperation);
    complete();
    expect(forwardedOperations.length).toBe(2);
    expect(reexecuteOperation).not.toBeCalled();
  });
});

// Empty query response implies the data propertys is undefined
describe('on empty query response', () => {
  beforeEach(() => {
    response = undefinedQueryResponse;
    forwardedOperations = [];
    input = makeSubject<Operation>();

    // Collect all forwarded operations
    const forward = (s: Source<Operation>) => {
      return pipe(
        s,
        map(op => {
          forwardedOperations.push(op);
          return response;
        })
      );
    };

    const client = {
      reexecuteOperation: reexecuteOperation as any,
    } as Client;

    exchangeArgs = { forward, client, dispatchDebug };
  });

  it('does not cache response', () => {
    const { source: ops$, next, complete } = input;
    const exchange = cacheExchange(exchangeArgs)(ops$);

    publish(exchange);
    next(queryOperation);
    next(queryOperation);
    complete();
    // 2 indicates it's not cached.
    expect(forwardedOperations.length).toBe(2);
    expect(reexecuteOperation).not.toBeCalled();
  });
});

describe('document cache reuse and typename index', () => {
  const createHarness = () => {
    const operations = makeSubject<Operation>();
    const reexecute = vi.fn();
    const debug = vi.fn();
    let responder: (operation: Operation) => OperationResult = () => {
      throw new Error('cache test responder was not configured');
    };

    const forward = ((source: Source<Operation>) =>
      pipe(
        source,
        map(operation => responder(operation))
      )) as ExchangeInput['forward'];

    const exchangeIO = cacheExchange({
      forward,
      client: {
        reexecuteOperation: reexecute,
      } as unknown as ExchangeInput['client'],
      dispatchDebug: debug,
    }) as unknown as ExchangeIO & {
      getCacheStats(): CacheExchangeStats;
    };

    const results: OperationResult[] = [];
    const subscription = pipe(
      exchangeIO(operations.source),
      subscribe(result => {
        results.push(result);
      })
    );

    return {
      operations,
      results,
      reexecute,
      debug,
      exchangeIO,
      setResponder(nextResponder: (operation: Operation) => OperationResult) {
        responder = nextResponder;
      },
      unsubscribe() {
        subscription.unsubscribe();
      },
    };
  };

  const operationForKey = (
    key: number,
    requestPolicy: Operation['context']['requestPolicy']
  ) =>
    makeOperation(
      'query',
      { ...queryOperation, key },
      { ...queryOperation.context, requestPolicy }
    );

  const mutationOperationForTest = () =>
    makeOperation('mutation', mutationOperation, {
      ...mutationOperation.context,
    });

  const resultWithData = (
    operation: Operation,
    data: Record<string, unknown>
  ): OperationResult => ({
    operation,
    stale: false,
    hasNext: false,
    data,
  });

  it('reuses one hit object for the same key and policy with a hit marker', () => {
    const harness = createHarness();
    const key = 201;
    const cacheFirstOperation = operationForKey(key, 'cache-first');

    harness.setResponder(operation =>
      resultWithData(operation, { id: 1, __typename: 'Page' })
    );
    harness.operations.next(cacheFirstOperation);
    harness.operations.next(cacheFirstOperation);
    const firstHit = harness.results[harness.results.length - 1];

    harness.operations.next(cacheFirstOperation);
    const secondHit = harness.results[harness.results.length - 1];

    expect(secondHit).toBe(firstHit);
    expect(secondHit.operation.context.meta?.cacheOutcome).toBe('hit');
    expect(secondHit.operation).toBe(firstHit.operation);

    const cacheAndNetworkOperation = operationForKey(key, 'cache-and-network');
    harness.operations.next(cacheAndNetworkOperation);
    const staleHit = harness.results[harness.results.length - 1];

    expect(staleHit).not.toBe(firstHit);
    expect(staleHit.stale).toBe(true);
    expect(staleHit.operation.context.meta?.cacheOutcome).toBe('hit');
    expect(harness.reexecute).toHaveBeenCalledTimes(1);
    expect(harness.reexecute.mock.calls[0][0].context.requestPolicy).toBe(
      'network-only'
    );

    harness.operations.next(cacheFirstOperation);
    expect(harness.results[harness.results.length - 1]).toBe(firstHit);

    const cacheOnlyOperation = operationForKey(key, 'cache-only');
    harness.operations.next(cacheOnlyOperation);
    const cacheOnlyHit = harness.results[harness.results.length - 1];

    expect(cacheOnlyHit).not.toBe(firstHit);
    expect(cacheOnlyHit).not.toBe(staleHit);
    expect(cacheOnlyHit.stale).toBe(false);
    expect(cacheOnlyHit.operation.context.meta?.cacheOutcome).toBe('hit');
    expect(harness.reexecute).toHaveBeenCalledTimes(1);
    expect(
      harness.debug.mock.calls.some(
        call => call[0].type === 'cacheHit' && call[0].operation.key === key
      )
    ).toBe(true);

    harness.unsubscribe();
  });

  it('replaces old typenames after 1000 payload rotations and avoids stale refetches', () => {
    const harness = createHarness();
    const key = 202;

    harness.setResponder(operation =>
      resultWithData(operation, { __typename: 'Type0' })
    );
    harness.operations.next(operationForKey(key, 'cache-first'));

    expect(harness.exchangeIO.getCacheStats()).toEqual({
      cachedDocuments: 1,
      indexedTypeNames: 1,
      typeReferences: 1,
    });

    for (let iteration = 1; iteration <= 1000; iteration++) {
      harness.setResponder(operation =>
        resultWithData(operation, { __typename: `Type${iteration}` })
      );
      harness.operations.next(operationForKey(key, 'network-only'));
    }

    const statsAfterRotations = harness.exchangeIO.getCacheStats();
    expect(statsAfterRotations).toEqual({
      cachedDocuments: 1,
      indexedTypeNames: 1,
      typeReferences: 1,
    });
    expect(statsAfterRotations.indexedTypeNames).toBeLessThanOrEqual(
      Math.ceil(1000 * 0.15)
    );

    harness.setResponder(operation =>
      resultWithData(operation, { __typename: 'Type0' })
    );
    harness.operations.next(mutationOperationForTest());
    expect(harness.reexecute).not.toHaveBeenCalled();

    harness.setResponder(operation =>
      resultWithData(operation, { __typename: 'Type1000' })
    );
    harness.operations.next(mutationOperationForTest());

    expect(harness.reexecute).toHaveBeenCalledTimes(1);
    expect(harness.reexecute.mock.calls[0][0].key).toBe(key);
    expect(harness.exchangeIO.getCacheStats()).toEqual({
      cachedDocuments: 0,
      indexedTypeNames: 0,
      typeReferences: 0,
    });

    harness.unsubscribe();
  });

  it('refetches every key attached to a current typename', () => {
    const harness = createHarness();
    const keyA = 301;
    const keyB = 302;

    harness.setResponder(operation => {
      if (operation.key === keyA) {
        return resultWithData(operation, {
          __typename: 'OldA',
          shared: { __typename: 'Shared' },
        });
      }
      if (operation.key === keyB) {
        return resultWithData(operation, { __typename: 'Shared' });
      }
      return resultWithData(operation, {});
    });

    harness.operations.next(operationForKey(keyA, 'cache-first'));
    harness.operations.next(operationForKey(keyB, 'cache-first'));
    expect(harness.exchangeIO.getCacheStats().indexedTypeNames).toBe(2);

    harness.setResponder(operation =>
      resultWithData(operation, {
        __typename: 'NewA',
        shared: { __typename: 'Shared' },
      })
    );
    harness.operations.next(operationForKey(keyA, 'network-only'));
    expect(harness.exchangeIO.getCacheStats().indexedTypeNames).toBe(2);

    harness.setResponder(operation =>
      resultWithData(operation, { __typename: 'OldA' })
    );
    harness.operations.next(mutationOperationForTest());
    expect(harness.reexecute).not.toHaveBeenCalled();

    harness.setResponder(operation =>
      resultWithData(operation, { __typename: 'Shared' })
    );
    harness.operations.next(mutationOperationForTest());

    expect(harness.reexecute).toHaveBeenCalledTimes(2);
    expect(
      harness.reexecute.mock.calls
        .map(call => call[0].key)
        .sort((a, b) => a - b)
    ).toEqual([keyA, keyB]);

    harness.unsubscribe();
  });
});
