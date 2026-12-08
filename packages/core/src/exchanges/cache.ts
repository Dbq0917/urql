/* eslint-disable @typescript-eslint/no-use-before-define */
import { filter, map, merge, pipe, tap } from 'wonka';

import type { Client } from '../client';
import type {
  Exchange,
  ExchangeIO,
  Operation,
  OperationResult,
  RequestPolicy,
} from '../types';

import {
  makeOperation,
  addMetadata,
  collectTypenames,
  formatDocument,
  makeResult,
  noop,
} from '../utils';

interface CachedDocument {
  result: OperationResult;
  typenames: string[];
  hitResult?: OperationResult;
  hitPolicy?: RequestPolicy;
  hitResults?: Map<RequestPolicy, OperationResult>;
}

type ResultCache = Map<number, CachedDocument>;
type OperationCache = Map<string, Set<number>>;

export interface CacheExchangeStats {
  cachedDocuments: number;
  indexedTypeNames: number;
  typeReferences: number;
}

const addOperationKey = (
  operationCache: OperationCache,
  typeName: string,
  operationKey: number
) => {
  let operations = operationCache.get(typeName);
  if (!operations) {
    operations = new Set<number>();
    operationCache.set(typeName, operations);
  }
  operations.add(operationKey);
};

const removeOperationKey = (
  operationCache: OperationCache,
  typeName: string,
  operationKey: number
) => {
  const operations = operationCache.get(typeName);
  if (!operations) return;
  operations.delete(operationKey);
  if (operations.size === 0) operationCache.delete(typeName);
};

const shouldSkip = ({ kind }: Operation) =>
  kind !== 'mutation' && kind !== 'query';

/** Adds unique typenames to query (for invalidating cache entries) */
export const mapTypeNames = (operation: Operation): Operation => {
  const query = formatDocument(operation.query);
  if (query !== operation.query) {
    const formattedOperation = makeOperation(operation.kind, operation);
    formattedOperation.query = query;
    return formattedOperation;
  } else {
    return operation;
  }
};

/** Default document cache exchange.
 *
 * @remarks
 * The default document cache in `urql` avoids sending the same GraphQL request
 * multiple times by caching it using the {@link Operation.key}. It will invalidate
 * query results automatically whenever it sees a mutation responses with matching
 * `__typename`s in their responses.
 *
 * The document cache will get the introspected `__typename` fields by modifying
 * your GraphQL operation documents using the {@link formatDocument} utility.
 *
 * This automatic invalidation strategy can fail if your query or mutation don’t
 * contain matching typenames, for instance, because the query contained an
 * empty list.
 * You can manually add hints for this exchange by specifying a list of
 * {@link OperationContext.additionalTypenames} for queries and mutations that
 * should invalidate one another.
 *
 * @see {@link https://urql.dev/goto/docs/basics/document-caching} for more information on this cache.
 */
export const cacheExchange: Exchange = ({ forward, client, dispatchDebug }) => {
  const resultCache: ResultCache = new Map();
  const operationCache: OperationCache = new Map();

  const isOperationCached = (operation: Operation) =>
    operation.kind === 'query' &&
    operation.context.requestPolicy !== 'network-only' &&
    (operation.context.requestPolicy === 'cache-only' ||
      resultCache.has(operation.key));

  const cacheExchangeIO: ExchangeIO = ops$ => {
    const cachedOps$ = pipe(
      ops$,
      filter(isOperationCached),
      map(operation => {
        const cachedDocument = resultCache.get(operation.key);
        const cachedResult = cachedDocument ? cachedDocument.result : undefined;

        if (dispatchDebug !== noop) {
          dispatchDebug({
            operation,
            type: cachedResult ? 'cacheHit' : 'cacheMiss',
            message: cachedResult
              ? 'The result was successfully retrieved from the cache'
              : 'The result could not be retrieved from the cache',
          });
        }

        let result: OperationResult;
        if (cachedDocument && cachedResult) {
          const requestPolicy = operation.context.requestPolicy;
          let hitResult = cachedDocument.hitResult;
          if (!hitResult || cachedDocument.hitPolicy !== requestPolicy) {
            let hitResults = cachedDocument.hitResults;
            if (!hitResults) {
              hitResults = new Map<RequestPolicy, OperationResult>();
              cachedDocument.hitResults = hitResults;
            }

            hitResult = hitResults.get(requestPolicy);
            if (!hitResult) {
              hitResult = {
                ...cachedResult,
                operation: addMetadata(operation, { cacheOutcome: 'hit' }),
              };
              hitResults.set(requestPolicy, hitResult);
            }
            cachedDocument.hitResult = hitResult;
            cachedDocument.hitPolicy = requestPolicy;
          }
          result = hitResult;
        } else {
          result = {
            ...(cachedResult ||
              makeResult(operation, {
                data: null,
              })),
            operation: addMetadata(operation, { cacheOutcome: 'miss' }),
          };
        }

        if (operation.context.requestPolicy === 'cache-and-network') {
          result.stale = true;
          reexecuteOperation(client, operation);
        }

        return result;
      })
    );

    const forwardedOps$ = pipe(
      ops$,
      filter(operation => !isOperationCached(operation)),
      map(operation =>
        shouldSkip(operation) ? operation : mapTypeNames(operation)
      ),
      map(op => addMetadata(op, { cacheOutcome: 'miss' })),
      filter(
        op => op.kind !== 'query' || op.context.requestPolicy !== 'cache-only'
      ),
      forward,
      tap(response => {
        let { operation } = response;
        if (!operation) return;

        let typenames = operation.context.additionalTypenames || [];
        // NOTE: For now, we only respect `additionalTypenames` from subscriptions to
        // avoid unexpected breaking changes
        // We'd expect live queries or other update mechanisms to be more suitable rather
        // than using subscriptions as “signals” to reexecute queries. However, if they’re
        // just used as signals, it’s intuitive to hook them up using `additionalTypenames`
        if (response.operation.kind !== 'subscription') {
          typenames = collectTypenames(response.data).concat(typenames);
        }

        // Invalidates the cache given a mutation's response
        if (
          response.operation.kind === 'mutation' ||
          response.operation.kind === 'subscription'
        ) {
          const pendingOperations = new Set<number>();

          dispatchDebug({
            type: 'cacheInvalidation',
            message: `The following typenames have been invalidated: ${typenames}`,
            operation,
            data: { typenames, response },
          });

          for (let i = 0; i < typenames.length; i++) {
            const typeName = typenames[i];
            const operations = operationCache.get(typeName);
            if (!operations) continue;
            for (const key of operations.values()) pendingOperations.add(key);
            operationCache.delete(typeName);
          }

          for (const key of pendingOperations.values()) {
            const cachedDocument = resultCache.get(key);
            if (cachedDocument) {
              operation = cachedDocument.result.operation;
              resultCache.delete(key);
              reexecuteOperation(client, operation);
            }
          }
        } else if (operation.kind === 'query' && response.data) {
          const nextTypenames = Array.from(new Set(typenames));
          const nextTypeNameSet = new Set(nextTypenames);
          const previousDocument = resultCache.get(operation.key);
          const previousTypenames = previousDocument
            ? previousDocument.typenames
            : [];

          resultCache.set(operation.key, {
            result: response,
            typenames: nextTypenames,
          });

          for (const typeName of previousTypenames) {
            if (!nextTypeNameSet.has(typeName)) {
              removeOperationKey(operationCache, typeName, operation.key);
            }
          }
          for (const typeName of nextTypenames) {
            addOperationKey(operationCache, typeName, operation.key);
          }
        }
      })
    );

    return merge([cachedOps$, forwardedOps$]);
  };

  return Object.assign(cacheExchangeIO, {
    getCacheStats(): CacheExchangeStats {
      let typeReferences = 0;
      for (const operations of operationCache.values()) {
        typeReferences += operations.size;
      }

      return {
        cachedDocuments: resultCache.size,
        indexedTypeNames: operationCache.size,
        typeReferences,
      };
    },
  });
};

/** Reexecutes an `Operation` with the `network-only` request policy.
 * @internal
 */
export const reexecuteOperation = (client: Client, operation: Operation) => {
  return client.reexecuteOperation(
    makeOperation(operation.kind, operation, {
      requestPolicy: 'network-only',
    })
  );
};
