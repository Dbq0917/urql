import type { Subscription, Source } from 'wonka';
import { filter, make, merge, mergeMap, pipe, takeUntil } from 'wonka';

import {
  makeResult,
  mergeResultPatch,
  makeErrorResult,
  makeOperation,
} from '../utils';

import type {
  Exchange,
  ExecutionResult,
  Operation,
  OperationResult,
} from '../types';

import type { FetchBody } from '../internal';
import { makeFetchBody } from '../internal';
import type {
  SubscriptionCheckpointOptions,
  SubscriptionCursor,
  SubscriptionReconnectOptions,
} from './subscriptionCheckpoint';
import {
  applySubscriptionCursor,
  compareSubscriptionCursors,
  createSubscriptionCheckpointStore,
  getSubscriptionEvent,
} from './subscriptionCheckpoint';

/** An abstract observer-like interface.
 *
 * @remarks
 * Observer-like interfaces are passed to {@link ObservableLike.subscribe} to provide them
 * with callbacks for their events.
 *
 * @see {@link https://github.com/tc39/proposal-observable} for the full TC39 Observable proposal.
 */
export interface ObserverLike<T> {
  /** Callback for values an {@link ObservableLike} emits. */
  next: (value: T) => void;
  /** Callback for an error an {@link ObservableLike} emits, which ends the subscription. */
  error: (err: any) => void;
  /** Callback for the completion of an {@link ObservableLike}, which ends the subscription. */
  complete: () => void;
}

/** An abstract observable-like interface.
 *
 * @remarks
 * Observable, or Observable-like interfaces, are often used by GraphQL transports to abstract
 * how they send {@link ExecutionResult | ExecutionResults} to consumers. These generally contain
 * a `subscribe` method accepting an {@link ObserverLike} structure.
 *
 * @see {@link https://github.com/tc39/proposal-observable} for the full TC39 Observable proposal.
 */
export interface ObservableLike<T> {
  /** Start the Observable-like subscription and returns a subscription handle.
   *
   * @param observer - an {@link ObserverLike} object with result, error, and completion callbacks.
   * @returns a subscription handle providing an `unsubscribe` method to stop the subscription.
   */
  subscribe(observer: ObserverLike<T>): {
    unsubscribe: () => void;
  };
}

/** A more cross-compatible version of the {@link GraphQLRequest} structure.
 * {@link FetchBody} for more details
 */
export type SubscriptionOperation = FetchBody;

/** A subscription forwarding function, which must accept a {@link SubscriptionOperation}.
 *
 * @param operation - A {@link SubscriptionOperation}
 * @returns An {@link ObservableLike} object issuing {@link ExecutionResult | ExecutionResults}.
 */
export type SubscriptionForwarder = (
  request: FetchBody,
  operation: Operation
) => ObservableLike<ExecutionResult>;

/** This is called to create a subscription and needs to be hooked up to a transport client. */
export interface SubscriptionExchangeOpts {
  /** A subscription forwarding function, which must accept a {@link SubscriptionOperation}.
   *
   * @param operation - A {@link SubscriptionOperation}
   * @returns An {@link ObservableLike} object issuing {@link ExecutionResult | ExecutionResults}.
   *
   * @remarks
   * This callback is called for each {@link Operation} that this `subscriptionExchange` will
   * handle. It receives the {@link SubscriptionOperation}, which is a more compatible version
   * of the raw {@link Operation} objects and must return an {@link ObservableLike} of results.
   */
  forwardSubscription: SubscriptionForwarder;

  /** Flag to enable this exchange to handle all types of GraphQL operations.
   *
   * @remarks
   * When you aren’t using fetch exchanges and GraphQL over HTTP as a transport for your GraphQL requests,
   * or you have a third-party GraphQL transport implementation, which must also be used for queries and
   * mutations, this flag may be used to allow this exchange to handle all kinds of GraphQL operations.
   *
   * By default, this flag is `false` and the exchange will only handle GraphQL subscription operations.
   */
  enableAllOperations?: boolean;

  /** A predicate function that causes an operation to be handled by this `subscriptionExchange` if `true` is returned.
   *
   * @param operation - an {@link Operation}
   * @returns true when the operation is handled by this exchange.
   *
   * @remarks
   * In some cases, a `subscriptionExchange` will be used to only handle some {@link Operation | Operations},
   * e.g. all that contain `@live` directive. For these cases, this function may be passed to precisely
   * determine which `Operation`s this exchange should handle, instead of forwarding.
   *
   * When specified, the {@link SubscriptionExchangeOpts.enableAllOperations} flag is disregarded.
   */
  isSubscriptionOperation?: (operation: Operation) => boolean;

  /** Enables resumable subscriptions with best-effort checkpoint persistence.
   *
   * @remarks
   * When configured, the exchange tracks the last event and recently seen event IDs
   * for each subscription. If the transport fails, the subscription is reconnected
   * with the last cursor and duplicate or stale events are ignored. Checkpoint writes
   * are best-effort, so storage failures never prevent results from being emitted.
   */
  checkpoint?: SubscriptionCheckpointOptions;
}

/** Generic subscription exchange factory used to either create an exchange handling just subscriptions or all operation kinds.
 *
 * @remarks
 * `subscriptionExchange` can be used to create an {@link Exchange} that either
 * handles just GraphQL subscription operations, or optionally all operations,
 * when the {@link SubscriptionExchangeOpts.enableAllOperations} flag is passed.
 *
 * The {@link SubscriptionExchangeOpts.forwardSubscription} function must
 * be provided and provides a generic input that's based on {@link Operation}
 * but is compatible with many libraries implementing GraphQL request or
 * subscription interfaces.
 */
export const subscriptionExchange =
  ({
    forwardSubscription,
    enableAllOperations,
    isSubscriptionOperation,
    checkpoint,
  }: SubscriptionExchangeOpts): Exchange =>
  ({ client, forward }) => {
    const checkpointStore = checkpoint
      ? createSubscriptionCheckpointStore(checkpoint)
      : undefined;
    const reconnectOptions: SubscriptionReconnectOptions =
      checkpoint && typeof checkpoint.reconnect === 'object'
        ? checkpoint.reconnect
        : {};
    const isReconnectEnabled = !!checkpoint && checkpoint.reconnect !== false;
    const reconnectInitialDelay =
      reconnectOptions.initialDelayMs != null
        ? reconnectOptions.initialDelayMs
        : 500;
    const reconnectMaxDelay =
      reconnectOptions.maxDelayMs != null
        ? reconnectOptions.maxDelayMs
        : 10_000;
    const reconnectMaxAttempts =
      reconnectOptions.maxAttempts != null
        ? reconnectOptions.maxAttempts
        : Infinity;
    const reconnectOnComplete = !!reconnectOptions.reconnectOnComplete;
    const compareCursor =
      checkpoint && checkpoint.compareCursor
        ? checkpoint.compareCursor
        : compareSubscriptionCursors;

    const createSubscriptionSource = (
      operation: Operation
    ): Source<OperationResult> => {
      return make<OperationResult>(observer => {
        let isComplete = false;
        let sub: Subscription | void;
        let result: OperationResult | void;
        let reconnectTimer: ReturnType<typeof setTimeout> | void;
        let reconnectAttempts = 0;
        let isReconnecting = false;
        let cursor: SubscriptionCursor | undefined;
        const seenIds = new Set<string>();

        if (checkpointStore) {
          const state = checkpointStore.read(operation);
          cursor = state.cursor;
          if (state.seenIds) {
            for (let i = 0; i < state.seenIds.length; i++) {
              seenIds.add(state.seenIds[i]);
            }
          }
        }

        function nextResult(value: ExecutionResult) {
          observer.next(
            (result = result
              ? mergeResultPatch(result, value)
              : makeResult(operation, value))
          );
        }

        function acceptResult(value: ExecutionResult): boolean {
          if (!checkpoint) return true;

          let event: { cursor?: SubscriptionCursor; id?: string } = {};
          try {
            event = getSubscriptionEvent(value, operation, checkpoint);
          } catch (_error) {
            // Custom cursor extraction must not prevent results from rendering.
          }

          if (event.id && seenIds.has(event.id)) return false;
          if (
            event.cursor !== undefined &&
            cursor !== undefined &&
            compareCursor(event.cursor, cursor) <= 0
          ) {
            return false;
          }

          if (event.cursor !== undefined) cursor = event.cursor;
          if (event.id) seenIds.add(event.id);

          if (checkpointStore && (event.cursor !== undefined || event.id)) {
            checkpointStore.write(operation, {
              cursor,
              seenIds: Array.from(seenIds),
            });
          }

          return true;
        }

        function syncCheckpoint(): void {
          if (!checkpointStore) return;
          const state = checkpointStore.read(operation);
          if (
            state.cursor !== undefined &&
            (cursor === undefined || compareCursor(state.cursor, cursor) > 0)
          ) {
            cursor = state.cursor;
          }
          if (state.seenIds) {
            for (let i = 0; i < state.seenIds.length; i++) {
              seenIds.add(state.seenIds[i]);
            }
          }
        }

        function finishComplete(): void {
          if (isComplete) return;
          isComplete = true;
          if (result && result.hasNext) {
            nextResult({ hasNext: false });
          } else if (operation.kind === 'subscription') {
            client.reexecuteOperation(
              makeOperation('teardown', operation, operation.context)
            );
          }
          observer.complete();
        }

        function finishError(error: unknown): void {
          if (isComplete) return;
          isComplete = true;
          if (Array.isArray(error)) {
            // NOTE: This is an exception for transports that deliver `GraphQLError[]`, as part
            // of the observer’s error callback (may happen as part of `graphql-ws`).
            // We only check for arrays here, as this is an extremely “unexpected” case as the
            // shape of `ExecutionResult` is instead strictly defined.
            nextResult({ errors: error });
          } else {
            observer.next(makeErrorResult(operation, error as Error));
          }
          observer.complete();
        }

        function shouldReconnect(error: unknown): boolean {
          if (!isReconnectEnabled || isComplete) return false;
          if (reconnectAttempts >= reconnectMaxAttempts) return false;
          if (!reconnectOptions.retryIf) return true;
          try {
            return reconnectOptions.retryIf(error, operation);
          } catch (_error) {
            return false;
          }
        }

        function reconnect(error: unknown, isError = true): void {
          if (isReconnecting) return;
          if (!shouldReconnect(error)) {
            if (isError) {
              finishError(error);
            } else {
              finishComplete();
            }
            return;
          }

          const attempt = reconnectAttempts++;
          const delay = Math.min(
            reconnectInitialDelay * Math.pow(2, attempt),
            reconnectMaxDelay
          );
          isReconnecting = true;
          reconnectTimer = setTimeout(() => {
            reconnectTimer = undefined;
            isReconnecting = false;
            start();
          }, delay);
        }

        function start(): void {
          if (isComplete) return;

          syncCheckpoint();

          let request = makeFetchBody(operation);
          if (checkpoint && cursor !== undefined) {
            try {
              request = checkpoint.applyCursor
                ? checkpoint.applyCursor(request, cursor, operation)
                : applySubscriptionCursor(request, cursor);
            } catch (_error) {
              // A cursor-application error shouldn't take down the subscription.
            }
          }

          let observableish: ObservableLike<ExecutionResult>;
          try {
            observableish = forwardSubscription(request, operation);
          } catch (error) {
            reconnect(error);
            return;
          }

          try {
            sub = observableish.subscribe({
              next(value) {
                reconnectAttempts = 0;
                if (acceptResult(value)) {
                  nextResult(value);
                }
              },
              error(error) {
                sub = undefined;
                if (!Array.isArray(error)) {
                  reconnect(error);
                  return;
                }
                finishError(error);
              },
              complete() {
                sub = undefined;
                if (isReconnecting) return;
                if (reconnectOnComplete) {
                  reconnect(undefined, false);
                } else {
                  finishComplete();
                }
              },
            });
          } catch (error) {
            reconnect(error);
          }
        }

        Promise.resolve().then(() => {
          if (!isComplete) {
            start();
          }
        });

        return () => {
          isComplete = true;
          if (reconnectTimer !== undefined) clearTimeout(reconnectTimer);
          if (sub) sub.unsubscribe();
        };
      });
    };

    const isSubscriptionOperationFn =
      isSubscriptionOperation ||
      (operation =>
        operation.kind === 'subscription' ||
        (!!enableAllOperations &&
          (operation.kind === 'query' || operation.kind === 'mutation')));

    return ops$ => {
      const subscriptionResults$ = pipe(
        ops$,
        filter(
          operation =>
            operation.kind !== 'teardown' &&
            isSubscriptionOperationFn(operation)
        ),
        mergeMap(operation => {
          const { key } = operation;
          const teardown$ = pipe(
            ops$,
            filter(op => op.kind === 'teardown' && op.key === key)
          );

          return pipe(
            createSubscriptionSource(operation),
            takeUntil(teardown$)
          );
        })
      );

      const forward$ = pipe(
        ops$,
        filter(
          operation =>
            operation.kind === 'teardown' ||
            !isSubscriptionOperationFn(operation)
        ),
        forward
      );

      return merge([subscriptionResults$, forward$]);
    };
  };
