import {
  asyncScheduler, debounceTime, distinctUntilChanged, pipe, scan, startWith,
  switchMap, throttleTime, type Observable, type OperatorFunction
} from 'rxjs'

// 2. Functions return settings. They create neither timers nor subscriptions.
/**
 * Choose whether the first value opens a window with an immediate emission.
 * @param enabled - Whether to emit on the leading edge.
 * @returns The leading-edge setting.
 */
const leading = (enabled: boolean) => ({ leading: enabled })

/**
 * Choose whether a window may emit its most recent pending value when it closes.
 * @param enabled - Whether to emit on the trailing edge.
 * @returns The trailing-edge setting.
 */
const trailing = (enabled: boolean) => ({ trailing: enabled })

// 3. Decide the policy now. Leave the duration or initial model open.
/**
 * The two independent delivery choices for a throttle window.
 */
type Edges = Readonly<{ leading: boolean, trailing: boolean }>

/**
 * Choose the throttle edges now and supply the window duration in milliseconds later.
 * Leading emits immediately. Trailing emits the latest pending value at the deadline.
 * Each subscription owns its timer and unsubscribing cancels pending delivery.
 *
 * @param edges - Capture the leading and trailing flags. Disabling both suppresses all values.
 * @returns A duration factory producing a type-preserving throttle operator.
 * @example
 * ```ts
 * const lastInWindow = throttleWith({ leading: false, trailing: true })
 * const samples$ = interval(100).pipe(lastInWindow(300))
 * ```
 */
export const throttleWith = ({ leading, trailing }: Edges) =>
  (milliseconds: number) => <T,>(source$: Observable<T>) =>
    source$.pipe(throttleTime(milliseconds, asyncScheduler, { leading, trailing }))

/**
 * Turn a state transition into an operator factory.
 * Each subscription emits the supplied opening state before reading events,
 * then emits every transition, including unchanged states. Use immutable state.
 *
 * @typeParam S - State carried between events.
 * @typeParam E - Input event.
 * @param rule - Calculate the next state from the current state and one event.
 * @returns A factory that takes the opening state and produces an event-to-state operator.
 * @example
 * ```ts
 * const runningSum = accumulateWith((sum: number, n: number) => sum + n)
 * const totals$ = of(2, 3).pipe(runningSum(0)) // 0, 2, 5
 * ```
 */
export const accumulateWith = <S, E>(rule: (state: S, event: E) => S) =>
  (opening: S): OperatorFunction<E, S> =>
    pipe(scan(rule, opening), startWith(opening))

// 4. Each name fixes a decision. The remaining arguments vary by application.
/**
 * Emit immediately, then ignore arrivals until the throttle window ends.
 * Each reader has its own window. No value is saved for the trailing edge.
 *
 * @param milliseconds - Duration of the window in milliseconds.
 * @returns A type-preserving operator that emits the first eligible value.
 * @example
 * ```ts
 * const first$ = of('a', 'b', 'c').pipe(throttleLeading(300)) // 'a'
 * ```
 */
export const throttleLeading = throttleWith({ ...leading(true), ...trailing(false) })

/**
 * Emit the latest pending value when the throttle window ends.
 * Later arrivals leave the deadline unchanged. Each emission opens another window
 * while the source is active. Completion waits for pending delivery. Unsubscribing cancels it.
 *
 * @param milliseconds - Duration of each throttle window in milliseconds.
 * @returns A type-preserving operator that emits on the trailing edge.
 * @example
 * ```ts
 * const last$ = of('a', 'b', 'c').pipe(throttleTrailing(300)) // 'c' at 300 ms
 * ```
 */
export const throttleTrailing = throttleWith({ ...leading(false), ...trailing(true) })

/**
 * Emit the first eligible value immediately and the latest pending value at the deadline.
 * A lone value appears once. A trailing emission starts the next window while the
 * source is active. Completion waits for pending delivery. Unsubscribing cancels it.
 *
 * @param milliseconds - Duration of each throttle window in milliseconds.
 * @returns A type-preserving operator that uses both edges.
 * @example
 * ```ts
 * const edges$ = of('a', 'b', 'c').pipe(throttleLeadingAndTrailing(300)) // 'a', then 'c'
 * ```
 */
export const throttleLeadingAndTrailing = throttleWith({ ...leading(true), ...trailing(true) })

/**
 * Emit the first value and skip adjacent repeats using strict equality.
 * Each subscription remembers its own last emission. Objects compare by reference.
 *
 * @returns A type-preserving operator that forwards changes.
 * @example
 * ```ts
 * const changes$ = of(1, 1, 2, 1).pipe(suppressUnchanged()) // 1, 2, 1
 * ```
 */
export const suppressUnchanged = () => <T,>(source$: Observable<T>) =>
  source$.pipe(distinctUntilChanged())

/**
 * Emit the latest value after a quiet interval. Every arrival restarts the wait.
 * Completion flushes the pending value immediately. Error or unsubscription discards it.
 *
 * @param milliseconds - Required silence in milliseconds after the latest arrival.
 * @returns A type-preserving debounce operator with a separate timer per subscription.
 * @example
 * ```ts
 * const settled$ = of('B', 'Bern').pipe(waitForSilence(300)) // 'Bern' on completion
 * ```
 */
export const waitForSilence = (milliseconds: number) => <T,>(source$: Observable<T>) =>
  source$.pipe(debounceTime(milliseconds))

/**
 * Build the stream of results for a single search term.
 * @typeParam R - One result from the lookup.
 */
export type Lookup<R> = (term: string) => Observable<R>

/**
 * Bind a lookup so each incoming term replaces the previous result stream.
 * The operator unsubscribes from the old lookup before starting the next.
 * Input completion waits for the active lookup. Unsubscribing closes both inputs.
 *
 * @typeParam R - Value emitted by a lookup.
 * @param lookup - Create the result stream for a term.
 * @returns A zero-argument factory producing an operator that follows the latest term.
 * @example
 * ```ts
 * const searchLatest = latestWith(term => of(term.length))
 * const lengths$ = of('Bern', 'Basel').pipe(searchLatest()) // 4, 5
 * ```
 */
export const latestWith = <R,>(lookup: Lookup<R>) =>
  (): OperatorFunction<string, R> => switchMap(lookup)
