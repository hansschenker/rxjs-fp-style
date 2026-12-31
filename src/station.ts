import { takeUntil, type Observable, type OperatorFunction } from 'rxjs'
import { replayKeepConnected, replayWhileObserved } from './replay.js'
import {
  accumulateWith, latestWith, suppressUnchanged, waitForSilence, type Lookup
} from './operators.js'

// 1. A pure function interprets one station action.
/**
 * An arrival, a departure or a reset of the station count.
 */
export type Action = 'enter' | 'leave' | 'reset'

/**
 * The current number of people at the station.
 */
export type Model = number

/**
 * Calculate the next count for a single station action.
 * Entering adds one, leaving stops at zero and resetting returns zero.
 *
 * @param state - Current occupancy.
 * @param action - The next station action.
 * @returns The updated count.
 * @example
 * ```ts
 * update(0, 'leave') // 0
 * update(2, 'enter') // 3
 * ```
 */
export function update(state: Model, action: Action): Model {
  switch (action) {
    case 'enter': return state + 1
    case 'leave': return Math.max(0, state - 1)
    case 'reset': return 0
  }
}

/**
 * Emit the opening count, then the new count after every action, including repeats.
 * Each subscription runs the station rule independently.
 *
 * @param opening - Count to emit before the first action.
 * @returns An operator that turns station actions into a sequence of counts.
 * @example
 * ```ts
 * const actions$ = of('enter' as const, 'reset' as const)
 * const counts$ = actions$.pipe(accumulateState(0)) // 0, 1, 0
 * ```
 */
export const accumulateState = accumulateWith(update)

// 5. The caller supplies the source last and owns the subscription.
/**
 * Share the opening count and subsequent changes across station displays.
 * A late display gets the current count immediately. When all readers leave
 * an active source, the next group starts at the opening count. Completion
 * retains the last count for later readers.
 *
 * @param opening - Initial occupancy. Defaults to zero.
 * @returns An operator that accumulates actions, skips adjacent repeats and replays one count.
 * @example
 * ```ts
 * const actions$ = of('enter' as const, 'leave' as const)
 * const count$ = actions$.pipe(stationState(4)) // 4, 5, 4
 * ```
 */
export const stationState = (opening: Model = 0): OperatorFunction<Action, Model> =>
  actions$ => actions$.pipe(
    accumulateState(opening),
    suppressUnchanged(),
    replayWhileObserved(1)
  )

/**
 * Keep the last ten messages across gaps between readers once the first reader connects.
 * The first session-close value completes the shared history and disconnects the source.
 * Silent completion of the control stream leaves the source running. Later readers
 * can still replay the completed history.
 *
 * @param sessionClosed$ - Control stream that emits when the session ends.
 * @returns A type-preserving operator that shares the history for one session.
 * @example
 * ```ts
 * const history$ = interval(1000).pipe(historyUntil(timer(60_000)))
 * ```
 */
export const historyUntil = (sessionClosed$: Observable<unknown>) =>
  <T,>(messages$: Observable<T>) => messages$.pipe(
    takeUntil(sessionClosed$),
    replayKeepConnected(10)
  )

/**
 * Search after 300 ms of silence and share the latest result with new readers.
 * Only a distinct accepted term replaces the current lookup. Typing alone
 * does not cancel it. Input completion flushes a pending term and waits for
 * the final lookup. The last reader leaving early cancels pending work.
 *
 * @typeParam R - Value emitted by a station lookup.
 * @param lookup - Start a result stream for an accepted search term.
 * @returns An operator from search terms to shared lookup results.
 * @example
 * ```ts
 * const lookup = (term: string) => of(term.toUpperCase())
 * const results$ = of('B', 'Bern').pipe(stationSearch(lookup)) // 'BERN'
 * ```
 */
export const stationSearch = <R,>(lookup: Lookup<R>): OperatorFunction<string, R> => {
  /**
   * Use the selected lookup for each new accepted term.
   * @returns An operator that unsubscribes from the previous lookup.
   */
  const searchLatest = latestWith(lookup)
  return terms$ => terms$.pipe(
    waitForSilence(300),
    suppressUnchanged(),
    searchLatest(),
    replayWhileObserved(1)
  )
}
