import { takeUntil, type Observable, type OperatorFunction } from 'rxjs'
import { replayKeepConnected, replayWhileObserved } from './replay.js'
import {
  accumulateWith, latestWith, suppressUnchanged, waitForSilence, type Lookup
} from './operators.js'

// 1. A pure function interprets one station action.
export type Action = 'enter' | 'leave' | 'reset'
export type Model = number

export function update(state: Model, action: Action): Model {
  switch (action) {
    case 'enter': return state + 1
    case 'leave': return Math.max(0, state - 1)
    case 'reset': return 0
  }
}

export const accumulateState = accumulateWith(update)

// 5. The caller supplies the source last and owns the subscription.
export const stationState = (opening: Model = 0): OperatorFunction<Action, Model> =>
  actions$ => actions$.pipe(
    accumulateState(opening),
    suppressUnchanged(),
    replayWhileObserved(1)
  )

export const historyUntil = (sessionClosed$: Observable<unknown>) =>
  <T,>(messages$: Observable<T>) => messages$.pipe(
    takeUntil(sessionClosed$),
    replayKeepConnected(10)
  )

export const stationSearch = <R,>(lookup: Lookup<R>): OperatorFunction<string, R> => {
  const searchLatest = latestWith(lookup)
  return terms$ => terms$.pipe(
    waitForSilence(300),
    suppressUnchanged(),
    searchLatest(),
    replayWhileObserved(1)
  )
}
