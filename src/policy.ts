import { concatMap, defer, scan, type OperatorFunction } from 'rxjs'

export type Transition<S, C> = readonly [state: S, commands: readonly C[]]
export type Step<S, E, C> = (state: S, event: E) => Transition<S, C>

// The policy returns data. RxJS owns the connection and drains each synchronous
// batch before delivering commands triggered by feedback from the reader.
export const commandsFrom = <S, E, C>(step: Step<S, E, C>) =>
  (initial: () => S): OperatorFunction<E, C> =>
    source$ => defer(() => {
      const seed: Transition<S, C> = [initial(), []]
      return source$.pipe(
        scan((previous: Transition<S, C>, event: E) => step(previous[0], event), seed),
        concatMap(([, commands]) => commands)
      )
    })
