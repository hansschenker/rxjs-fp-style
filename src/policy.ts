import { concatMap, defer, scan, type OperatorFunction } from 'rxjs'

/**
 * The next state paired with the commands to deliver in order.
 * @typeParam S - State retained for the next event.
 * @typeParam C - One command to deliver.
 */
export type Transition<S, C> = readonly [state: S, commands: readonly C[]]

/**
 * A pure decision for one event. The caller owns command delivery.
 * @typeParam S - State before and after the event.
 * @typeParam E - Input event.
 * @typeParam C - One output command.
 */
export type Step<S, E, C> = (state: S, event: E) => Transition<S, C>

/**
 * Turn a pure decision into an operator that emits its commands in order.
 * Each subscription initializes its own state. A transition commits before
 * delivery, so synchronous feedback sees the latest state. Its commands wait
 * behind the current batch. Unsubscribing can stop a batch midway.
 *
 * @typeParam S - State local to a subscription.
 * @typeParam E - One incoming event.
 * @typeParam C - One outgoing command.
 * @param step - Calculate the next state and ordered commands for an event.
 * @returns A factory taking an initial-state function and producing an event-to-command operator.
 * @example
 * ```ts
 * const changes = commandsFrom(displayStep(2))(() => undefined)
 * const commands$ = of(1, 2, 2).pipe(changes)
 * ```
 */
export const commandsFrom = <S, E, C>(step: Step<S, E, C>) =>
  (initial: () => S): OperatorFunction<E, C> =>
    source$ => defer(() => {
      const seed: Transition<S, C> = [initial(), []]
      return source$.pipe(
        scan((previous: Transition<S, C>, event: E) => step(previous[0], event), seed),
        concatMap(([, commands]) => commands)
      )
    })
