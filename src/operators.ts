import {
  asyncScheduler, debounceTime, distinctUntilChanged, pipe, scan, startWith,
  switchMap, throttleTime, type Observable, type OperatorFunction
} from 'rxjs'

// 2. Functions return settings. They create neither timers nor subscriptions.
const leading = (enabled: boolean) => ({ leading: enabled })
const trailing = (enabled: boolean) => ({ trailing: enabled })

// 3. Decide the policy now. Leave the duration or initial model open.
type Edges = Readonly<{ leading: boolean, trailing: boolean }>
export const throttleWith = ({ leading, trailing }: Edges) =>
  (milliseconds: number) => <T,>(source$: Observable<T>) =>
    source$.pipe(throttleTime(milliseconds, asyncScheduler, { leading, trailing }))

export const accumulateWith = <S, E>(rule: (state: S, event: E) => S) =>
  (opening: S): OperatorFunction<E, S> =>
    pipe(scan(rule, opening), startWith(opening))

// 4. Each name fixes a decision. The remaining arguments vary by application.
export const throttleLeading = throttleWith({ ...leading(true), ...trailing(false) })
export const throttleTrailing = throttleWith({ ...leading(false), ...trailing(true) })
export const throttleLeadingAndTrailing = throttleWith({ ...leading(true), ...trailing(true) })
export const suppressUnchanged = () => <T,>(source$: Observable<T>) =>
  source$.pipe(distinctUntilChanged())
export const waitForSilence = (milliseconds: number) => <T,>(source$: Observable<T>) =>
  source$.pipe(debounceTime(milliseconds))

export type Lookup<R> = (term: string) => Observable<R>
export const latestWith = <R,>(lookup: Lookup<R>) =>
  (): OperatorFunction<string, R> => switchMap(lookup)
