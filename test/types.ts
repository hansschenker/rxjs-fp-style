import { of, type Observable, type OperatorFunction } from 'rxjs'
import { displayFor, type DisplayCommand } from '../dist/display.js'
import { accumulateWith, throttleTrailing } from '../dist/operators.js'
import { replayWhileObserved } from '../dist/replay.js'
import { stationSearch, stationState, type Action } from '../dist/station.js'

const replay = replayWhileObserved(1)
const words: Observable<string> = of('Bern').pipe(replay)
const counts: Observable<number> = of(1, 2).pipe(throttleTrailing(300), replay)
const actions: Observable<Action> = of('enter' as const, 'leave' as const)
const operator: OperatorFunction<Action, number> = stationState()
const display: Observable<DisplayCommand> = actions.pipe(operator, displayFor(2))
const search: Observable<number> = words.pipe(stationSearch(term => of(term.length)))
const size: Observable<number> = words.pipe(accumulateWith((n: number, s: string) => n + s.length)(0))

// @ts-expect-error Station actions must be one of the supported strings.
counts.pipe(stationState())
// @ts-expect-error Display commands consume numbers.
words.pipe(displayFor(2))
// @ts-expect-error A lookup returns an Observable.
stationSearch((term: string) => term.length)
