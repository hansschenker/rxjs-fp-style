import { deepStrictEqual, equal, throws } from 'node:assert/strict'
import { test } from 'node:test'
import { defer, of, Subject, take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { commandsFrom } from '../dist/policy.js'
import { displayFor, displayStep } from '../dist/display.js'
import { stationState } from '../dist/station.js'
import { replayWhileObserved } from '../dist/replay.js'
import { recordDisplay } from '../examples/trace.mjs'

/**
 * Describes an expected count update.
 * @param value - Number of people to display.
 * @returns The expected count command.
 */
const count = value => ({ kind: 'count', value })
/**
 * Describes an expected warning update.
 * @param value - Whether the light should be on.
 * @returns The expected warning command.
 */
const light = value => ({ kind: 'warning', value })

test('the display rule produces an ordered decision without opening a stream', () => {
  const step = displayStep(2)
  deepStrictEqual(step(undefined, 0), [0, [count(0), light(false)]])
  deepStrictEqual(step(0, 1), [1, [count(1)]])
  deepStrictEqual(step(1, 2), [2, [count(2), light(true)]])
  deepStrictEqual(step(2, 2), [2, []])
  deepStrictEqual(step(2, 0), [0, [count(0), light(false)]])
  for (const bad of [0, -2, 1.5, NaN, Infinity]) throws(() => displayFor(bad), RangeError)
})

test('each subscription starts fresh across 341 histories at each threshold', () => {
  for (const threshold of [2, 3]) {
    let tested = 0
    /**
     * Compares two independent readings with the screen model and extends each history up to four counts.
     * @param history - Sequence of counts under test.
     */
    function check(history) {
      // Independent model. Diff the fields of consecutive complete screens.
      const expected = []
      let screen = {}
      for (const n of history) {
        const next = { count: n, warning: n >= threshold }
        for (const [kind, value] of Object.entries(next)) {
          if (screen[kind] !== value) expected.push({ kind, value })
        }
        screen = next
      }
      const output$ = of(...history).pipe(displayFor(threshold))
      for (let reader = 0; reader < 2; reader++) {
        const actual = []
        output$.subscribe(command => actual.push(command))
        deepStrictEqual(actual, expected)
      }
      tested++
      if (history.length < 4) for (const n of [0, 1, 2, 3]) check([...history, n])
    }
    check([])
    equal(tested, 341)
  }
})

test('a late display initializes both fields from shared state, even when the light stayed on', () => {
  const clock = new TestScheduler(deepStrictEqual)
  clock.run(({ cold, expectSubscriptions, flush }) => {
    const actions$ = cold('-e-e-e--l-|', { e: 'enter', l: 'leave' })
    const state$ = actions$.pipe(stationState())
    const a = [], b = []
    state$.pipe(displayFor(2)).subscribe(command => a.push(command))
    clock.schedule(() => state$.pipe(displayFor(3)).subscribe(command => b.push(command)), 6)
    expectSubscriptions(actions$.subscriptions).toBe('^---------!')
    flush()
    deepStrictEqual(a, [count(0), light(false), count(1), count(2), light(true), count(3), count(2)])
    deepStrictEqual(b, [count(3), light(true), count(2), light(false)])
  })
})

test('feedback during delivery sees the committed state and queues the next batch', () => {
  const counts = new Subject()
  const output = []
  counts.pipe(displayFor(2)).subscribe(command => {
    output.push(command)
    if (command.kind === 'count' && command.value === 2) counts.next(1)
  })
  counts.next(2)
  counts.complete()
  deepStrictEqual(output, [count(2), light(true), count(1), light(false)])
})

test('take(0) skips initialization and connection, take(1) can stop halfway through a batch', () => {
  let opened = 0
  let initialized = 0
  const source$ = defer(() => { opened++; return of(1, 2) })
  const changes$ = source$.pipe(commandsFrom(displayStep(2))(() => {
    initialized++
    return undefined
  }))
  const out = []
  changes$.pipe(take(0)).subscribe(c => out.push(c))
  deepStrictEqual([initialized, opened], [0, 0])
  changes$.pipe(take(1)).subscribe(c => out.push(c))
  deepStrictEqual(out, [count(1)])
  deepStrictEqual([initialized, opened], [1, 1])
})

test('a failed transition stops the source on that frame', () => {
  const problem = new Error('invalid count')
  const operator = commandsFrom((sum, event) => {
    if (event < 0) throw problem
    return [sum + event, [sum + event]]
  })(() => 0)
  new TestScheduler(deepStrictEqual).run(({ cold, expectObservable, expectSubscriptions }) => {
    const input = cold('-a-b-c-|', { a: 1, b: -1, c: 3 })
    expectObservable(input.pipe(operator)).toBe('-a-#', { a: 1 }, problem)
    expectSubscriptions(input.subscriptions).toBe('^--!')
  })
})

test('both recorded traces have identical counts and different warning changes', () => {
  for (const threshold of [2, 3]) {
    const trace = recordDisplay(threshold)
    deepStrictEqual(trace.map(r => r.count), [0, 0, 1, 2, 3, 2, 0, 0])
    deepStrictEqual(trace.filter(r => r.commands.some(c => c.kind === 'warning')).map(r => r.ms),
      threshold === 2 ? [0, 3, 6] : [0, 4, 5])
    deepStrictEqual(trace.filter(r => !r.commands.length).map(r => r.ms), [1, 7])
  }
})

test('replaying only the last display command loses the light on a late join', () => {
  const clock = new TestScheduler(deepStrictEqual)
  clock.run(({ cold, expectSubscriptions, flush }) => {
    const actions$ = cold('-e-e-e--|', { e: 'enter' })
    const state$ = actions$.pipe(stationState())
    // Keep the shared command stream active until the second screen opens.
    const partial$ = state$.pipe(displayFor(2), replayWhileObserved(1))
    const full$ = state$.pipe(displayFor(2))
    const partial = [], full = []
    partial$.subscribe()
    clock.schedule(() => {
      partial$.subscribe(c => partial.push(c))
      full$.subscribe(c => full.push(c))
    }, 6)
    expectSubscriptions(actions$.subscriptions).toBe('^-------!')
    flush()
    deepStrictEqual(partial, [count(3)])
    deepStrictEqual(full, [count(3), light(true)])
  })
})
