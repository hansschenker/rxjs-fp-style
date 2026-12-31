import { deepStrictEqual, equal } from 'node:assert/strict'
import { TestScheduler } from 'rxjs/testing'
import { stationState } from '../dist/station.js'
import { displayFor } from '../dist/display.js'

// The display opens at 0 ms. Each later frame supplies one station action.
const inputs = ['open', 'leave', 'enter', 'enter', 'enter', 'leave', 'reset', 'reset']

export function recordDisplay(threshold) {
  const clock = new TestScheduler(deepStrictEqual)
  const events = []
  clock.run(({ cold, expectSubscriptions }) => {
    const actions$ = cold('-abcdefg|', Object.fromEntries(
      inputs.slice(1).map((action, i) => ['abcdefg'[i], action])
    ))
    const state$ = actions$.pipe(stationState(0))
    state$.pipe(displayFor(threshold)).subscribe({
      next: command => events.push({ ms: clock.now(), command }),
      error: error => { throw error },
      complete: () => events.push({ ms: clock.now(), complete: true })
    })
    expectSubscriptions(actions$.subscriptions).toBe('^-------!')
  })
  deepStrictEqual(events.pop(), { ms: inputs.length, complete: true })

  // Observe the last delivered values instead of running a second copy of the rule.
  const screen = {}
  return inputs.map((action, ms) => {
    const commands = events.filter(event => event.ms === ms).map(event => event.command)
    for (const { kind, value } of commands) screen[kind] = value
    equal(typeof screen.count, 'number')
    equal(typeof screen.warning, 'boolean')
    return { ms, action, count: screen.count, warning: screen.warning, commands }
  })
}
