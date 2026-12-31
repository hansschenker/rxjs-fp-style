import { deepStrictEqual, equal } from 'node:assert/strict'
import { test } from 'node:test'
import { of } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { accumulateState, historyUntil, stationSearch, stationState, update } from '../dist/station.js'
import {
  suppressUnchanged, throttleLeading, throttleLeadingAndTrailing, throttleTrailing, throttleWith, waitForSilence
} from '../dist/operators.js'
import {
  replayKeepConnected, replayWhileObserved, shareReplayBufferSize, shareReplayRefCount
} from '../dist/replay.js'

/**
 * Isolates a virtual timeline and checks its scheduled expectations with strict equality.
 * @param scenario - Defines the streams and expectations using the scheduler helpers.
 * @returns The result of the scenario.
 */
const run = scenario => new TestScheduler(deepStrictEqual).run(scenario)
const actions = { e: 'enter', l: 'leave', r: 'reset' }

test('1 · pure state transitions work without any stream', () => {
  equal(update(0, 'leave'), 0)
  equal(update(3, 'leave'), 2)
  equal(update(7, 'reset'), 0)
  equal(['enter', 'enter', 'leave'].reduce(update, 0), 1)
})

test('2 · the two configuration functions supply disjoint fields', () => {
  deepStrictEqual({ ...shareReplayBufferSize(10), ...shareReplayRefCount(false) },
    { bufferSize: 10, refCount: false })
})

test('3 · the same capacity can have different connection policies', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    for (const [factory, lifetime] of [
      [replayWhileObserved, '^--!'], [replayKeepConnected, '^------!']
    ]) {
      const source = cold('-a-b-c-|')
      expectObservable(source.pipe(factory(1)), '^--!').toBe('-a-')
      expectSubscriptions(source.subscriptions).toBe(lifetime)
    }
  })
})

test('3 · the factory captures the selected policy before the caller changes its settings', () => {
  run(({ cold, expectObservable }) => {
    const edges = { leading: true, trailing: false }
    const first = throttleWith(edges)
    edges.leading = false
    edges.trailing = true
    expectObservable(cold('a-b---|').pipe(first(4))).toBe('a-----|')
  })
})

test('4 · the named throttle policies pick different edges of the same burst', () => {
  run(({ hot, expectObservable }) => {
    const burst = hot('a 99ms b 99ms c 199ms |')
    expectObservable(burst.pipe(throttleLeading(300))).toBe('a 399ms |')
    expectObservable(burst.pipe(throttleTrailing(300))).toBe('300ms c 99ms |')
    expectObservable(burst.pipe(throttleLeadingAndTrailing(300))).toBe('a 299ms c 99ms |')
  })
})

test('4 · waiting for silence restarts the clock while the trailing throttle keeps its deadline', () => {
  run(({ hot, expectObservable }) => {
    const burst = hot('a 99ms b 99ms c 399ms |')
    expectObservable(burst.pipe(throttleTrailing(300))).toBe('300ms c 299ms |')
    expectObservable(burst.pipe(waitForSilence(300))).toBe('500ms c 99ms |')
  })
})

test('4 · leading and trailing does not duplicate a lone value', () => {
  run(({ cold, expectObservable }) => {
    expectObservable(cold('a 399ms |').pipe(throttleLeadingAndTrailing(300))).toBe('a 399ms |')
  })
})

test('4 · a named accumulator agrees with an array model on 364 short histories', () => {
  let histories = 0
  /**
   * Compares the count stream with the array model and extends each history up to five actions.
   * @param events - Ordered station actions under test.
   */
  function check(events) {
    const actual = []
    of(...events).pipe(accumulateState(0), suppressUnchanged()).subscribe(n => actual.push(n))
    const expected = [0]
    for (const action of events) {
      const count = expected.at(-1)
      if (action === 'enter') expected.push(count + 1)
      if (action === 'leave' && count > 0) expected.push(count - 1)
      if (action === 'reset' && count > 0) expected.push(0)
    }
    deepStrictEqual(actual, expected)
    histories++
    if (events.length < 5) for (const action of Object.values(actions)) check([...events, action])
  }
  check([])
  equal(histories, 364)
})

test('5 · the late display receives the current state and both share one calculation', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-e-e-l-r-r-|', actions)
    const state = source.pipe(stationState())
    equal(source.subscriptions.length, 0)
    const values = { a: 0, b: 1, c: 2 }
    expectObservable(state).toBe('ab-c-b-a---|', values)
    expectObservable(state, '----^').toBe('----cb-a---|', values)
    expectSubscriptions(source.subscriptions).toBe('^----------!')
  })
})

test('5 · a fresh group starts at the supplied opening count after early departure', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const source = cold('-e---e---', actions)
    const state = source.pipe(stationState(4))
    const values = { a: 4, b: 5 }
    expectObservable(state, '^--!').toBe('ab-', values)
    expectObservable(state, '-----^--!').toBe('-----ab-', values)
    expectSubscriptions(source.subscriptions).toBe(['^--!', '-----^--!'])
  })
})

test('5 · history stays connected through the gap and closes at the session signal', () => {
  const clock = new TestScheduler(deepStrictEqual)
  clock.run(({ cold, hot, expectObservable, expectSubscriptions, flush }) => {
    const messages = cold('-a-b-c-d-e-|')
    const closed = hot('--------s')
    const history = messages.pipe(historyUntil(closed))
    equal(messages.subscriptions.length, 0)
    expectObservable(history, '^-!').toBe('-a')
    const B = []
    clock.schedule(() => history.subscribe({
      next: value => B.push([clock.now(), value]),
      complete: () => B.push([clock.now(), 'complete'])
    }), 6)
    expectSubscriptions(messages.subscriptions).toBe('^-------!')
    expectSubscriptions(closed.subscriptions).toBe('^-------!')
    flush()
    deepStrictEqual(B, [[6, 'a'], [6, 'b'], [6, 'c'], [7, 'd'], [8, 'complete']])
  })
})

test('5 · the last ten messages survive session completion, even with nobody watching', () => {
  run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const messages = cold('-abcdefghijkl----')
    const closed = hot('--------------s')
    const history = messages.pipe(historyUntil(closed))
    expectObservable(history, '^-!').toBe('-a')
    expectObservable(history, '----------------^').toBe('----------------(cdefghijkl|)')
    expectSubscriptions(messages.subscriptions).toBe('^-------------!')
  })
})

for (const delay of [500, 200]) {
  test('5 · Bern takes ' + delay + ' ms and Basel replaces it only after silence', () => {
    run(({ cold, expectObservable, expectSubscriptions, flush }) => {
      const terms = cold('a 99ms b 399ms c 549ms |', { a: 'B', b: 'Bern', c: 'Basel' })
      const bern = cold(delay + 'ms (r|)')
      const basel = cold('100ms (s|)')
      const calls = []
      const search = stationSearch(term => {
        calls.push(term)
        return term === 'Bern' ? bern : basel
      })(terms)
      deepStrictEqual(calls, [])
      const timeline = delay === 500 ? '900ms s 149ms |' : '600ms r 299ms s 149ms |'
      expectObservable(search).toBe(timeline)
      expectObservable(search, '200ms ^').toBe(timeline)
      expectSubscriptions(terms.subscriptions).toBe('^ 1049ms !')
      expectSubscriptions(bern.subscriptions).toBe(delay === 500 ? '400ms ^ 399ms !' : '400ms ^ 199ms !')
      expectSubscriptions(basel.subscriptions).toBe('800ms ^ 99ms !')
      flush()
      deepStrictEqual(calls, ['Bern', 'Basel'])
    })
  })
}

test('5 · a repeated accepted term does not restart the active lookup', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const terms = cold('a 399ms a 499ms |')
    const lookup = cold('500ms (x|)')
    expectObservable(stationSearch(() => lookup)(terms)).toBe('800ms x 99ms |')
    expectSubscriptions(lookup.subscriptions).toBe('300ms ^ 499ms !')
  })
})

test('5 · the last reader leaving cancels a pending lookup and detaches the input', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const terms = cold('a 999ms |')
    const lookup = cold('500ms (x|)')
    expectObservable(stationSearch(() => lookup)(terms), '^ 449ms !').toBe('')
    expectSubscriptions(terms.subscriptions).toBe('^ 449ms !')
    expectSubscriptions(lookup.subscriptions).toBe('300ms ^ 149ms !')
  })
})

test('5 · input completion flushes a pending term and waits for its lookup', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const terms = cold('a 99ms |')
    const lookup = cold('50ms (x|)')
    expectObservable(stationSearch(() => lookup)(terms)).toBe('150ms (x|)')
    expectSubscriptions(lookup.subscriptions).toBe('100ms ^ 49ms !')
  })
})

test('5 · a lookup error reaches readers and disconnects the terms', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const terms = cold('a 999ms |')
    const lookup = cold('20ms #', {}, 'offline')
    expectObservable(stationSearch(() => lookup)(terms)).toBe('320ms #', {}, 'offline')
    expectSubscriptions(terms.subscriptions).toBe('^ 319ms !')
  })
})

test('4 · reusing an operator across two applications creates two sharing groups', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input = cold('-a-b-|')
    const replay = replayWhileObserved(1)
    const first = input.pipe(replay)
    const second = input.pipe(replay)
    expectObservable(first).toBe('-a-b-|')
    expectObservable(first, '--^').toBe('--ab-|')
    expectObservable(second, '--^').toBe('---a-b-|')
    expectSubscriptions(input.subscriptions).toBe(['^----!', '--^----!'])
  })
})

test('4 · both replay policies retain completion and allow a fresh attempt after an error', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    for (const replay of [replayWhileObserved, replayKeepConnected]) {
      const done = cold('-a-b-|')
      const cache = done.pipe(replay(1))
      expectObservable(cache).toBe('-a-b-|')
      expectObservable(cache, '-------^').toBe('-------(b|)')
      expectSubscriptions(done.subscriptions).toBe('^----!')

      const failed = cold('-a-#')
      const retryable = failed.pipe(replay(1))
      expectObservable(retryable).toBe('-a-#')
      expectObservable(retryable, '-----^').toBe('------a-#')
      expectSubscriptions(failed.subscriptions).toBe(['^--!', '-----^--!'])
    }
  })
})

test('5 · the session control must emit, silent completion leaves history running', () => {
  run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const source = cold('-a-b-c-|')
    const silent = hot('--|')
    const history = source.pipe(historyUntil(silent))
    expectObservable(history).toBe('-a-b-c-|')
    expectSubscriptions(source.subscriptions).toBe('^------!')
    expectSubscriptions(silent.subscriptions).toBe('^-!')
  })
})
