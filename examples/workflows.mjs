import { finalize } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { historyUntil, stationSearch, stationState } from '../dist/station.js'
import { throttleLeading, throttleLeadingAndTrailing, throttleTrailing, waitForSilence } from '../dist/operators.js'

// All clocks are virtual. Only the demo subscribes or writes to the console.
function reader(clock) {
  return (name, output$) => output$.subscribe({
    next: value => console.log(clock.now() + ' ms', name, value),
    complete: () => console.log(clock.now() + ' ms', name, 'complete')
  })
}

function stateDemo() {
  console.log('\nState · one count, two displays')
  const clock = new TestScheduler(() => {})
  const watch = reader(clock)
  clock.run(({ cold }) => {
    const actions$ = cold('-e-e-l-r-r-|', { e: 'enter', l: 'leave', r: 'reset' })
    const state$ = actions$.pipe(stationState())
    watch('A', state$)
    clock.schedule(() => watch('B', state$), 4)
  })
}

function historyDemo() {
  console.log('\nHistory · close the view, then close the session')
  const clock = new TestScheduler(() => {})
  const watch = reader(clock)
  clock.run(({ cold, hot }) => {
    const messages$ = cold('-a-b-c-d-e-|').pipe(
      finalize(() => console.log(clock.now() + ' ms', 'message source disconnected'))
    )
    const history$ = messages$.pipe(historyUntil(hot('--------s')))
    const a = watch('A', history$)
    clock.schedule(() => {
      a.unsubscribe()
      console.log(clock.now() + ' ms', 'A leaves')
    }, 2)
    clock.schedule(() => watch('B', history$), 6)
  })
}

function searchDemo(bernDelay) {
  console.log('\nSearch · Bern takes', bernDelay, 'ms')
  const clock = new TestScheduler(() => {})
  const watch = reader(clock)
  clock.run(({ cold }) => {
    const terms$ = cold('a 99ms b 399ms c 549ms |', { a: 'B', b: 'Bern', c: 'Basel' })
    const lookup = (term) => {
      const duration = term === 'Bern' ? bernDelay : 100
      console.log(clock.now() + ' ms', 'start', term)
      return cold(duration + 'ms (x|)', { x: term }).pipe(
        finalize(() => console.log(clock.now() + ' ms', 'close', term))
      )
    }
    watch('result', terms$.pipe(stationSearch(lookup)))
  })
}

function throttleDemo() {
  console.log('\nThrottling · one burst, four policies')
  const clock = new TestScheduler(() => {})
  const watch = reader(clock)
  clock.run(({ hot }) => {
    const burst$ = hot('a 99ms b 99ms c 399ms |')
    watch('leading', burst$.pipe(throttleLeading(300)))
    watch('trailing', burst$.pipe(throttleTrailing(300)))
    watch('both', burst$.pipe(throttleLeadingAndTrailing(300)))
    watch('silence', burst$.pipe(waitForSilence(300)))
  })
}

stateDemo()
historyDemo()
searchDemo(500)
searchDemo(200)
throttleDemo()
