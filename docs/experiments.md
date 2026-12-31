# Four experiments in functional RxJS

[Five levels](../README.md#five-levels-of-construction) · [Source](../src/station.ts) · [Run the examples](../examples/workflows.mjs) · [Check the traces](../test/station.test.mjs)

Run `npm run demo:workflows` after `npm ci`. Predict each result before looking at the log. The examples use the RxJS `TestScheduler` so that the readings, subscriptions and cancellations are repeatable. Times below are virtual milliseconds.

## Who owns the count?

**Predict.** Display A opens at 0. Someone enters at 1 and at 3. Display B opens at 4. Will B see zero first?

**Observe.** A sees the opening value of zero and the two changes. B immediately sees 2 at 4. Both see 1 at 5 and 0 at 7. A second reset at 9 changes nothing. Both complete at 11. There is one subscription to the actions.

**Explain.** `scan` applies the same pure rule that a JavaScript array could use with `reduce`. The seed alone does not emit an initial count. `startWith` makes it visible. Replay comes after the accumulation, so a late display joins the existing calculation.

```ts
const state$ = actions$.pipe(
  accumulateState(0),
  suppressUnchanged(),
  replayWhileObserved(1)
)
```

**Change the requirement.** If everybody leaves before completion, a new group starts at the supplied opening count. This policy fits a temporary display simulation. For a real station that must keep counting while screens are closed, give the count an owner with a longer lifetime or read a current count from an authoritative source.

## What survives an empty room?

**Predict.** A reads message `a` at 1 and leaves at 2. The source produces `b` at 3 and `c` at 5. B opens at 6. The session ends at 8. What did B miss?

| Time | What B sees | Why |
| ---: | --- | --- |
| 6 | `a`, `b`, `c` in order | The first connection stayed alive during the gap |
| 7 | `d` | B is now following live messages |
| 8 | Completion | The session signal closes the input to replay |

**Explain.** A view owns its own reading. The session owns the upstream connection once activated. `takeUntil` must see a value from the session control source. Completing that control source silently leaves the messages flowing.

```ts
const history$ = messages$.pipe(
  takeUntil(sessionClosed$),
  replayKeepConnected(10)
)
```

Putting `takeUntil` after replay would close individual readers while the upstream connection could keep running. Session completion stops future input. It still leaves the completed replay buffer available to late readers holding that Observable. Create a new history per session and release old references when history must be discarded.

## When does Basel cancel Bern?

**Predict.** The search box sends `B` at 0, `Bern` at 100 and `Basel` at 500. We require 300 ms of silence before accepting a term. Can a Bern result appear after the user has already typed Basel?

| Time | Accepted term or event | Bern takes 500 ms | Bern takes 200 ms |
| ---: | --- | --- | --- |
| 0 | Raw `B` | Wait | Wait |
| 100 | Raw `Bern` | Restart wait | Restart wait |
| 400 | Accept Bern | Start lookup | Start lookup |
| 500 | Raw `Basel` | Bern still running | Bern still running |
| 600 | No new accepted term | Bern still running | Deliver Bern |
| 800 | Accept Basel | Unsubscribe from Bern, start Basel | Start Basel |
| 900 | Basel response | Deliver Basel | Deliver Basel |
| 1050 | Terms complete | Complete | Complete |

**Explain.** Here “latest” means the latest *accepted* term. `switchMap` only sees a term after the silence and equality checks. Unsubscription stops delivery from the old branch. Stopping underlying work such as a request also requires a producer whose teardown cancels that work.

```ts
const searchLatest = latestWith(lookup)
const results$ = terms$.pipe(
  waitForSilence(300),
  suppressUnchanged(),
  searchLatest(),
  replayWhileObserved(1)
)
```

The last reader leaving early also disconnects the input and active lookup. A repeated accepted term does not restart a lookup. Input completion flushes a pending term and the output waits for its last active lookup. A lookup error terminates the current group.

**Design question.** If every raw keystroke must cancel the previous request immediately, let each raw term switch to a new branch containing the wait and the lookup. Decide separately whether repeated terms should reset the wait and whether input completion should flush it. Moving the wait changes those contracts as well.

## Which edge of a burst?

**Predict.** A source sends `a` at 0, `b` at 100 and `c` at 200. It stays open until 600. Compare four policies with the same duration.

| Named factory | RxJS 7.8.2 decision | Output |
| --- | --- | --- |
| `throttleLeading(300)` | `throttleTime` with leading only | `a` at 0 |
| `throttleTrailing(300)` | `throttleTime` with trailing only | `c` at 300 |
| `throttleLeadingAndTrailing(300)` | `throttleTime` with both edges | `a` at 0, `c` at 300 |
| `waitForSilence(300)` | `debounceTime` | `c` at 500 |

**Explain.** The first value opens a throttle window. Later values replace the pending trailing value without moving that first deadline. With debounce, each value restarts the wait. A lone value under both throttle edges is emitted once. The scheduler provides the clock. The operator determines which deadlines to request.

```ts
const samples$ = burst$.pipe(throttleTrailing(300))
const settled$ = burst$.pipe(waitForSilence(300))
```

The [factory definitions](../src/operators.ts) bind leading and trailing settings once and leave the duration open. The [tests](../test/station.test.mjs) compare the deadlines and verify the lone-value case.

## Reference points

The [RxJS 7.8.2 replay implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/shareReplay.ts), [switchMap](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/switchMap.ts), [debounceTime](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/debounceTime.ts) and [throttle](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/operators/throttle.ts) define the underlying behavior. The station scenarios and names express application choices.
