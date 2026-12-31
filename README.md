# Functional RxJS Programming

**How much should a reader have to know about `shareReplay` to understand a station display?**

The passenger counter can stop counting when the last display closes. The message board must remember announcements while the attendant steps away. Both need replay. The difference is who gets to stop the work.

```ts
replayWhileObserved(1)
replayKeepConnected(10)
```

Read the name to find the lifetime policy. Read the argument to find the capacity. The extra work goes into defining and testing those two behaviors once. Every pipeline that uses them can then say what it needs in one call.

[Hans Schenker](https://github.com/hansschenker) · Author and teaching direction<br>
[ChatGPT (OpenAI)](https://chatgpt.com/) · AI co-author · [Contributions and sources](CONTRIBUTORS.md)

[Five levels](#five-levels-of-construction) · [TSDoc convention](CONTRIBUTING.md) · [Lessons from rxjs-fp](docs/from-rxjs-fp.md) · [Experiments](docs/experiments.md) · [Run locally](#run-locally)

## Intuition · One count, two warning lights

A station sends three kinds of actions over time. Someone enters, someone leaves, or the counter resets. A departure at zero leaves the count at zero. Each display has its own warning threshold. A display needs a complete picture when it opens. After that it only needs the fields that changed.

Open the [offline lab](index.html) by downloading the file with **Download raw file** and opening it in a browser. Select **3 ms**, then switch the threshold between **2** and **3**. Both displays see two people. Only the first should light up. The lab replays [recorded RxJS runs](examples/trace.mjs) and works without a server.

| Virtual time | Action | Shared count | Commands at threshold 2 | Commands at threshold 3 |
| --- | --- | ---: | --- | --- |
| 0 ms | Open | 0 | `count(0)`, `warning(false)` | `count(0)`, `warning(false)` |
| 1 ms | Leave | 0 | — | — |
| 2 ms | Enter | 1 | `count(1)` | `count(1)` |
| 3 ms | Enter | 2 | `count(2)`, `warning(true)` | `count(2)` |
| 4 ms | Enter | 3 | `count(3)` | `count(3)`, `warning(true)` |
| 5 ms | Leave | 2 | `count(2)` | `count(2)`, `warning(false)` |
| 6 ms | Reset | 0 | `count(0)`, `warning(false)` | `count(0)` |
| 7 ms | Reset | 0 | — | — |

**Where should we share?** Imagine a new display joining at 4 ms with threshold 2. Replaying the last command gives it `count(3)`. It missed the instruction to turn on the light at 3 ms. Replaying the current count **before** each display decides what to draw lets the new display initialize both fields correctly.

```ts
const count$ = actions$.pipe(stationState(0))
const platform$ = count$.pipe(displayFor(2))
const entrance$ = count$.pipe(displayFor(3))
```

There is one running calculation while the displays overlap. Each display keeps its own previous reading. The [late-join test](test/policy.test.mjs) executes both placements of replay.

## Five levels of construction

These are our design choices for applications built with **RxJS 7.8.2**. The named helpers live in this repository. Standard RxJS supplies the execution machinery.

| Level | Question | Example | Result |
| --- | --- | --- | --- |
| 1. Pure functions | What does one input mean? | [`update(0, 'leave')`](src/station.ts) | A value, `0` |
| 2. Configuration functions | Which setting changes? | [`shareReplayRefCount(true)`](src/replay.ts) | A record, `{ refCount: true }` |
| 3. Curried operator factories | Which choice can we make once? | [`shareReplayWith(true)`](src/replay.ts) | A factory waiting for capacity |
| 4. Named OperatorFunctions | What behavior can enter `pipe`? | [`replayWhileObserved(1)`](src/replay.ts) | A unary function waiting for a source |
| 5. Reactive pipelines | How do the behaviors work together? | [`actions$.pipe(stationState(0))`](src/station.ts) | A description ready for readers |

The levels describe what we construct. They are independent of how many operators we place in a pipeline. The small rule at level 1 and the connection policy at level 4 meet at level 5.

### From a setting to a readable operator

A configuration function returns data. Here the records have disjoint keys, so spreading them builds a single configuration. If two fragments set the same field, the later spread wins. Applying two sharing operators would instead create two separate stores with their own lifetimes.

```ts
const config = {
  ...shareReplayBufferSize(1),
  ...shareReplayRefCount(true)
}

const replayWhileObserved = shareReplayWith(true)
const replayKeepConnected = shareReplayWith(false)
```

[The implementation](src/replay.ts) stages the decisions as `refCount → bufferSize → source$ → output$`. Currying separates the arguments. Partial application gives the first decision a name. The factory `replayWhileObserved` still needs a size. The expression `replayWhileObserved(1)` is ready to accept an Observable. TypeScript can infer its value type when the source arrives.

| Proposed spelling | RxJS 7.8.2 equivalent | Last reader leaves an active source |
| --- | --- | --- |
| `replayWhileObserved(1)` | `shareReplay({ bufferSize: 1, refCount: true })` | Disconnect and clear the active group. A later reader starts fresh. |
| `replayKeepConnected(10)` | `shareReplay({ bufferSize: 10, refCount: false })` | Stay connected after activation. Keep the ten most recent values as new ones arrive. |

Both wait for the first subscriber. Both keep the buffered values after successful completion and allow a fresh subscription after error. An unbounded live source with `refCount: false` needs an explicit owner. The history example uses a session-close emission upstream of sharing.

### From a pure rule to a pipeline

The same [`update` function](src/station.ts) can reduce a finite array to its final count or drive `scan` as each action arrives. `startWith` supplies the opening count. `distinctUntilChanged` suppresses adjacent equal readings. Only then do we share.

```ts
const state$ = actions$.pipe(
  accumulateState(0),
  suppressUnchanged(),
  replayWhileObserved(1)
)

const history$ = messages$.pipe(
  takeUntil(sessionClosed$),
  replayKeepConnected(10)
)
```

`pipe` composes unary functions from left to right. Applying `a`, then `b`, then `c` to a source constructs `c(b(a(source$)))`. That fold builds the description. During execution, `scan` folds the incoming actions over time. The first fold works on functions. The second works on values.

Use one reference to the shared output. Calling `actions$.pipe(stationState(0))` twice constructs two sharing groups, even if the same operator is reused.

### The connection to functional programming

Three ideas from our Haskell studies transfer directly. Currying lets us decide **when** to supply each argument. Function composition lets us assemble a pipeline before choosing its source. A fold separates the rule for one step from the work of repeating it. With an ongoing stream, `scan` exposes each intermediate result so that a display can work even if the source never completes.

RxJS adds questions that the pure rule cannot answer. Who starts the work? Which readers share state? What happens if a new input arrives during an earlier lookup? Who can stop the source? A useful operator name makes one of those decisions visible.

## What we learned from rxjs-fp

Our earlier [rxjs-fp](https://github.com/hansschenker/rxjs-fp) project explores how to implement a reactive library with pure operator decisions and a class-free runtime. This project asks how far the same idea takes us in ordinary RxJS code.

Its most useful idea here is a small function that returns **the next state and an ordered list of commands**. A count can change without the light changing. A command can be inspected before any screen is updated.

```ts
const step = displayStep(2)
step(1, 2) // [2, [{ kind: 'count', value: 2 }, { kind: 'warning', value: true }]]
step(2, 3) // [3, [{ kind: 'count', value: 3 }]]
step(3, 3) // [3, []]
```

[`displayStep`](src/display.ts) owns the rule. [`commandsFrom`](src/policy.ts) uses `defer` for fresh state, `scan` for transitions and `concatMap` to deliver each ordered batch. RxJS owns cancellation, errors and teardown. The subscriber owns any screen updates.

[Read the source comparison](docs/from-rxjs-fp.md) for the exact decisions we reused, how we handle feedback, and a runnable comparison with the earlier implementation.

## Verification · What would break the design?

| Change one thing | Observable consequence | Evidence |
| --- | --- | --- |
| Move replay after display decisions | A late reader can miss the light | [Display tests](test/policy.test.mjs) |
| Close a view but keep its session open | Announcements continue across the gap | [History tests](test/station.test.mjs) |
| Type Basel before Bern responds | Bern can still arrive during the 300 ms wait | [Lookup experiment](docs/experiments.md#when-does-basel-cancel-bern) |
| Use a trailing throttle instead of waiting for silence | The same burst ends at a different deadline | [Timing experiment](docs/experiments.md#which-edge-of-a-burst) |

### When is a name worth adding?

Keep `map`, `scan`, `switchMap` and other familiar operators visible when they already say exactly what the reader needs. Add a name when it settles a repeated choice that matters to callers. Ask which test would fail if that choice changed. If the only answer is a spelling change, a new wrapper probably buys little.

The same test applies to our own examples. `replayWhileObserved` exposes an otherwise hidden lifetime decision. `suppressUnchanged` is mainly a teaching aid for a team unfamiliar with `distinctUntilChanged`. A team fluent in RxJS can use the native spelling directly.

## Read the behavior on hover

In [station.ts](src/station.ts), hover over `replayWhileObserved` and `replayKeepConnected`. Both preserve the source type. The documentation tells you which connection survives when the last reader leaves and what a late reader will see.

Follow the [functional RxJS TSDoc convention](CONTRIBUTING.md) for each new operator. Document the behavior on the exported name, the choices left to the caller and one short example. The [documentation test](test/tsdoc.test.mjs) checks the emitted declarations and type-checks the examples as part of `npm test`.

## Run locally

Use Node.js 22 or newer and npm. All examples use virtual time. No API keys or network services are required to run them after installation.

```bash
git clone https://github.com/hansschenker/rxjs-fp-style.git
cd rxjs-fp-style
npm ci
npm test
npm run demo
npm run demo:workflows
```

- `npm test` builds the TypeScript, checks accepted and rejected compositions, runs the tests and checks the offline page against fresh traces.
- `npm run demo` prints the two display traces. `npm run demo:workflows` runs the shared counter, message history, station search and throttling examples.
- `npm run generate` rebuilds [index.html](index.html) from the [template](tools/template.html) and the actual RxJS runs.
- [Optional comparison](docs/from-rxjs-fp.md#run-the-comparison) runs the same four synchronous scenarios against a separately built `rxjs-fp` checkout.

## Essential Statements

> **Functional programming moves complexity into the construction of reusable abstractions so that application programming becomes simpler and more expressive.**

> **A well-designed operator name communicates the behavioral decisions already made. Its arguments communicate the decisions still open.**

> **The ultimate goal of functional RxJS programming is to describe reactive behavior by composing explicitly named, independently verifiable behaviors.**

[Read the three statements in the glossary](https://github.com/hansschenker/rxjs-cse-glossary/blob/7c3771d953d8d045a5d9ae5f63d90fc767d3eb1c/ESSENTIAL-STATEMENTS.md#functional-rxjs-programming)

## Related work

[Book chapter](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/2708289ef55d45625a68c3560601f71e5f03acce/chapters/functional-rxjs-programming.md) · [Course worksheet](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/e2d987696e99e7144c98674c4d2ae138b41d8f0b/lessons/functional-rxjs-programming.md#worksheet) · [Curried operator experiments](https://github.com/hansschenker/rxjs-curried) · [Original functional rewrite](https://github.com/hansschenker/rxjs-fp)
