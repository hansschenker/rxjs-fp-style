# What we can bring across from rxjs-fp

[Functional RxJS Programming](../README.md) · [Experiments](experiments.md) · [Reviewed snapshot of rxjs-fp](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/README.md)

## One question at two levels

Suppose a subscriber takes two readings from a synchronous source of three. Seeing two values is only half the evidence. Did the source attempt the third? When did it disconnect? What if projecting the second reading failed?

[`rxjs-fp`](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/README.md) asks how a functional implementation of the library can answer those questions. It represents an Observable as a function accepting a subscriber and returning teardown logic. Its runtime owns mutable subscription state and implements the protocol. Its operator policies can be studied independently.

This repository asks how a developer using RxJS 7.8.2 can make the same decisions visible in an application. We keep RxJS in charge of subscriptions and schedulers. The application supplies business rules and chooses where to share, when to cancel and which values a late reader needs.

| Design decision | In the earlier rewrite | In this application |
| --- | --- | --- |
| Composition | [`pipe`](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/pipe.ts#L105-L113) reduces unary functions left to right. Empty composition is identity. | [`accumulateWith`](../src/operators.ts) combines `scan` with `startWith`. [Type checks](../test/types.ts) exercise compatible and incompatible stages. |
| Pure decisions | [`mapStep` and `takeStep`](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/behavior.ts#L3-L42) return state and ordered instructions. | [`displayStep`](../src/display.ts) returns a count and zero, one or two field updates. |
| Timing of effects | [`createInterpreter`](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/interpreter.ts#L10-L38) saves state before running commands. | [`commandsFrom`](../src/policy.ts) commits the transition in `scan` before `concatMap` emits its commands. |
| Lifetime | [`createStepOperator` and `take`](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/core.ts#L402-L441) create execution state per subscription. A zero limit bypasses source connection. | `defer` creates a fresh seed for each display. `take(0)` bypasses even initialization. [Replay](../src/replay.ts) selects which data to share. |
| Verification | [Generated comparisons](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/test/generated-properties.mjs#L144-L170) check traces against a reference implementation. | [Bounded histories](../test/policy.test.mjs), [virtual time](../test/station.test.mjs) and [paired runs](../examples/compare-fp.mjs) check different failure modes. |

The [functional boundaries document](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/docs/M02.2-functional-boundaries.md#L5-L17) explains why pure decisions coexist with mutable ownership. Closing a subscription is an effect. A closure can retain state and execute effects just as a class can. Our test for a pure rule is whether immutable input data alone determines its result and calling the rule causes no outside change.

## What the step function buys us

In the rewrite, a map step advances an index and requests a projection. A separate interpreter invokes the user function. That separation makes it possible to check which index the next input receives even if a projection immediately produces another input.

For a station display, the application can inspect the instructions before touching a screen. The display remembers its last count. The incoming event is the new count. A command describes a field to update.

| Previous count | New count | Threshold | Commands in order | Reason |
| --- | ---: | ---: | --- | --- |
| Unknown | 3 | 2 | `count(3)`, `warning(true)` | A new reader needs every field |
| 2 | 3 | 2 | `count(3)` | The light was already on |
| 3 | 3 | 2 | None | Both fields agree |
| 3 | 1 | 2 | `count(1)`, `warning(false)` | The count crossed below the threshold |

The first two rows have the same input count and different responsibilities. That is why the station count can be shared while each display needs its own previous reading.

```ts
type Transition<S, C> = readonly [state: S, commands: readonly C[]]
type Step<S, E, C> = (state: S, event: E) => Transition<S, C>
```

The signature follows [the original step model](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/behavior.ts#L3-L11). Here `E` represents application values. RxJS still carries completion, failure and cancellation through its own channels. The example processes a finite list of synchronous commands per event. It does not implement a general subscription interpreter.

### What if the reader produces another input immediately?

Suppose a count of 2 turns on the light. During delivery of `count(2)` a reader synchronously sends 1 back into the source. The policy must see 2 as the previous state. Otherwise it may omit the command that turns the light back off.

[The earlier interpreter tests](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/test/behavior.test.mjs#L39-L65) cover nested execution and continuations that see current state. Our display deliberately queues the **delivery** of the second batch behind the first. `scan` has already calculated the transition when `concatMap` receives the batch.

| Delivery | Command | Origin |
| ---: | --- | --- |
| 1 | `count(2)` | First input, triggers feedback |
| 2 | `warning(true)` | Finish first batch |
| 3 | `count(1)` | Feedback input |
| 4 | `warning(false)` | Finish second batch |

Order does not guarantee atomicity. A consumer using `take(1)` can still cancel between commands. Send one complete screen value instead if both fields must always arrive together. [Both cases have executable tests.](../test/policy.test.mjs)

## Run the comparison

Start in a directory containing your `rxjs-fp-style` checkout. The separate checkout is optional. The normal build and offline lab depend only on the packages in this repository.

```bash
git clone https://github.com/hansschenker/rxjs-fp.git
git -C rxjs-fp checkout --detach 0c24be39d41b60d84b58051f2079ee60e523bace
(cd rxjs-fp && npm install && npm run build && npm run test:unit)
cd rxjs-fp-style
npm ci
npm run compare:fp -- ../rxjs-fp
```

The [comparison program](../examples/compare-fp.mjs) imports the built checkout and RxJS 7.8.2. It constructs each pipeline once, verifies that the producer has stayed idle, subscribes twice and checks that both runs start from the same index. The producer checks whether its subscriber is closed before attempting another send. The projection computes `n * 10 + index` for `1, 2, 3`.

| Scenario | Values received | Terminal event | Source behavior observed in both implementations |
| --- | --- | --- | --- |
| `take(0)` | None | Complete | Never connected, no cleanup needed |
| `take(2)` | 10, 21 | Complete | Stopped before sending 3, one teardown |
| `take(4)` | 10, 21, 32 | Complete | Source finished, one teardown |
| Throw while projecting 2 | 10 | Error | Stopped before sending 3, one teardown |

**Scope of the result.** The traces matched for these four synchronous scenarios with two independent subscriptions each. The reviewed checkout also passed 187 unit tests. The paired experiment exercises the core `pipe`, `map`, `take` and subscription protocol. The [earlier roadmap](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/README.md#L74-L82) lists additional work on lifetimes, higher-order operators and time. The sharing, search and timer experiments here run on stock RxJS 7.8.2. They make no claim of compatibility for those features in the rewrite.
