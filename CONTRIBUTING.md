# TSDoc convention for functional RxJS operators

**A reader should be able to predict the behavior from the hover.** Two operators can have the same type and make opposite decisions about who can stop the source. Hover over [`replayWhileObserved` and `replayKeepConnected`](src/replay.ts) to see the difference.

Use this convention for all our functional RxJS operators, including named partial applications. Put a `/** … */` block immediately above the name a caller imports. Keep the policy on that name even when the implementation delegates to a shared factory.

## What to document

| Part | What a reader needs |
| --- | --- |
| Summary | What flows, what changes on the next input, and which choice the name fixes |
| Timing | Units, what starts or restarts a timer, and what happens to a pending value |
| Lifetime | Whether readers share, what late readers receive and what disconnects the source |
| Termination | What completion, error or unsubscription does to pending work and retained state |
| `@typeParam` | The role of each generic declared on this call |
| `@param` | One `name - description` per argument in call order, including units, defaults and meaningful limits |
| `@returns` | What the caller receives and which choices remain open |
| `@throws` | Synchronous failures at construction, when applicable. Describe stream errors in the summary. |
| `@example` | A small, fenced TypeScript example showing the public name in use |

Keep the summary short. Include the timing, cancellation and sharing details that can change a caller’s decision. For a pure helper, explain its inputs and result. Give named internal functions a concise summary and document their arguments and returned values. Ordinary inline callbacks can rely on the surrounding function’s contract.

## Example

````ts
/**
 * Share one connection and replay recent values to late subscribers.
 * The first reader connects. When the last reader leaves an active source,
 * disconnect and clear the buffer. Completion preserves the buffer.
 * After an error the next reader starts fresh.
 *
 * @param bufferSize - Maximum number of recent values to replay. Use a positive integer.
 * @returns An operator that shares the source and preserves its value type.
 * @example
 * ```ts
 * const state$ = interval(1000).pipe(replayWhileObserved(1))
 * ```
 */
export const replayWhileObserved = shareReplayWith(true)
````

A curried factory takes arguments in stages. Document only the parameters of the call under the cursor. Put the next stage in `@returns` and show the sequence in `@example`.

| Name | Document with `@param` | Explain in `@returns` |
| --- | --- | --- |
| `shareReplayWith` | `refCount` | Factory waiting for capacity |
| `replayWhileObserved` | `bufferSize` | Operator waiting for a source |
| `suppressUnchanged` | No parameters | Operator that skips adjacent repeats |

## Verify a change

1. Add a behavioral test for the decision the name expresses. Check connection and cancellation times when they matter.
2. Run `npm test`. The [documentation test](test/tsdoc.test.mjs) reads the emitted declarations, checks summaries and tags on exported functions and type-checks each fenced `ts` example. It supplies the project functions and the RxJS imports `interval`, `of`, `takeUntil` and `timer`. Extend that import list if an example needs another RxJS function.
3. Hover over a call in a consuming TypeScript module. Check that the first sentence tells readers which policy they selected. Compare it with a sibling that has the same type.

The type check validates the examples as TypeScript. The [workflow tests](test/station.test.mjs) and [transition tests](test/policy.test.mjs) verify the behavior.
