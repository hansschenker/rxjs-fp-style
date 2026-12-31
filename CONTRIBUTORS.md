# Contributors

| Contributor | Contribution |
| --- | --- |
| [Hans Schenker](https://github.com/hansschenker) | Author, project initiator and teaching direction. Proposed making RxJS policies explicit through functional construction and readable operator names. |
| [ChatGPT (OpenAI)](https://chatgpt.com/) | AI co-author. Developed the five-level analysis with Hans, reviewed the earlier rewrite, and prepared the TypeScript examples, tests, comparisons, documentation and offline lab. |

## Origins

- [rxjs-fp at the reviewed revision](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/README.md) is the original functional rewrite. Its [contributors](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/CONTRIBUTORS.md) and [state transition model](https://github.com/hansschenker/rxjs-fp/blob/0c24be39d41b60d84b58051f2079ee60e523bace/src/behavior.ts#L3-L11) are the starting point for the [comparison](docs/from-rxjs-fp.md).
- [rxjs-curried](https://github.com/hansschenker/rxjs-curried/blob/b01372f5d1e9f054c5cc32792d9e2cbd1cbd881b/examples/functional/account.ts) explores source-last operator construction.
- We adapted our [book examples](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/2708289ef55d45625a68c3560601f71e5f03acce/src/functional-rxjs-programming.ts), [tests](https://github.com/hansschenker/rxjs-deep-dive-book-gpt/blob/2708289ef55d45625a68c3560601f71e5f03acce/test/functional-rxjs-programming.test.mjs) and [course replay helpers](https://github.com/hansschenker/rxjs-deep-dive-course-gpt/blob/e2d987696e99e7144c98674c4d2ae138b41d8f0b/labs/functional-rxjs-programming/configuration-composition.mts) for this standalone project.
- [RxJS 7.8.2](https://github.com/ReactiveX/rxjs/tree/7.8.2) provides the execution runtime. The five levels and named policies are our teaching model.

[Return to the analysis](README.md)
