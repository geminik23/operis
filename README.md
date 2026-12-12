# Operis

A Rust SDK for tracking and coordinating work across people, software, and AI agents.

**Status:** Early development. There is no usable Rust API yet.

## Work continues beyond a single execution

An agent drafts a report. A person reviews it. A service submits it. If the service loses the response, the next step is to check whether the report arrived, not to submit it again.

Operis is designed to keep that work together as one task, even when the people, tools, and sessions involved change.

## Design goals

- **Track work without taking over execution.** Manage tasks directly or connect an existing worker, queue, or agent framework.
- **Keep outcomes distinct.** A successful run, a reviewed result, and a completed task can mean different things.
- **Make handoffs clear.** Record who requested, performed, and approved an action so the next participant knows what remains.
- **Resume safely.** Preserve enough history to distinguish a new request from a retry and an unknown outcome from a confirmed failure.

The SDK is intended to work without an AI model or a separate server. Applications can choose which operations to expose through their own tools or APIs.

## License

Operis is licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
