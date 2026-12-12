# Cue design index

These documents describe the IPC v5 architecture. Start with the [Core implementation](../../crates/cue-core/src/kernel/) for execution semantics.

- [Execution kernel](kernel.md): product boundary, closed plan ADT, Scope,
  process environment, PTY topology, and Composition laws.
- [Reducer](reducer.md): Step state, Scope threading, parallel semantics,
  cancellation, and restart interruption.
- [Protocol and store](protocol.md): command/query separation, fact replay,
  operation idempotency, explicit sensitivity, and SQLite schema.
- [Runtime](runtime.md): typed Assembly, captured/PTY pipeline realization,
  output offsets, control, and recovery.
- [Language](language.md): explicit Scope input, three builtins,
  process-local assignments, per-Run PTY, and external-owner diagnostics.
- [Daemon](daemon.md): bootstrap, strict serving, atomic commands, facts,
  lifecycle, and PTY attachments.
- [Client](client.md): frontend Scope snapshots, typed dispatch, correlation,
  and multiplexed response/event routing.
- [Frontends](frontends.md): CLI, PTY passthrough, TUI, and extension boundary.
- [执行级资源扩展](resources.md): provider 配置、通用 IPC 接入、预算及安全清理。
