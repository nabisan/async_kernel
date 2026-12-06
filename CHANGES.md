## Release v0.3.0

- `PipeWriter::closed` resolves when the reader is dropped or the pipe closes.

## Release v0.2.0

- Export `Waiters`, `WaitSlot`, `Wake` and `Woken` for drivers that wait on
  file descriptors. `Waiters::register` returns the replaced `Wake`.

## Release v0.1.0

- Initial release: single-threaded deterministic `Scheduler` with timers
  (`after`, `at`, `interval`, `with_timeout`), `Ivar`, bounded `pipe` with
  pushback, and `Bus`.
