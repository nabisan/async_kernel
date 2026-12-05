# Export Waiters, WaitSlot, Wake, Woken

- STATUS: CLOSED
- PRIORITY: 70
- TAGS: release

async_unix builds its fd waits on them: no allocation, Local wake path.
Waiters::register returns the replaced Wake so callers drop it outside
their borrow. Breaking for nothing public; 0.2.0 because of new API used
by a dependent crate.
