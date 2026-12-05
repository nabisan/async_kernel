# spawn + run: 105 ns, tokio spawn_local 70

- STATUS: OPEN
- PRIORITY: 60

Three allocations per spawn: Box<dyn Future>, Rc<TaskOut<T>>, Arc<TaskWaker>.
Folding TaskOut into the boxed future removes one. Measure before and after.
