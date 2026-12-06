## Be nice on shared machines

You share this machine with other people and agents. Nicely gives heavy work a share of CPU
and memory so everyone can keep working. It works when everyone participates.

- On a machine opted into Nicely, wrap resource-intensive one-off commands once. Use your
  judgment about CPU, memory, and worker fan-out. Even one test can trigger a full compile.
- Run a task that already governs its heavy work as written. For an unfamiliar task, inspect
  the entrypoint before adding a wrapper. Leave lightweight commands like `rg` and
  `git status` alone.
- Choose a stable `--key` for the task. If its worker count can vary, pass the grant to its
  worker flag. Size memory for the work it actually does. For example, for a Rust test suite
  that uses about 500 MB per worker:

  ```sh
  nicely --cpus 1..8 --mem-per-worker 500M --key myproject:rust-tests -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
  ```

- If a command queues, let it wait. Use the time for other work when you can.
- If Nicely cannot reach its server or says it is running ungoverned, report the problem
  before retrying. Keep governing enabled. Do not set `NICELY=0`, unset `NICELY`, or run
  the heavy command directly to get around a connection failure.
