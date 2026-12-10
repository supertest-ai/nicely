## Be nice on shared machines

You share this machine with other people and agents. Nicely gives heavy work a share of CPU
and memory so everyone can keep working. It works when everyone participates.

- On a machine opted into Nicely, wrap resource-intensive one-off commands once at the leaf
  command that does the work (never wrap an orchestrator that already calls wrapped leaves).
  Check for a compile or worker fan-out even when running a single test.
- Run a task that already governs its heavy work as written. For an unfamiliar task, inspect
  the entrypoint before adding a wrapper. Leave lightweight commands like `rg` and
  `git status` alone.
- Choose a stable `--key` for the task. If its worker count can vary, start with floor `1`
  (`--cpus 1..N`) and pass `{cpus}` to its worker flag. Leave memory undeclared by default so
  history sizes it without a hard kill cap—ranged tasks auto-fit base + per-worker once runs span
  `≥ 2×` in width (`≥ 0.9.2`). Add `--provisional` for a first-run sizing line, but do **not**
  paste its fixed `--mem` onto a ranged task (that disables auto-fit and turns on `MemoryMax`).
  Declare memory only when first runs must not overshoot, a hard cap is needed, or a ranged task
  needs width-proportional bookings from run one (`--unmeasured` is **not** exempt from `MemoryMax`
  / watchdog when memory is declared, and its OOM kills never auto-double):

  ```sh
  nicely --cpus 1..8 --key myproject:rust-tests -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
  ```

- If a command queues, let it wait. Use the time for other work when you can.
- If Nicely cannot reach its server or says it is running ungoverned, report the problem
  before retrying. Keep governing enabled. Do not set `NICELY=0`, unset `NICELY`, or run
  the heavy command directly to get around a connection failure.

### Sizing a task

For the full day-one-to-refinement workflow, see
[Sizing Tasks](https://github.com/supertest-ai/nicely/blob/main/docs/sizing.md).

- **Default:** wrap the leaf with `--cpus 1..N` (floor `1`) and no memory declaration, and let
  history size it. Do not repeat value flags (`--cpus`, `--mem`, `--mem-per-worker`,
  `--container-mem`, `--container-mem-per-worker`, `--off-cpus`, `--key`, `--class`): duplicates
  exit `64` (`≥ 0.8.24`).
- **Exception — `nicely bench`:** use `nicely bench` for new ranged tasks needing a verified
  declared `--mem` + `--mem-per-worker` split, a measured CPU knee, or widths history has never
  seen. Pass `{cpus}` (or read `NICELY_CPUS`) in the command and `--class gate` to queue ahead of
  background CI (`nicely bench` does not accept `--container-mem*`: on sliced Linux it folds client
  + container peaks into one proposal; on macOS/unsliced Linux it cannot see containers):

  ```sh
  nicely bench --key myproject:rust-tests --class gate -- cargo test -j '{cpus}' -- --test-threads='{cpus}'
  ```

  Read the JSON on stdout (`proposed`, `knee`, `mem`, `notes`; run times exclude grant wait).
  Outside CPU load and missing samples invalidate timings only, not memory. When memory-invalid
  widths or a failed check prevent a ranged fit, `mem.fit` is `"failed"`, `proposed.mem` /
  `proposed.mem_per_worker` are `null`, `nicely bench` exits `1`, and `mem.advice` (also on stderr)
  says which widths to rerun or to bench the unwrapped inner command.
