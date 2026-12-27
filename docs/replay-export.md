# Exporting input segments

`nicely replay-export` copies closed [input segments](analysis.md#native-replay-inputs-jsonl)
through a privacy boundary, so they can leave the host for scheduler analysis. It only writes
files on this host. Uploading them is the job of a separate exporter. This page describes the
contract that exporter relies on.

```sh
nicely replay-export --out ~/nicely-export            # every closed segment in the state dir
nicely replay-export --out ~/nicely-export inputs-2026-12-04-12345-1796340000000-1.jsonl.gz
```

A segment is closed once it is gzipped, or once it is plain, unmodified for over an hour, and
the server named in it has exited. A running server writes its open segment every second, but a
host that slept leaves it untouched, so its age alone doesn't prove it closed. A plain segment of
a live server exports once that server gzips it.

## What leaves the host

An export keeps everything the scheduler decides from:

- the checkpoint's engine state;
- every packet's `seq`, `batch_id`, `mono_ms` and `wall_ms`, so batches, their order and their
  timing are unchanged;
- what each `WANT` and `REQ` asked for: class, widths, memory, estimates, history and model. From
  these, replay reproduces every grant and wait;
- every machine sample: busy, governed and yielding CPU, per-root usage, available memory, load
  and PSI. That is the host's load from all work, governed or not.

Connection, task, lease and op ids are kept, and so are pids, process start times and process
groups. The engine matches processes by them, and they hold no text.

uids don't leave the host ([ADR 0002](adr/0002-host-wide-server.md)). Each uid becomes a 32-bit
HMAC-SHA256 of it under this host's export key. The engine only compares uids, so equal uids stay
equal and the decisions don't change. A pseudonym and the wall-clock times still say that one
account worked when, so treat an export as data about the host's users.

A run's group is the only text the scheduler compares, and only for equality. Each group becomes
`p` followed by 16 hex digits: an HMAC-SHA256 of the group under this host's export key. Equal
groups stay equal across segments and across exports from the same host. Without the key, nobody
can test a guessed name, or uid, against a pseudonym. Two groups are left as they are: `""` (no group) and
`task-N`, which is the name the engine gives a task's own run.

A share's name (`nicely serve --share NAME:MEM:MAX`) is the other text the scheduler compares, also
only for equality: the server's share and each task's `--share` must still match. Share names get
the same pseudonym as a group of the same name would.

Everything else that is free text is emptied or dropped. That covers:

- task and run labels, `thread`, `task_id`, `repo` and `tags`;
- slice and cgroup paths;
- error and refusal text, and nested records;
- the client protocol string;
- a blocked task's explanation.

A few strings keep a fixed format and are checked against it:

- `enforce` must be `cgroup` or `watchdog`;
- a stop signal must be `SIGTTIN`, `SIGTTOU`, `SIGSTOP` or `SIGTSTP`;
- `pressure_label` must be `normal`, `warn`, `critical` or `psi N.NN%`;
- versions must be semantic versions;
- `source_revision` must be a 40-hex commit;
- the instance id must be `<pid>-<ms>`.

An `enforce` value, stop signal or pressure label that fails its format is emptied, and so is
the engine's own version. A bad `source_revision` is dropped. A checkpoint whose scheduler version
or instance id fails its format is refused whole.

The export key is `$XDG_STATE_HOME/nicely/export-key`. It holds 32 random bytes, has mode `0600`,
and is made on the first export. Never upload it. If you delete it, later pseudonyms stop matching
earlier ones.

## How the boundary fails closed

- **Rebuilt, not filtered.** Each packet is rebuilt field by field from its typed value. A new
  packet kind or frame stops the build until `src/runtime/replay/scrub.rs` classifies it. So does
  a new field on a packet, a `WANT`, a `REQ` or a machine sample. Nested values that hold only
  numbers, such as a want's widths or a root's usage, are copied whole, and the guard covers them.
- **Guarded by type.** Each rebuilt record is then checked string by string. The guard puts a
  marker in place of the string and parses the record back into its Rust type. If the marker
  survives, the field takes arbitrary text, and its string must be empty, an issued pseudonym, a
  `task-N` run name, or in one of the formats above. Otherwise the record is refused. A field
  that is an enum rejects the marker, so its value needs no check. Map keys are checked the same
  way. This catches a field the rebuild missed, including one in the engine state.
- **Unknown fields refuse the record.** If a record holds a field this build doesn't model, for
  example from a newer writer, it is replaced by `{"input_log_gap": "unexportable_record"}`. If
  the checkpoint holds one, the whole segment is refused.
- **Bounded input.** A segment over four times the 64 MiB rotation size is refused, and so is a
  line over 64 KiB.
- **Equivalence check.** Every exported segment is replayed through the engine twice: once from
  the original, once from the export. Two things must match, or the segment is refused and
  nothing is written:
  - The decisions, batch by batch. A decision is any effect except event records, logs and
    published snapshots. A `WAIT` line is compared without its `why=` and `head=` fields, which
    explain the wait in words and name the task at the head of the queue. Its queue position,
    widths, reason and start estimate are compared. Status and error text is not compared.
  - The final engine states, once labels, paths and explanations are emptied on both sides.

## Output

Each exported segment is written to `--out` as `inputs-<date>-<instance>-<seq>.jsonl.gz`, gzipped
with no name or time in the header, mode `0600`. The name is built from the checkpoint's
validated fields. `nicely replay` reads an export like any segment. `--out` can't be the
directory a segment is in.

`nicely replay-export` prints one JSON line per segment:

```json
{"source":"inputs-2026-12-04-12345-1796340000000-1.jsonl.gz","output":"inputs-2026-12-04-12345-1796340000000-1.jsonl.gz","status":"exact","reason":null,"packets":31877,"batches":31790,"dropped_records":0,"input_log_gaps":0,"malformed_lines":0,"seq_gaps":0,"decisions_equivalent":true,"state_equivalent":true}
```

| `status` | Meaning |
|---|---|
| `exact` | Every record exported, and replaying the export reproduces the original's decisions. |
| `approximate` | Written, and the decisions match, but the export has gaps. Each gap is an explicit marker, so `nicely replay` reports the export as approximate. The gaps are counted as `input_log_gaps` and `seq_gaps` (already in the source), `malformed_lines` (records this build can't read, which neither replay sees) and `dropped_records` (records the guard refused). The original's replay still sees a refused record, so if leaving it out changes a decision, the segment is refused as `not_equivalent` instead. |
| `refused` | Nothing written. `reason` says why. |

`reason` is one of:

| Reason | Why the segment was refused |
|---|---|
| `segment_open` | The segment may still be written to. |
| `output_beside_source` | `--out` is the directory the segment is in. |
| `unreadable` | The segment couldn't be read or decompressed. A plain segment the server gzips during the export reads this way; its `.gz` exports on the next run. |
| `segment_too_large` | The segment is over four times the 64 MiB rotation size. |
| `bad_checkpoint` | The first line isn't a checkpoint. |
| `legacy_header` | The segment starts with a `server_start` header from before checkpoints. |
| `unsupported_checkpoint` | The checkpoint's schema isn't this build's. |
| `unknown_checkpoint_fields` | The checkpoint holds a field this build doesn't model. |
| `bad_instance_id` | The instance id isn't `<pid>-<ms>`. |
| `unclassified_text_in_checkpoint` | The guard found free text in the scrubbed checkpoint state. |
| `not_equivalent` | Replaying the export didn't reproduce the original's decisions or final state. |
| `write_failed` | The output couldn't be written. |

None of these fields carries record content or a directory. The command exits `1` if any segment
was refused.

## For an uploading exporter

- Run `nicely replay-export --out DIR` as the user whose state directory holds the segments.
- Upload a file only if its line says `exact` or `approximate`. Upload that line next to it, and
  keep the status with the data, so an approximate export is never treated as exact.
- Never upload `source` files, `export-key`, or anything else from the state directory.
- The export uses the format version of the build that wrote it. Analyse it with the same nicely
  version: `nicely replay` refuses a checkpoint whose schema differs.
- Re-exporting with the same key gives the same pseudonyms, so the uploader can deduplicate by
  output name.
