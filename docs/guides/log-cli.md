# CLI log inspection (D15o)

`dispatch logs JOB_ID` selects the latest attempt and reads both stdout and
stderr catalog cursors. `--stream stdout|stderr` narrows the read. `--follow`
polls once per second, switches to a newer attempt after a retry, and stops
when the job and latest attempt are terminal.

The command prints only records whose object bytes passed the client's exact
version, size, hash, identity, and gap checks. Each record appears on one line
with stream and sequence. Every nonprintable byte, backslash, newline, invalid
UTF-8 byte, and ANSI escape is shown as `\xHH`; the CLI never emits those bytes
directly to the terminal. Frozen completion gaps appear in a single
`[logs incomplete ...]` line for each attempt.

The server cursor allows polling after empty pages. If the command stops, a
new invocation replays available history from the start. Workers publish sealed
segments during execution. A capture or spool failure can leave incomplete logs
without invalidating a successful job's verified output. The
[strict Linux full-disk gate](../verification/runtime-failures.md#full-disk-during-noisy-log-capture)
verifies the surviving ready message and explicit incomplete-log line through
this CLI.
