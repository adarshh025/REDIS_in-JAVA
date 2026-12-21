# Persistence Failure Semantics

## Write Lifecycle (AOF Enabled)
1. Validate syntax, auth/ACL, replica read-only status.
2. Acquire `store.getMutationLock()`.
3. Reject immediately with `-MISCONF` if `aofEngine.isWriteDisabled()`.
4. Capture pure-in-memory pre-image(s) of touched key(s) (or full store map for `FLUSHDB` / active eviction policies).
5. Apply command(s) in memory (if command fails validation, `WRONGTYPE`, or `OOM`, stop here — nothing appended, nothing replicated).
6. Append canonical RESP2 write(s) via `AofStorage.writeFully()`.
   - `FileChannelAofStorage` truncates back to pre-write offset if `write()` fails mid-buffer.
   - If `appendfsync always`, call `AofStorage.flush(true)` synchronously before returning.
7. On `IOException` during append or fsync:
   - Restore in-memory pre-images (including exact memory bytes & key versions).
   - Transition `AofEngine` into **`writeDisabled` (degraded)** mode (`aof_write_disabled:1`, `aof_last_write_status:err`, `aof_last_error:<reason>` in `INFO persistence`).
   - Do **not** propagate to replicas.
   - Return `-MISCONF AOF persistence failed: ...` to client.
8. Propagate canonical write(s) to replicas.
9. Return success response to client.

## Behaviour by `appendfsync` Policy
| Policy | Sync Timing | Crash Loss Window | On Fsync Failure |
|---|---|---|---|
| `always` | Synchronous `force(true)` before ACK | Minimized to OS/hardware write-cache behavior | Rolls back memory, blocks replication, enters `writeDisabled` degraded mode |
| `everysec` | Background `force(false)` every 1s | Up to ~1 second of acknowledged writes | Marks `writeDisabled=true`, logs `ERROR`, refuses subsequent writes with `-MISCONF` |
| `no` | OS page-cache driven | Unbounded OS buffer window | Append errors still roll back memory and enter `writeDisabled` degraded mode |

## Multi-Command `MULTI` / `EXEC` Behaviour
- All canonical write commands from a transaction are buffered and written via `AofEngine.appendBatch()` as one contiguous byte buffer.
- On `AofPersistenceException`, **all** in-memory changes from that `EXEC` batch are rolled back via captured pre-images, **zero** commands are propagated to replicas, and the server enters degraded mode.
- Runtime command errors inside `EXEC` (e.g., `WRONGTYPE`, `OOM` on one command) still follow Redis semantics: valid earlier commands in the batch commit normally while the failing command returns its error element.

## Background Rewrite Failure
- Writes to a temp file first and swaps via atomic move only after full serialization completes.
- If rewrite fails, the live AOF remains intact, `rewriteInProgress` resets to `false`, `aof_last_bgrewrite_status` becomes `err`, and **normal live writes continue** (does not trigger `writeDisabled`).

## Residual Edge Case
- If `write()` succeeds to the OS page cache and `force(true)` subsequently throws `IOException` under `always`, in-memory state is rolled back and further writes halt cleanly, but the OS page cache may still contain the unflushed command until evicted or crashed. Operator inspection via `INFO persistence` and restart/recovery is required to clear degraded mode.
