# Redis 3.x Persistence Architecture

This document describes the persistence subsystem of Redis 3.x, covering RDB snapshots, AOF append-only files, endianness conversion, and LZF compression. Together these modules provide Redis with durable, portable, and space-efficient on-disk storage.

---

## 1. RDB (Redis Database) Snapshot Persistence

**Files:** `rdb.h`, `rdb.c`

### 1.1 Purpose

The RDB module implements point-in-time snapshot persistence. It serializes the entire in-memory dataset into a compact binary file on disk. This file can be loaded at startup to restore the database, or streamed directly to replicas for full synchronization.

RDB solves the following problems:
- **Cold restart recovery**: Load a complete database from disk after a shutdown or crash.
- **Full replication sync**: Masters send an RDB dump to new replicas to seed their state.
- **Backup / archival**: A compact binary format suitable for periodic backups.
- **Minimal disk I/O during normal operation**: Snapshot writes are performed via `fork()` + Copy-On-Write, so the main process is not blocked.

### 1.2 Key Data Structures (Defines/Enums)

#### 1.2.1 RDB Version

```c
#define RDB_VERSION 7
```
The current RDB format version. Incremented when the format changes in a backward-incompatible way.

#### 1.2.2 Length Encoding Types (First Byte Encoding)

The first byte of a length field uses its two most significant bits to encode the length format:

```c
#define RDB_6BITLEN  0   // 00xxxxxx  -> 6-bit length (values 0-63)
#define RDB_14BITLEN 1   // 01xxxxxx + 1 byte -> 14-bit length
#define RDB_32BITLEN 2   // 10xxxxxx + 4 bytes -> 32-bit length (network byte order)
#define RDB_ENCVAL   3   // 11xxxxxx -> special encoding; lower 6 bits specify encoding type
#define RDB_LENERR UINT_MAX  // Error sentinel for load failure
```

#### 1.2.3 Encoded Value Types (used when first byte == RDB_ENCVAL)

```c
#define RDB_ENC_INT8  0   // 8-bit signed integer
#define RDB_ENC_INT16 1   // 16-bit signed integer
#define RDB_ENC_INT32 2   // 32-bit signed integer
#define RDB_ENC_LZF   3   // LZF-compressed string
```

#### 1.2.4 Object Types (Type Byte)

```c
// Core object types
#define RDB_TYPE_STRING 0
#define RDB_TYPE_LIST   1
#define RDB_TYPE_SET    2
#define RDB_TYPE_ZSET   3
#define RDB_TYPE_HASH   4

// Internal-encoding-specific types (zipped forms)
#define RDB_TYPE_HASH_ZIPMAP      9   // Zipmap-encoded hash (Redis 2.4 compat)
#define RDB_TYPE_LIST_ZIPLIST    10   // Ziplist-encoded list
#define RDB_TYPE_SET_INTSET      11   // Intset-encoded set
#define RDB_TYPE_ZSET_ZIPLIST    12   // Ziplist-encoded sorted set
#define RDB_TYPE_HASH_ZIPLIST    13   // Ziplist-encoded hash
#define RDB_TYPE_LIST_QUICKLIST  14   // Quicklist-encoded list (Redis 3.2+)
```

Object type validity is checked via:
```c
#define rdbIsObjectType(t) ((t >= 0 && t <= 4) || (t >= 9 && t <= 14))
```

#### 1.2.5 RDB Opcodes (Control Codes)

```c
#define RDB_OPCODE_AUX            250  // Auxiliary key-value metadata field
#define RDB_OPCODE_RESIZEDB       251  // Hint for hash table sizing
#define RDB_OPCODE_EXPIRETIME_MS  252  // Key expiry in milliseconds
#define RDB_OPCODE_EXPIRETIME     253  // Key expiry in seconds (legacy)
#define RDB_OPCODE_SELECTDB       254  // Switch to a database index
#define RDB_OPCODE_EOF            255  // End of file marker
```

#### 1.2.6 Load Flags (String Object Loading Policy)

```c
#define RDB_LOAD_NONE   0         // Default: load as unencoded Redis object
#define RDB_LOAD_ENC    (1<<0)    // Allow memory-efficient integer encoding
#define RDB_LOAD_PLAIN  (1<<1)    // Return raw zmalloc'd buffer (no redisObject wrapping)
// RDB_LOAD_SDS mentioned in the comment is not a #define but a concept
```

### 1.3 Key API Functions

#### Low-Level I/O Primitives

| Function | Signature | Purpose |
|---|---|---|
| `rdbWriteRaw` | `static int rdbWriteRaw(rio *rdb, void *p, size_t len)` | Write raw bytes to the RDB I/O stream. Returns number of bytes written or -1 on error. |
| `rdbSaveType` | `int rdbSaveType(rio *rdb, unsigned char type)` | Write a single type/opcode byte. |
| `rdbLoadType` | `int rdbLoadType(rio *rdb)` | Read a single type/opcode byte. Returns -1 on error. |

#### Time Serialization

| Function | Purpose |
|---|---|
| `rdbLoadTime` | Read a 32-bit timestamp from RDB (seconds precision). |
| `rdbSaveMillisecondTime` | Write a 64-bit timestamp (millisecond precision). |
| `rdbLoadMillisecondTime` | Read a 64-bit timestamp (millisecond precision). |

#### Length Encoding

| Function | Purpose |
|---|---|
| `rdbSaveLen` | Write a length value using the compact encoding scheme (6/14/32-bit). Uses `htonl()` for 32-bit lengths. |
| `rdbLoadLen` | Read a length value. Sets `*isencoded=1` if the byte was actually an encoding type (RDB_ENCVAL). Returns `RDB_LENERR` on failure. |

#### String Encoding/Decoding

| Function | Purpose |
|---|---|
| `rdbEncodeInteger` | Attempt to encode a `long long` into a compact integer representation (INT8/INT16/INT32). Returns encoded length (2, 3, or 5 bytes) or 0 if out of range. |
| `rdbTryIntegerEncoding` | Check if a raw string represents an integer that can be compactly encoded. |
| `rdbLoadIntegerObject` | Decode an integer from INT8/INT16/INT32 encoding. Returns a plain string, encoded object, or SDS depending on flags. |
| `rdbSaveRawString` | Save a raw byte string, trying integer encoding first (for strings <= 11 bytes), then LZF compression (for strings > 20 bytes if `server.rdb_compression` is enabled), then falling back to verbatim length+data. |
| `rdbSaveStringObject` | Save a redisObject string. Short-circuits for OBJ_ENCODING_INT. |
| `rdbSaveLongLongAsStringObject` | Save a `long long` either as an encoded integer or as a string. |
| `rdbGenericLoadStringObject` | Core string loading function. Dispatches based on `isencoded` flag to handle INT8/INT16/INT32/LZF encodings or plain length-prefixed data. |

#### LZF Compressed Strings

| Function | Purpose |
|---|---|
| `rdbSaveLzfBlob` | Write an LZF-compressed blob: type byte (RDB_ENC_LZF), compressed length, original length, compressed data. |
| `rdbSaveLzfStringObject` | Attempt LZF compression of a string. Requires at least 4 bytes of savings; for strings <= 4 bytes, returns 0 (not worth it). |
| `rdbLoadLzfStringObject` | Load an LZF-compressed string: reads compressed and original lengths, reads compressed data, decompresses with `lzf_decompress()`. Returns plain buffer or redisObject depending on flags. |

#### Object-Level I/O

| Function | Purpose |
|---|---|
| `rdbSaveObjectType` | Write the type byte for a Redis object, mapping from in-memory type/encoding to RDB type (e.g., OBJ_LIST+OBJ_ENCODING_QUICKLIST -> RDB_TYPE_LIST_QUICKLIST). |
| `rdbLoadObjectType` | Read and validate an object type byte. Returns -1 for invalid types. |
| `rdbSaveObject` | Serialize a complete Redis object. Handles all types: STRING (direct write), LIST (quicklist nodes), SET (hash table or intset blob), ZSET (ziplist blob or skiplist with scores), HASH (ziplist blob or hash table). |
| `rdbSavedObjectLen` | Compute the on-disk length of an object without writing. Passes NULL as the rio argument to `rdbSaveObject`. |
| `rdbLoadObject` | Deserialize a Redis object from RDB. Handles all 14 RDB types, performing necessary conversions (e.g., ziplist thresholds, intset-to-hashtable conversion). |
| `rdbSaveDoubleValue` | Save a double with special sentinel values: 253=NaN, 254=+inf, 255=-inf. Otherwise stores as string length + string. |
| `rdbLoadDoubleValue` | Read a double, interpreting the same sentinel values. |

#### Key-Value Pair & AUX Fields

| Function | Purpose |
|---|---|
| `rdbSaveKeyValuePair` | Write a key-value pair with optional expiry. Skips already-expired keys (returns 0). Sequence: [EXPIRE opcode + time] [type] [key] [value]. |
| `rdbSaveAuxField` | Write an AUX field: [AUX opcode] [key] [value]. Used for metadata. |
| `rdbSaveAuxFieldStrStr` | Wrapper using `strlen()` for both key and value. |
| `rdbSaveAuxFieldStrInt` | Wrapper using `strlen(key)` + integer-to-string for value. |
| `rdbSaveInfoAuxFields` | Save standard metadata fields: redis-ver, redis-bits, ctime, used-mem. |

#### Full File Operations

| Function | Signature | Purpose |
|---|---|---|
| `rdbSave` | `int rdbSave(char *filename)` | Synchronous save. Writes to a temp file (`temp-<pid>.rdb`), flushes, fsyncs, then atomically renames to the target filename. Updates `server.dirty` and `server.lastsave`. |
| `rdbSaveBackground` | `int rdbSaveBackground(char *filename)` | Background save via `fork()`. Child writes RDB, parent continues serving. Tracks COW memory usage. Sets `server.rdb_child_pid`. |
| `rdbSaveToSlavesSockets` | `int rdbSaveToSlavesSockets(void)` | Diskless replication: forks a child that writes RDB directly to replica sockets with an EOF marker (`$EOF:<random hex>`). Uses a pipe to communicate which replicas succeeded. |
| `rdbSaveRio` | `int rdbSaveRio(rio *rdb, int *error)` | Core serialization: writes the magic string (`REDIS0007`), AUX fields, then iterates all databases writing SELECTDB, RESIZEDB, and all key-value pairs, ending with the EOF opcode and a CRC64 checksum. |
| `rdbSaveRioWithEOFMark` | `int rdbSaveRioWithEOFMark(rio *rdb, int *error)` | Wraps `rdbSaveRio` with a `$EOF:<random_hex>\r\n` prefix/suffix so recipients can detect end-of-stream without parsing content. |
| `rdbLoad` | `int rdbLoad(char *filename)` | Load an RDB file. Validates magic string and version, then loops reading opcodes until EOF. Handles SELECTDB, RESIZEDB, AUX, EXPIRE, EXPIRE_MS. Skips keys already expired (unless this server is a replica). Verifies CRC64 checksum for version >= 5. |
| `rdbRemoveTempFile` | `void rdbRemoveTempFile(pid_t childpid)` | Remove the temp file `temp-<childpid>.rdb`. Called on signal termination of the child. |

#### Completion Handlers

| Function | Purpose |
|---|---|
| `backgroundSaveDoneHandler` | Dispatcher that calls either `backgroundSaveDoneHandlerDisk` or `backgroundSaveDoneHandlerSocket` based on `server.rdb_child_type`. |
| `backgroundSaveDoneHandlerDisk` | Handles completion of a disk-based BGSAVE: updates dirty counter, lastsave time, notifies waiting replicas. |
| `backgroundSaveDoneHandlerSocket` | Handles completion of a socket-based BGSAVE: reads success report from child via pipe, terminates replicas that failed to receive the RDB, notifies waiting replicas. |

### 1.4 RDB File Format

The RDB file has this structure (version 7):

```
[9 bytes]  Magic string: "REDIS0007"
[AUX]      AUX fields: redis-ver, redis-bits, ctime, used-mem
--------------------------------------------------------------
For each database (0..dbnum-1):
  [SELECTDB] [db_index]                           -- Switch database
  [RESIZEDB] [db_hash_size] [expires_hash_size]   -- Pre-size hash tables
  For each key-value pair:
    [optional: EXPIRE_MS | EXPIRE] [timestamp]    -- Expiry
    [type_byte]                                   -- Object type
    [key_string]                                  -- Key (string-encoded)
    [value_data]                                  -- Value (object)
--------------------------------------------------------------
[EOF]                                              -- End marker
[8 bytes] CRC64 checksum                           -- Integrity verification
```

#### 1.4.1 Magic String

Always `REDIS` followed by a 4-digit version number (e.g., `REDIS0007`). The loader checks that the first 5 bytes are `REDIS` and that the version is in the range 1..RDB_VERSION.

#### 1.4.2 Length Encoding (Detailed)

The length encoding scheme is applied to strings, hash table sizes, list lengths, etc.:

- **6-bit (0-63)**: The first byte has two MSB set to `00`. The remaining 6 bits are the length. 1 byte total.
- **14-bit (64-16383)**: The first byte has MSB `01`. The next 8 bits come from a second byte. 2 bytes total.
- **32-bit (16384+)**: The first byte has MSB `10`. The next 4 bytes are a 32-bit big-endian integer (network byte order via `htonl`). 5 bytes total.
- **Encoded value**: MSB `11`. The lower 6 bits specify the encoding (RDB_ENC_INT8, RDB_ENC_INT16, RDB_ENC_INT32, RDB_ENC_LZF).

#### 1.4.3 String Storage

A string is stored as `[encoded_length][raw_data]`, where the encoded length uses the scheme above. Before writing, `rdbSaveRawString` attempts two optimizations:

1. **Integer encoding** (strings <= 11 bytes): If the string is a valid integer fitting in INT8/INT16/INT32 range, store as `[RDB_ENCVAL | RDB_ENC_INT*][integer_bytes]`. This saves space for numeric strings.
2. **LZF compression** (strings > 20 bytes): If `server.rdb_compression` is enabled, attempt LZF compression. If the compressed result saves at least 4 bytes, store as `[RDB_ENCVAL | RDB_ENC_LZF][compressed_len][original_len][compressed_data]`.

#### 1.4.4 CRC64 Checksum

For version >= 5, an 8-byte CRC64 checksum of the entire file content is appended after the EOF opcode. The checksum accumulator is updated progressively during both writing and reading. On the writing side, the checksum bytes are converted to little-endian format before writing. On the reading side, a memrev is applied before comparison. If the checksum is 0 (disabled), no check is performed.

### 1.5 Implementation Notes

#### Crashing Safety / Atomicity

- `rdbSave` writes to a temporary file, then uses `rename(2)` to atomically replace the target file. This ensures the RDB file is never left in a partial/corrupt state.
- The temporary file is named `temp-<pid>.rdb`, using the writing process's PID.
- On error, the temp file is explicitly `unlink()`ed.

#### Background Save (fork() + COW)

- `rdbSaveBackground` forks a child process. The child iterates the database and writes to disk while the parent continues serving client requests.
- Linux Copy-On-Write ensures the parent's memory is not duplicated. The child's memory usage is typically small unless there are many writes during the save.
- Only one child (RDBSave or BGSAVE or AOF rewrite) is allowed at a time; the function returns `C_ERR` if a child is already running.
- The handler `backgroundSaveDoneHandlerDisk` resets `server.dirty` by subtracting `server.dirty_before_bgsave`, so it only counts changes since the last save.

#### Diskless Replication

- `rdbSaveToSlavesSockets` forks a child that writes the RDB directly to replica socket file descriptors using `rioInitWithFdset`.
- The child process reports back to the parent via a pipe which replicas succeeded or failed.
- The `$EOF:<random_hex>` protocol prefix/suffix allows recipients to detect the end of the stream without parsing the binary RDB data.

#### Expiry Handling During Load

- When loading, if the server is NOT a replica (no masterhost), already-expired keys are silently skipped (`rdbLoad`, line ~1396).
- When loading as a replica, all keys are loaded regardless of expiry, because the master is authoritative for key expiry.

#### Type Conversions During Load

- RDB serializes objects using the most compact encoding (ziplist, intset, etc.). During loading, if the loaded data exceeds configuration thresholds (e.g., `hash_max_ziplist_entries`), the object is automatically converted to the appropriate data structure.
- Legacy zipmap-encoded hashes (RDB_TYPE_HASH_ZIPMAP from Redis 2.4) are converted to ziplist hashes, then potentially to hash tables.

### 1.6 Relationships

| Module | Relationship |
|---|---|
| `rio.h / rio.c` | RDB uses the `rio` abstraction for all I/O. The same `rdbSaveRio` function works with file-based or socket-based IO. |
| `server.h` | Uses `server.rdb_child_pid`, `server.rdb_filename`, `server.dirty`, `server.lastsave`, `server.rdb_checksum`, `server.rdb_compression`. |
| `lzf.h` | Compression of string values in RDB files. |
| `endianconv.h` | Uses `htonl()`/`ntohl()` implicitly for 32-bit lengths (rdbSaveLen/rdbLoadLen). Uses `memrev64ifbe` for CRC64 checksum byte-swapping. |
| `replication` | RDB is the primary mechanism for full resynchronization (SYNC/PSYNC). |
| `aof.c` | AOF and BGSAVE are mutually exclusive in terms of child processes. BGSAVE SCHEDULE allows coordination. |

---

## 2. AOF (Append-Only File) Persistence

**File:** `aof.c`

### 2.1 Purpose

The AOF module implements command-logging persistence. Every write command is appended to a log file in Redis protocol format. On restart, the log is replayed to reconstruct the database state. AOF provides:

- **Higher durability than RDB**: Fsync policies can guarantee every write, every second, or OS-managed durability.
- **Crash safety**: Even a hard crash typically loses only the last second (or less) of data.
- **Human-readable logs**: The AOF file is a sequence of Redis commands in the standard wire protocol (RESP).
- **Background rewriting**: Compacts the log to prevent unbounded growth.

### 2.2 Key Data Structures

#### 2.2.1 AOF Rewrite Buffer Block

```c
#define AOF_RW_BUF_BLOCK_SIZE (1024*1024*10)  // 10 MB per block

typedef struct aofrwblock {
    unsigned long used, free;                   // Bytes used and free
    char buf[AOF_RW_BUF_BLOCK_SIZE];            // 10 MB fixed-size buffer
} aofrwblock;
```

A linked list of these 10 MB blocks accumulates commands that arrive during a background AOF rewrite. The block-based approach avoids large `realloc()` operations that might trigger memory copies.

#### 2.2.2 AOF Fsync Policies

The fsync policy is an enum (defined elsewhere, likely in server.h):
- `AOF_FSYNC_ALWAYS`: fsync after every write command (safest, slowest)
- `AOF_FSYNC_EVERYSEC`: fsync every second via background thread (default)
- `AOF_FSYNC_NO`: let OS handle fsync (fastest, least safe)

#### 2.2.3 AOF State Machine

The AOF subsystem operates in states (defined elsewhere):
- `AOF_OFF`: AOF is disabled
- `AOF_ON`: AOF is enabled and actively logging
- `AOF_WAIT_REWRITE`: AOF was just enabled, waiting for the initial background rewrite to complete

### 2.3 Key API Functions

#### AOF Rewrite Buffer Management

| Function | Purpose |
|---|---|
| `aofRewriteBufferReset` | Free and reinitialize the rewrite buffer list. |
| `aofRewriteBufferSize` | Return the total used bytes across all blocks. |
| `aofRewriteBufferAppend` | Append data to the rewrite buffer, allocating new 10 MB blocks as needed. Logs at NOTICE/WARNING when crossing block count thresholds (every 10 and 100 blocks). |
| `aofRewriteBufferWrite` | Write the entire buffer (all blocks) to a file descriptor. Returns -1 on any short write. |
| `aofChildWriteDiffData` | Event handler: sends buffered diff data to the child process via pipe. Processes one block at a time, removing emptied blocks. Removes itself from the event loop when the buffer is empty or `server.aof_stop_sending_diff` is set. |

#### Command Serialization

| Function | Signature | Purpose |
|---|---|---|
| `catAppendOnlyGenericCommand` | `sds catAppendOnlyGenericCommand(sds dst, int argc, robj **argv)` | Serialize a command into RESP wire format (multibulk encoding: `*N\r\n$L\r\n...`). |
| `catAppendOnlyExpireAtCommand` | `sds catAppendOnlyExpireAtCommand(sds buf, struct redisCommand *cmd, robj *key, robj *seconds)` | Translate EXPIRE, PEXPIRE, EXPIREAT, SETEX, PSETEX into PEXPIREAT commands for absolute, millisecond-precision expiry. |
| `feedAppendOnlyFile` | `void feedAppendOnlyFile(struct redisCommand *cmd, int dictid, robj **argv, int argc)` | Main entry point called after every write command. Handles SELECT detection, command translation (SETEX->SET+PEXPIREAT, etc.), and appends to both the AOF buffer and (if a rewrite is in progress) the rewrite diff buffer. |

#### AOF File I/O

| Function | Purpose |
|---|---|
| `flushAppendOnlyFile` | Write the AOF buffer to disk and optionally fsync. Corner cases: (a) everysync with pending background fsync may postpone the write up to 2 seconds; (b) on write error, for ALWAYS policy the server exits, for other policies the error is recorded and partial data is trimmed; (c) successful writes may recycle or free the SDS buffer depending on size; (d) respects `no-appendfsync-on-rewrite`. |
| `aof_background_fsync` | Schedule an fsync of the AOF fd on a background I/O thread (`bioCreateBackgroundJob`). |
| `startAppendOnly` | Initialize AOF: open the AOF file, schedule background rewrite if a child is running, or trigger immediate rewrite. Returns `C_ERR` on file open failure. |
| `stopAppendOnly` | Shut down AOF: flush remaining buffer, fsync, close file descriptor, kill any running rewrite child, reset state. |
| `aofUpdateCurrentSize` | Update `server.aof_current_size` by stat(2)-ing the AOF file. Used after rewrite or restart. |

#### AOF Loading / Replay

| Function | Purpose |
|---|---|
| `loadAppendOnlyFile` | Replay the AOF file. Creates a fake client, reads RESP-formatted commands from the file, looks up the command, and executes `cmd->proc(fakeClient)`. Handles truncated files (if `aof-load-truncated` is enabled, truncates file at the last valid command offset). Temporarily disables AOF during replay to prevent EXEC from writing to the same file. |
| `createFakeClient` | Allocate and initialize a fake client for AOF replay. Sets `replstate = SLAVE_STATE_WAIT_BGSAVE_START` so Redis does not attempt to send replies. |
| `freeFakeClient` | Free all resources associated with the fake client. |
| `freeFakeClientArgv` | Free the argv array of the fake client (decrements refcounts). |

#### AOF Rewrite (Compaction)

| Function | Signature | Purpose |
|---|---|---|
| `rewriteAppendOnlyFile` | `int rewriteAppendOnlyFile(char *filename)` | Generate a compact representation of the current dataset. Iterates all databases, writing SELECT + SET/RPUSH/SADD/ZADD/HMSET commands. Reads diffs from the parent every 10 KB of output. Handles a handshake protocol with the parent to merge final diffs. Atomically renames the temp file to the target. |
| `rewriteAppendOnlyFileBackground` | `int rewriteAppendOnlyFileBackground(void)` | Fork and run the rewrite in a child process. The parent continues accumulating diffs in `server.aof_rewrite_buf_blocks`. Sets up IPC pipes. |
| `rewriteListObject` | Emit RPUSH commands for a list (quicklist encoding). Batches up to `AOF_REWRITE_ITEMS_PER_CMD` items per command. |
| `rewriteSetObject` | Emit SADD commands for a set (intset or hashtable encoding). |
| `rewriteSortedSetObject` | Emit ZADD commands for a sorted set (ziplist or skiplist encoding). Each member gets a score+element pair. |
| `rewriteHashObject` | Emit HMSET commands for a hash (ziplist or hashtable encoding). |
| `rioWriteBulkObject` | Write a Redis object as a bulk string or bulk long long to a `rio` stream. |
| `rioWriteHashIteratorCursor` | Write a single key or value from a hash iterator cursor to the rio stream. |

#### IPC (Parent-Child Communication During Rewrite)

| Function | Purpose |
|---|---|
| `aofCreatePipes` | Create three pipes: (1) parent->child data pipe for diff accumulation, (2) child->parent ACK pipe (child signals "stop sending diffs"), (3) parent->child ACK pipe (parent acknowledges). Installs `aofChildPipeReadable` as the event handler for the child->parent pipe. |
| `aofClosePipes` | Close all six pipe file descriptors and remove event handlers. |
| `aofChildPipeReadable` | Event handler: receives the '!' byte from the child requesting to stop sending diffs. Sets `server.aof_stop_sending_diff = 1` and acknowledges with '!'. |
| `aofReadDiffFromParent` | Read accumulated diffs from the parent pipe into `server.aof_child_diff` (SDS). Used by the child during rewrite. |

#### Completion Handlers

| Function | Purpose |
|---|---|
| `backgroundRewriteDoneHandler` | Called when the rewrite child exits. On success: (1) flushes parent's accumulated diffs to the new AOF file, (2) atomically renames the temp file, (3) switches the AOF fd, (4) fsyncs the new file, (5) asynchronously closes the old AOF fd via background I/O thread. On failure: cleans up. |
| `aofRemoveTempFile` | Remove temp file `temp-rewriteaof-bg-<childpid>.aof`. |

#### Command Handlers

| Function | Purpose |
|---|---|
| `bgrewriteaofCommand` | Handle the BGREWRITEAOF command. Schedules a rewrite if an RDB child is already running; otherwise starts immediately. |
| `saveCommand` | Handle the SAVE command: performs a synchronous RDB save. |
| `bgsaveCommand` | Handle the BGSAVE command. Supports the SCHEDULE option to defer the save when an AOF rewrite is in progress. |

### 2.4 AOF File Format

The AOF file is a sequence of Redis commands in the standard RESP protocol format:

```
*3\r\n              # Array of 3 elements
$3\r\n              # Bulk string of length 3
SET\r\n
$5\r\n
mykey\r\n
$7\r\n
myvalue\r\n
```

For expiry, all EXPIRE/PEXPIRE/SETEX/PSETEX commands are normalized to `PEXPIREAT` (absolute millisecond timestamp) before writing. This ensures:
- **Absolute time**: No ambiguity about "when" the key expires.
- **Millisecond precision**: No loss of precision when rewriting.
- **Deterministic replay**: Replaying the AOF produces the same expiry regardless of wall clock time.

When the database context changes, a SELECT command is emitted:
```
*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n
```

### 2.5 Implementation Notes

#### Write Strategy

- Every write command is appended to `server.aof_buf` (an SDS string) immediately after execution, before the client receives the response. This ensures that acknowledged writes are always in the log.
- `flushAppendOnlyFile` is called just before re-entering the event loop. It performs a single `write()` system call, which is atomic for reasonable buffer sizes on real filesystems.
- The AOF buffer is zeroed (cleared or freed) after each successful flush. Small buffers (< 4000 bytes) are cleared in place (SDS optimization); larger buffers are freed and reallocated to return memory to the allocator.

#### Fsync Policies and Crash Safety

- **always**: fsync after every write. The client does not receive a positive reply until the fsync completes. Data loss is minimal (at most one command). If a write error occurs, the server exits because the contract with the client cannot be fulfilled.
- **everysec**: fsync once per second via a background I/O thread. If a background fsync is still in progress at the next flush, the write may be postponed for up to 2 seconds. If an fsync is taking too long (> 2 seconds), the write proceeds anyway (logged as a delayed fsync).
- **no**: Let the OS handle flushing. Fastest, but the most data can be lost on crash (OS-dependent, typically up to 30 seconds on Linux).
- **no-appendfsync-on-rewrite**: When enabled and a child process (RDB or AOF) is doing I/O, fsync is skipped entirely. This prevents excessive write amplification on systems where both the child and parent are writing to the same filesystem.

#### Write Error Handling

- On partial write (nwritten < expected): the server attempts `ftruncate()` to remove the partial data. If `ftruncate` succeeds, the data is re-queued for a future attempt. If it fails, partial data may remain in the AOF file.
- On full write failure (nwritten == -1): for `always` policy, the server exits. For other policies, the error is recorded (`server.aof_last_write_status = C_ERR`) and future writes are delayed until the error is resolved.

#### Background Rewrite Protocol

The background AOF rewrite uses a parent-child protocol to merge accumulated changes:

1. **Fork**: Parent forks; child begins writing current DB state to a temp file.
2. **Accumulation**: Parent accumulates new commands in both `server.aof_buf` (for the current AOF) and `server.aof_rewrite_buf_blocks` (for the child).
3. **Diff transfer**: Parent sends accumulated diffs to the child via a non-blocking pipe, driven by an AE_WRITABLE event handler.
4. **Child reads diffs periodically**: Every 10 KB of output, the child reads available diffs from the parent pipe into `server.aof_child_diff`.
5. **Handshake**: When the child finishes writing the base DB, it signals the parent with '!' via a pipe. The parent acknowledges with '!'. The child then reads any final diffs.
6. **Merge**: The child appends all accumulated diffs (`server.aof_child_diff`) to the temp file, fsyncs, and exits.
7. **Completion**: The parent flushes the remaining diffs from its buffer to the temp file, atomically renames it, and swaps the AOF file descriptor.
8. **Cleanup**: The old AOF file descriptor is closed asynchronously via the background I/O thread to avoid blocking.

#### AOF Loading / Crash Recovery

- The `loadAppendOnlyFile` function is called at startup if `server.aof_state != AOF_OFF`.
- A fake client is used so that commands go through the normal execution path without sending replies.
- If the AOF file is truncated (e.g., due to a crash during write), and `aof-load-truncated` is enabled, the server truncates the file at the last complete command and continues. Otherwise it refuses to start and suggests using `redis-check-aof --fix`.
- Multiple databases are handled via SELECT commands in the AOF file.

### 2.6 Relationships

| Module | Relationship |
|---|---|
| `server.h` | Extensive use of server state: `server.aof_buf`, `server.aof_fd`, `server.aof_child_pid`, `server.aof_state`, `server.aof_fsync`, `server.aof_rewrite_buf_blocks`, pipe fds, etc. |
| `rio.h / rio.c` | AOF rewrite uses `rio` for buffered writing. |
| `bio.h` | Background fsync and asynchronous file close use the bio (background I/O) threading system. |
| `ae.h` | Event-driven diff transfer during rewrite (file events on pipe fds). |
| `rdb.c` | BGSAVE and BGREWRITEAOF are mutually exclusive (only one child process at a time). The SCHEDULE mechanism coordinates them. |
| `replication` | AOF can be used as a replication backlog alternative if RDB sync is not desirable. |

---

## 3. Endianness Conversion

**Files:** `endianconv.h`, `endianconv.c`

### 3.1 Purpose

Endianconv provides byte-order reversal utilities for cross-platform compatibility of RDB files. While Redis natively stores data in memory using the host's endianness, RDB files are written in a canonical format (network byte order / big-endian for lengths and checksums, little-endian for certain in-memory data structures serialized in bulk).

The core functions perform byte swapping on 16, 32, and 64-bit values. The header provides conditional macros that make these operations no-ops on little-endian hosts (which covers nearly all production deployments), and active on big-endian hosts.

Additional functions handle network byte order conversion for 64-bit values (`htonu64`/`ntohu64`), since standard POSIX `htonl`/`ntohl` only cover 32 bits.

### 3.2 Key Data Structures

No structures. All functions operate on raw byte arrays. The module defines:

#### Conditional Macros (Little-Endian = No-Op)

When `BYTE_ORDER == LITTLE_ENDIAN`:
```c
#define memrev16ifbe(p)     // empty
#define memrev32ifbe(p)     // empty
#define memrev64ifbe(p)     // empty
#define intrev16ifbe(v) (v) // pass-through
#define intrev32ifbe(v) (v) // pass-through
#define intrev64ifbe(v) (v) // pass-through
```

When `BYTE_ORDER == BIG_ENDIAN`:
```c
#define memrev16ifbe(p) memrev16(p)   // active
#define memrev32ifbe(p) memrev32(p)   // active
#define memrev64ifbe(p) memrev64(p)   // active
```

#### 64-bit Network Byte Order

```c
#if (BYTE_ORDER == BIG_ENDIAN)
#define htonu64(v) (v)       // no-op
#define ntohu64(v) (v)       // no-op
#else
#define htonu64(v) intrev64(v)  // swap
#define ntohu64(v) intrev64(v)  // swap
#endif
```

### 3.3 Key API Functions

#### In-Place Byte Reversal (Big-Endian to Little-Endian)

| Function | Purpose |
|---|---|
| `memrev16(void *p)` | Reverse 2 bytes in place (swap x[0] and x[1]). |
| `memrev32(void *p)` | Reverse 4 bytes in place (swap x[0]↔x[3], x[1]↔x[2]). |
| `memrev64(void *p)` | Reverse 8 bytes in place (swap x[0]↔x[7], x[1]↔x[6], x[2]↔x[5], x[3]↔x[4]). |

#### Value Byte Reversal (return new value)

| Function | Purpose |
|---|---|
| `intrev16(uint16_t v)` | Return byte-reversed 16-bit value. |
| `intrev32(uint32_t v)` | Return byte-reversed 32-bit value. |
| `intrev64(uint64_t v)` | Return byte-reversed 64-bit value. |

#### Test Function

| Function | Purpose |
|---|---|
| `endianconvTest` | Diagnostic test (available when `REDIS_TEST` is defined). Prints the result of reversing test data. |

### 3.4 Implementation Notes

- All `memrevN` functions use a simple byte-by-byte swap approach with temporary variables, which is clear and portable.
- The `ifbe` suffix macros ("if big endian") are the primary interface used by other modules. They callers do not need to `#ifdef` themselves -- they just call `memrev64ifbe(&value)` regardless of architecture.
- `htonu64` and `ntohu64` are used for 64-bit values that must be in network byte order, filling the gap left by POSIX which only standardizes `htonl`/`ntohl` for 32 bits.
- In practice, `htonl` used in `rdbSaveLen` (32-bit lengths) and `memrev64ifbe` used on the CRC64 checksum in `rdbSaveRio`/`rdbLoad`.

### 3.5 Relationships

| Module | Relationship |
|---|---|
| `rdb.c` | Primary consumer. Used for checksum byte-swapping (`memrev64ifbe` in `rdbSaveRio` and `rdbLoad`), and 32-bit length network ordering (via `htonl`/`ntohl` in `rdbSaveLen`/`rdbLoadLen`). |
| `config.h` | Defines `BYTE_ORDER` (from system headers) used by the conditional macros. |

---

## 4. LZF Compression

**Files:** `lzf.h`, `lzfP.h`, `lzf_c.c`, `lzf_d.c`

### 4.1 Purpose

LZF (LibLZF) is a very fast, lightweight compression library used by Redis to compress string values stored in RDB files. It is a third-party library by Marc Alexander Lehmann, incorporated into the Redis source tree.

LZF provides:
- **Extremely fast compression and decompression**: Designed to be faster than standard algorithms like zlib, making it suitable for real-time use.
- **Moderate compression ratios**: Typically compresses to 40-60% of original size for text, less for binary data.
- **Architecture-independent compressed output**: Compressed data can be decompressed on any platform.
- **No memory allocation**: Works entirely with caller-provided buffers.

LZF is used exclusively for RDB string compression. It is not used for AOF files (which are human-readable), nor for in-memory data.

### 4.2 Key Data Structures

LZF does not expose any structures. It uses only compile-time configuration constants defined in `lzfP.h`:

#### Hash Table Configuration

```c
#ifndef HLOG
# define HLOG 16           // Hash table size: 1 << 16 = 65536 entries
#endif

#define HSIZE (1 << (HLOG))   // Computed in lzf_c.c
```

#### Algorithm Variants

```c
// Preferred mode: ~15% faster compression with minimal quality loss
#define VERY_FAST 1

// Aggressive speed option: 20%+ faster, 1-10% worse compression
#define ULTRA_FAST 0

// Strict alignment for non-x86 architectures
#define STRICT_ALIGN !(defined(__i386) || defined (__amd64))
```

When `ULTRA_FAST` is enabled, `VERY_FAST` is automatically disabled (it is redundant).

#### Format Constants

```c
#define MAX_LIT  (1 <<  5)    // 32: max literal run length
#define MAX_OFF  (1 << 13)    // 8192: max back-reference offset
#define MAX_REF  ((1 << 8) + (1 << 3))  // 264: max match length
```

#### LZF_STATE (Internal Hash Table)

```c
typedef LZF_HSLOT LZF_STATE[1 << (HLOG)];
// Which resolves to either:
//   unsigned int LZF_STATE[65536]   (64-bit platforms, uses offsets)
//   const u8* LZF_STATE[65536]      (32-bit platforms, uses pointers)
```

#### Helper Types

```c
typedef unsigned char u8;

#if !STRICT_ALIGN
typedef unsigned short u16;   // For unaligned 16-bit memory access on x86
#endif
```

### 4.3 Key API Functions

#### Compression

| Function | Signature | Purpose |
|---|---|---|
| `lzf_compress` | `unsigned int lzf_compress(const void *in_data, unsigned int in_len, void *out_data, unsigned int out_len)` | Compress `in_len` bytes from `in_data` into `out_data` (max `out_len` bytes). Returns number of bytes written (which may be larger than `in_len` -- up to ~104% of original), or 0 on error (output buffer too small). Redis typically calls with `out_len = in_len - 4`. |

#### Decompression

| Function | Signature | Purpose |
|---|---|---|
| `lzf_decompress` | `unsigned int lzf_decompress(const void *in_data, unsigned int in_len, void *out_data, unsigned int out_len)` | Decompress `in_len` bytes from `in_data` into `out_data` (max `out_len` bytes). Returns the number of decompressed bytes (the original length). Returns 0 on error and sets errno: `E2BIG` if output buffer too small, `EINVAL` if compressed data is corrupt. |

### 4.4 Compression Format

The LZF compressed data format is a sequence of opcodes:

```
000LLLLL <L+1 literal bytes>            ; Literal run: L=0..31, copies L+1 bytes
LLLooooo oooooooo                       ; Short back-reference: L=0..6, offset=1..4096, length=L+1
111ooooo LLLLLLLL oooooooo              ; Long back-reference: offset=1..4096, length=L+8 (L=0..255 gives 8..263)
```

Key format notes:
- **Literal runs** (0xxxxxxx): The opcode byte's upper bit is 0. The lower 5 bits specify the literal length minus 1 (L+1 = 1..32). The literal bytes follow immediately.
- **Short back-references** (LLLooooo): The upper 3 bits (LLL) encode the match length minus 1 (L+1 = 1..7). The lower 5 bits are the upper 5 bits of the 13-bit offset. The next byte is the lower 8 bits of the offset.
- **Long back-references** (111ooooo): The upper 3 bits are all 1s, signaling a long match. The lower 5 bits are the upper 5 bits of the offset. The next byte encodes the match length minus 7 (range 0..255 giving 7..262). The third byte is the lower 8 bits of the offset.

### 4.5 Algorithm Details

#### Compression (`lzf_compress`)

1. Initialize the hash table (optionally zeroed via `INIT_HTAB`).
2. Start a literal run (op++ creates room for the run-length byte).
3. For each position in the input:
   a. Compute a rolling hash of 3 consecutive bytes using `FRST`/`NEXT`.
   b. Look up the hash in the hash table to find a potential previous occurrence.
   c. If no match is found (or match < 2 bytes, or offset > `MAX_OFF`, or bytes don't match): emit the current byte as a literal. When `MAX_LIT` (32) literals accumulate, terminate the run.
   d. If a match is found: write the literal run stop byte (at `op[-lit-1]`), then extend the match as far as possible (up to `MAX_REF`, 264 bytes), then emit the back-reference opcode.
4. After emitting a match, update the hash table entries for the matched region. With ULTRA_FAST, only the first 2 positions are updated. With VERY_FAST, the first 3. Without either, all positions are updated.
5. After all input is consumed, finalize any remaining literals.

#### Decompression (`lzf_decompress`)

1. Read one control byte.
2. If ctrl < 32 (upper bit 0): it is a literal run of length `ctrl+1`. Copy that many bytes from input to output. A switch-based fallthrough loop is used for 1-32 byte copies on platforms without `rep movsb`.
3. If ctrl >= 32 (upper bit 1): it is a back-reference. Compute match length from upper 3 bits. If length is 7, read another byte and add for long matches. Compute the reference pointer from the two offset bytes. Copy `len+2` bytes from `ref` to `op`. Handle overlapping regions with byte-at-a-time copying.
4. Continue until input is exhausted.

### 4.6 Implementation Notes

#### Integration with RDB

LZF is called from `rdb.c` via:
- `rdbSaveLzfStringObject`: Attempts compression on strings > 20 bytes. If `lzf_compress` returns 0 or achieves less than 4 bytes of savings, the string is saved verbatim.
- `rdbLoadLzfStringObject`: Decompresses LZF-compressed strings found in RDB files.

#### Performance Characteristics

- Compression speed: ~300-500 MB/s on modern hardware for typical text data.
- Decompression speed: Comparable to `memcpy()` speed; the decompressor includes a switch-case fallthrough for maximal instruction throughput on x86.
- Hash function: A variant of multiplicative hashing designed for the 3-byte rolling window used by LZF.
- The `expect`/`expect_true`/`expect_false` macros use GCC's `__builtin_expect` for branch prediction hints on hot paths.

### 4.7 Relationships

| Module | Relationship |
|---|---|
| `rdb.c` | Sole consumer in Redis. Used to compress/decompress string values during RDB save/load. |
| `lzfP.h` | Internal header defining hash table size, algorithm variants (VERY_FAST, ULTRA_FAST), alignment rules, and the LZF_STATE type. Included by both `lzf_c.c` and `lzf_d.c`. |
| `lzf.h` | Public API header with `lzf_compress` and `lzf_decompress` declarations. This is the only header included by `rdb.c`. |

---

## 5. Cross-Module Interaction Summary

```
                  +------------------+
                  |   Client Write   |
                  +--------+---------+
                           |
              +------------+------------+
              |                         |
     +--------v---------+     +---------v--------+
     | feedAppendOnlyFile|     | Command Execution |
     +--------+---------+     +------------------+
              |
   +----------+----------+
   |                     |
+--v-----------+   +-----v-----+
| AOF Buffer   |   | AOF Rewrite|
| (aof_buf)    |   | Diff Buffer|
+------+-------+   +-----+-----+
       |                  |
+------v-------+   +------v------+
| flushAppend  |   | pipe to     |
| OnlyFile     |   | child proc  |
+------+-------+   +------+------+
       |                  |
+------v-------+          |
| write(fd) +  |          |
| optional fsync|         |
+--------------+          |
                          |
          +---------------+
          |
   +------v-------+
   |rewriteAppend |
   |OnlyFile (raw)|
   +------+-------+
          |
   +------v-------+
   | atomic rename |
   +--------------+


              +--------------------------+
              | SAVE / BGSAVE / SYNC     |
              +-----------+--------------+
                          |
              +-----------v-----------+
              | rdbSaveRio /          |
              | rdbSaveBackground     |
              +-----------+-----------+
                          |
          +---------------+---------------+
          |                               |
+---------v--------+           +----------v----------+
| LZF Compression  |           | Endianness Handling |
| (lzf_compress)   |           | (memrev64ifbe,      |
| String values    |           |  htonl CRC64, etc.) |
+------------------+           +---------------------+
          |                               |
          +---------------+---------------+
                          |
              +-----------v-----------+
              | rio I/O Stream         |
              | (file or socket fdset) |
              +-----------+-----------+
                          |
          +---------------+---------------+
          |                               |
+---------v--------+           +----------v----------+
| Disk File        |           | Replica Socket      |
| (dump.rdb)       |           | (diskless sync)     |
+------------------+           +---------------------+
```

### Key Design Decisions

1. **RDB + AOF duality**: Both can be enabled simultaneously. AOF takes priority for crash recovery (it is more durable). RDB is used for backups and replication sync.
2. **fork() + COW for background operations**: Both BGSAVE and BGREWRITEAOF use `fork()` to avoid blocking the main event loop. Only one child process runs at a time.
3. **Temporary files + atomic rename**: Both RDB saves and AOF rewrites write to a temp file, then atomically rename. This prevents partial/corrupt files from being loaded on restart.
4. **Checksums**: RDB files (version >= 5) include a CRC64 checksum for integrity verification. AOF files do not (commands are validated individually during replay).
5. **Memory data structures are serialized in their native encoding**: Ziplists, intsets, and quicklist nodes are written directly to disk in their in-memory binary format, relying on the endianness conversion layer to handle byte order differences.
