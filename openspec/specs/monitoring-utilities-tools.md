# Redis 3.x Monitoring, Utilities, and Tools -- Architectural Documentation

## Table of Contents

1. [Slow Log (slowlog.h / slowlog.c)](#1-slow-log)
2. [Latency Monitor (latency.h / latency.c)](#2-latency-monitor)
3. [Debug Commands (debug.c)](#3-debug-commands)
4. [String Utility Library (util.h / util.c)](#4-string-utility-library)
5. [SHA1 Hashing (sha1.h / sha1.c)](#5-sha1-hashing)
6. [CRC64 Checksum (crc64.h / crc64.c)](#6-crc64-checksum)
7. [Random Number Generation (rand.h / rand.c)](#7-random-number-generation)
8. [ASCII Sparklines (sparkline.h / sparkline.c)](#8-ascii-sparklines)
9. [Memory Testing (memtest.c)](#9-memory-testing)
10. [Set Process Title (setproctitle.c)](#10-set-process-title)
11. [Release/Build Info (release.c)](#11-releasebuild-info)
12. [Redis CLI Client (redis-cli.c)](#12-redis-cli-client)
13. [Redis Benchmark (redis-benchmark.c)](#13-redis-benchmark)
14. [RDB File Checker (redis-check-rdb.c)](#14-rdb-file-checker)
15. [AOF File Checker (redis-check-aof.c)](#15-aof-file-checker)

---

## 1. Slow Log

### Files
- `slowlog.h` -- Header defining constants and the `slowlogEntry` struct
- `slowlog.c` -- Implementation of the slow query logging system

### 1.1 Purpose

The slow log records the most recent N commands whose execution time exceeded a configurable threshold (in microseconds). Commands are stored in a memory-only circular buffer (not persisted to the Redis log file) and are accessible via the `SLOWLOG` command. This allows operators to diagnose which commands are causing latency without requiring external log aggregation.

### 1.2 Key Data Structures

```c
typedef struct slowlogEntry {
    robj **argv;        /* Array of argument objects (trimmed for size) */
    int argc;           /* Number of arguments (capped at SLOWLOG_ENTRY_MAX_ARGC = 32) */
    long long id;       /* Unique monotonic entry identifier */
    long long duration; /* Execution time in microseconds */
    time_t time;        /* Unix timestamp of execution */
} slowlogEntry;
```

The slow log itself is stored as a Redis linked list (`server.slowlog` is a `list*`), with newer entries inserted at the head.

### 1.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `slowlogInit` | `void slowlogInit(void)` | Initializes the slow log list, sets entry ID to 0, and registers the free method |
| `slowlogCreateEntry` | `slowlogEntry *slowlogCreateEntry(robj **argv, int argc, long long duration)` | Allocates and populates a new slowlog entry; caps argument count to 32, trims long string arguments to 128 chars, and copies (with refcount management) |
| `slowlogFreeEntry` | `void slowlogFreeEntry(void *septr)` | Decrements refcounts of all retained objects and frees the entry (used as list free method) |
| `slowlogPushEntryIfNeeded` | `void slowlogPushEntryIfNeeded(robj **argv, int argc, long long duration)` | Conditionally pushes entry if slowlog is enabled and duration >= threshold; trims oldest entries to respect max length |
| `slowlogReset` | `void slowlogReset(void)` | Removes all entries from the slow log |
| `slowlogCommand` | `void slowlogCommand(client *c)` | Implements the `SLOWLOG GET [count]`, `SLOWLOG RESET`, and `SLOWLOG LEN` subcommands |

### 1.4 Implementation Notes

- **Memory management**: Each entry duplicates the command arguments (with reference counting via `incrRefCount`/`decrRefCount`). To prevent unbounded memory use, arguments are capped at 32 with a `"... (N more arguments)"` placeholder, and string values are truncated at 128 bytes.
- **Circular eviction**: When the list length exceeds `server.slowlog_max_len`, the oldest entry (at the tail) is removed. This implements a fixed-size circular buffer atop a linked list.
- **Disable mechanism**: When `server.slowlog_log_slower_than` is set to -1, the slow log is completely disabled -- no entries are recorded.
- **Configuration**: The two knobs (`slowlog-log-slower-than` and `slowlog-max-len`) are readable and writable via `CONFIG SET/GET`.
- **Reply format**: `SLOWLOG GET` returns each entry as a 4-element array: `[id, timestamp, duration_usec, [arg0, arg1, ...]]`.

### 1.5 Relationships

- Uses `server.slowlog`, `server.slowlog_entry_id`, `server.slowlog_log_slower_than`, and `server.slowlog_max_len` from the global server state.
- Uses the `list` (adlist) data structure for storage.
- Integrated into the command execution pipeline: after every command executes, the duration is checked against the threshold (typically in `call()` in `server.c`).
- Related to the latency monitor: slow log tracks per-command slowness; latency monitor tracks system-level latency events. LATENCY DOCTOR can advise the user to enable/reconfigure the slow log.

---

## 2. Latency Monitor

### Files
- `latency.h` -- Header with structures and macros
- `latency.c` -- Implementation of spike detection, analysis, reporting, and the LATENCY command

### 2.1 Purpose

The latency monitor tracks latency "spikes" (delays exceeding a configurable threshold) for named events such as command execution, fork, AOF writes, and disk I/O. It maintains a rolling history of up to 160 samples per event and provides analysis tools -- the `LATENCY DOCTOR` command gives human-readable diagnostic advice, and `LATENCY GRAPH` renders ASCII sparklines.

### 2.2 Key Data Structures

```c
/* A single latency measurement point */
struct latencySample {
    int32_t time;      /* Unix timestamp (4 bytes, not time_t for size consistency) */
    uint32_t latency;  /* Latency in milliseconds */
};

/* Time series for one event type */
struct latencyTimeSeries {
    int idx;                                    /* Ring buffer write index */
    uint32_t max;                               /* All-time max latency for this event */
    struct latencySample samples[LATENCY_TS_LEN]; /* Circular buffer of 160 samples */
};

/* Computed statistics for an event */
struct latencyStats {
    uint32_t all_time_high;  /* Absolute max since last reset */
    uint32_t avg;            /* Average of current samples */
    uint32_t min;            /* Minimum of current samples */
    uint32_t max;            /* Maximum of current samples */
    uint32_t mad;            /* Mean Absolute Deviation */
    uint32_t samples;        /* Count of non-zero samples */
    time_t period;           /* Seconds since the first recorded sample */
};
```

The time series for all events are stored in a dictionary `server.latency_events`, keyed by event name string.

### 2.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `latencyMonitorInit` | `void latencyMonitorInit(void)` | Creates the latency events dictionary |
| `latencyAddSample` | `void latencyAddSample(char *event, mstime_t latency)` | Adds a sample to the named event's time series; creates the series on demand; deduplicates samples within the same second (keeps the larger value) |
| `THPIsEnabled` | `int THPIsEnabled(void)` | Linux-only: checks `/sys/kernel/mm/transparent_hugepage/enabled` to see if THP is active |
| `analyzeLatencyForEvent` | `void analyzeLatencyForEvent(char *event, struct latencyStats *ls)` | Computes min, max, avg, MAD, and period statistics for a given event |
| `latencyResetEvent` | `int latencyResetEvent(char *event_to_reset)` | Resets one or all events by deleting their dictionary entries |
| `createLatencyReport` | `sds createLatencyReport(void)` | Generates the "LATENCY DOCTOR" report with per-event analysis and actionable advice |
| `latencyCommand` | `void latencyCommand(client *c)` | Implements LATENCY HISTORY, LATENCY GRAPH, LATENCY LATEST, LATENCY DOCTOR, and LATENCY RESET |

### 2.4 Implementation Notes

- **Spike detection via macros**: The header defines `latencyStartMonitor(var)`, `latencyEndMonitor(var)`, and `latencyAddSampleIfNeeded(event, var)` macros that integrate into the event loop and command processing. These macros are zero-cost when `server.latency_monitor_threshold` is 0.
- **Circular buffer**: Each event stores exactly 160 samples in a ring buffer (`samples[LATENCY_TS_LEN]`). The index wraps via `idx = (idx + 1) % LATENCY_TS_LEN`.
- **Same-second deduplication**: If a new sample arrives within the same second as the previous sample, only the larger latency value is kept. This prevents flooding the buffer with many samples from a single incident.
- **MAD (Mean Absolute Deviation)**: Computed in a two-pass algorithm -- first pass accumulates sum and finds min/max/period, second pass computes deviation from the mean. This is a robust measure of variability.
- **LATENCY DOCTOR advice categories**: The report function maintains boolean flags for 17 different pieces of advice covering: VM configuration, slow log, intrinsic scheduler latency, disk contention (AOF/SSD/local disk), THP, large object deletion, mass eviction, fsync policy, and write load. Each advice flag maps to a human-readable paragraph in the HAL 9000-inspired report.
- **Non-event advice**: THP detection is performed outside the per-event loop by checking `AnonHugePages` in `/proc/self/smaps`.
- **Dictionary type**: The latency events dictionary uses `zstrdup` for key allocation and `dictVanillaFree` for cleanup; string comparison is done with `strcmp`.

### 2.5 Relationships

- Depends on the dict implementation for storing per-event time series.
- Sparkline rendering (`sparkline.c`) is used for `LATENCY GRAPH`.
- The latency sampling macros are placed in key code paths: command execution (`call()`), `fork()`, AOF write/fsync, expire cycle, eviction, RDB save, and more.
- Complements the slow log: slow log captures per-command slowness, latency monitor captures system-level delay events.

---

## 3. Debug Commands

### Files
- `debug.c` -- Implements `DEBUG` command, assertion handling, crash reporting, stack trace logging, register dumps, and the software watchdog

### 3.1 Purpose

The `DEBUG` command provides a large set of subcommands for inspecting, testing, and manipulating a running Redis instance. Additionally, `debug.c` contains the crash-handling infrastructure: assertion failures (`serverAssert`), panic handling (`serverPanic`), SIGSEGV signal handling with comprehensive bug reports, and the software watchdog timer.

### 3.2 Key Data Structures

No dedicated public structures. The module uses:
- `SHA1_CTX` (from sha1.h) for dataset digest computation
- `ucontext_t` (system) for crash register dumps
- `server` global state for configuration and statistics

### 3.3 Key API Functions -- Debug Subcommands

The `debugCommand` function dispatches to these subcommands:

| Subcommand | Arguments | Description |
|---|---|---|
| `segfault` | none | Deliberately writes to address -1 to trigger SIGSEGV |
| `restart` | `[delay_ms]` | Graceful restart: saves config, saves DB, restarts with optional delay |
| `crash-and-recovery` | `[delay_ms]` | Hard crash and restart after a delay |
| `oom` | none | Allocates `ULONG_MAX` bytes to trigger OOM |
| `assert` | none | Triggers `serverAssertWithInfo(1==2)` |
| `reload` | none | Saves RDB, flushes DB, reloads RDB from disk |
| `loadaof` | none | Flushes AOF, empties DB, reloads AOF from disk |
| `object` | `<key>` | Shows low-level info: pointer, refcount, encoding, serialized length, LRU, idle time; for quicklist values also shows node count, avg fill, ziplist max, compression status, uncompressed size |
| `sdslen` | `<key>` | Shows SDS string info for key and value: length and available space |
| `populate` | `<count> [prefix]` | Creates `<count>` string keys (key:0, key:1, ...) with values (value:0, value:1, ...) |
| `digest` | none | Computes a SHA1-based order-independent hex digest of all DB content |
| `sleep` | `<seconds>` | Blocks the server via `nanosleep` for the given duration |
| `set-active-expire` | `0\|1` | Disables/enables background key expiration |
| `lua-always-replicate-commands` | `0\|1` | Forces Lua scripts to replicate individual commands rather than the script itself |
| `error` | `<string>` | Returns a Redis protocol error with the given message (useful for client testing) |
| `structsize` | none | Prints `sizeof` for key data structures (robj, dictEntry, sdshdr variants, pointer size) |
| `htstats` | `<dbid>` | Returns hash table statistics (size, used, chain lengths) for the dict and expires tables of a DB |
| `jemalloc info` | none | Outputs jemalloc internal statistics (only if compiled with jemalloc) |
| `jemalloc purge` | none | Forces jemalloc to release dirty pages back to the OS |

### 3.4 Key API Functions -- Digest Computation

| Function | Signature | Description |
|---|---|---|
| `xorDigest` | `void xorDigest(unsigned char *digest, void *ptr, size_t len)` | Computes SHA1 of data and XORs it into the digest (order-independent for sets/hashes/zsets) |
| `mixDigest` | `void mixDigest(unsigned char *digest, void *ptr, size_t len)` | XORs SHA1 into digest, then re-hashes the digest (order-dependent for lists/DB keys) |
| `computeDatasetDigest` | `void computeDatasetDigest(unsigned char *final)` | Iterates all DBs and all data types, using xorDigest for unordered collections and mixDigest for ordered ones; handles all encodings (ziplist, skiplist, intset, quicklist, hashtable, zipmap) |

### 3.5 Key API Functions -- Crash Handling

| Function | Signature | Description |
|---|---|---|
| `_serverAssert` | `void _serverAssert(char *estr, char *file, int line)` | Prints the failed assertion, then triggers SIGSEGV to invoke the crash handler |
| `_serverPanic` | `void _serverPanic(char *msg, char *file, int line)` | Prints a "Guru Meditation" error and triggers SIGSEGV |
| `_serverAssertWithInfo` | `void _serverAssertWithInfo(client *c, robj *o, char *estr, char *file, int line)` | Like `_serverAssert` but first prints client info and object info |
| `bugReportStart` | `void bugReportStart(void)` | Emits the "REDIS BUG REPORT START" header (idempotent, only on first call) |
| `sigsegvHandler` | `void sigsegvHandler(int sig, siginfo_t *info, void *secret)` | The SIGSEGV/SIGBUS handler: logs version, signal, address, failed assertion, stack trace, INFO output, CLIENT LIST, current client, CPU registers, optional memory test, and a hex dump of code around the instruction pointer |
| `logStackTrace` | `void logStackTrace(ucontext_t *uc)` | Uses `backtrace()` and `backtrace_symbols_fd()` to log the call stack |
| `logRegisters` | `void logRegisters(ucontext_t *uc)` | Dumps CPU registers for x86/x86_64 on Linux and macOS |
| `logCurrentClient` | `void logCurrentClient(void)` | Logs the currently-served client's info and its arguments |
| `serverLogHexDump` | `void serverLogHexDump(int level, char *descr, void *value, size_t len)` | Logs a hex dump of memory (64 bytes per line) |
| `dumpX86Calls` | `void dumpX86Calls(void *addr, size_t len)` | Scans x86 code for E8 (CALL) opcodes and resolves symbols via dladdr |
| `memtest_test_linux_anonymous_maps` | `int memtest_test_linux_anonymous_maps(void)` | During crash, performs a non-destructive memory test (preserving content) on anonymous writable memory regions from `/proc/self/maps` |

### 3.6 Key API Functions -- Software Watchdog

| Function | Signature | Description |
|---|---|---|
| `enableWatchdog` | `void enableWatchdog(int period)` | Sets up a `SIGALRM` timer that fires every `period` ms; if a single event loop iteration exceeds this period, the watchdog signal handler dumps the stack trace |
| `disableWatchdog` | `void disableWatchdog(void)` | Stops the `SIGALRM` timer and resets the signal handler to `SIG_IGN` |
| `watchdogSignalHandler` | `void watchdogSignalHandler(int sig, siginfo_t *info, void *secret)` | Logs a warning and dumps the stack trace; the process continues running |

### 3.7 Implementation Notes

- **Digest algorithm**: `DEBUG DIGEST` uses a clever two-primitive approach. `xorDigest` (SHA1 then XOR) is commutative -- the same set of elements produces the same digest regardless of order. This is used for sets, zsets, and hashes. `mixDigest` (SHA1 then XOR then re-hash) is non-commutative -- order matters. This is used for lists and for the overall DB iteration loop, which also mixes in the DB number (via `htonl`) to distinguish different databases. Key expiry is mixed in as the literal string `"!!expire!!"`.
- **Cross-platform crash handling**: The `getMcontextEip` function handles instruction pointer extraction for: macOS < 10.6 (x86_64, i386, PPC), macOS >= 10.6 (x86_64, i386), Linux (i386, x86_64, IA64, ARM). Register dumps similarly handle all these platforms.
- **Memory testing during crash**: On Linux with `/proc/self/maps`, the crash handler will perform a quick, non-destructive memory test using `memtest_preserving_test` on anonymous writable regions. This can detect hardware memory errors that might have caused the crash.
- **Backtrace integration**: The signal handler is designed to be safe for use within signal contexts -- it uses raw `write(2)` syscalls via `openDirectLogFiledes()` rather than buffered I/O.
- **Quicklist DEBUG OBJECT**: The `DEBUG OBJECT` command provides extra detail for quicklist-encoded values: number of nodes, average fill factor per node, ziplist max size setting, whether compression is enabled, and total uncompressed size.

### 3.8 Relationships

- Uses `sha1.h` for digest computation and `crc64.h` for checksums.
- References `bio.h` for killing background threads during crash memory testing.
- The `restartServer()` function is called for DEBUG RESTART and DEBUG CRASH-AND-RECOVER.
- All debugging output uses `serverLog()` and `serverLogRaw()`.
- Crash handler integrates with `memtest_preserving_test()` from `memtest.c`.
- `DOUBLE OBJECT` depends on `rdbSavedObjectLen()` from the RDB subsystem and `estimateObjectIdleTime()` from the object/eviction subsystem.

---

## 4. String/Number Utility Library

### Files
- `util.h` -- Public API declarations
- `util.c` -- Implementation of string and number conversion, pattern matching, path utilities

### 4.1 Purpose

Provides foundational utility functions used throughout Redis: glob-style pattern matching, memory-to-bytes conversion (e.g., "1Gb" to 1073741824), fast integer-to-string and string-to-integer conversion, double-to-string conversion, random hex character generation (for Run ID and Cluster ID), and path resolution/normalization.

### 4.2 Key Data Structures

No custom structures. The module works with C primitives and SDS strings.

### 4.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `stringmatchlen` | `int stringmatchlen(const char *pattern, int patternLen, const char *string, int stringLen, int nocase)` | Glob-style pattern matching with `*`, `?`, `[...]`, `[^...]`, and `\` escape support |
| `stringmatch` | `int stringmatch(const char *pattern, const char *string, int nocase)` | Convenience wrapper that uses `strlen` |
| `memtoll` | `long long memtoll(const char *p, int *err)` | Converts strings like "1Gb", "100M", "10k" to byte counts; supports b, k, kb, m, mb, g, gb; kilo=1000, kibi=1024 |
| `digits10` | `uint32_t digits10(uint64_t v)` | Returns number of decimal digits for an unsigned value using binary-search branching (no division) |
| `sdigits10` | `uint32_t sdigits10(int64_t v)` | Same for signed values (accounts for minus sign and LLONG_MIN edge case) |
| `ll2string` | `int ll2string(char *s, size_t len, long long value)` | Fast integer-to-string using table lookup of digit pairs; based on Facebook's optimization technique |
| `string2ll` | `int string2ll(const char *s, size_t slen, long long *value)` | String to long long with overflow detection; rejects leading zeros (except "0" itself) and non-numeric characters |
| `string2l` | `int string2l(const char *s, size_t slen, long *lval)` | String to long, delegates to `string2ll` with range check |
| `d2string` | `int d2string(char *buf, size_t len, double value)` | Double to string; handles NaN, Inf, signed zero; uses integer fast-path when the double is within exact long long range and has no fractional part; otherwise uses `%.17g` for round-trip precision |
| `getRandomHexChars` | `void getRandomHexChars(char *p, unsigned int len)` | Generates SHA1-based pseudo-random hex characters using `/dev/urandom` seed with a counter in CTR mode; falls back to `gettimeofday` + `getpid` + `rand()` if `/dev/urandom` is unavailable |
| `getAbsolutePath` | `sds getAbsolutePath(char *filename)` | Resolves a filename to an absolute path by joining with CWD and handling `../` prefix normalization |
| `pathIsBaseName` | `int pathIsBaseName(char *path)` | Returns true if the path contains no `/` or `\` characters |

### 4.4 Implementation Notes

- **ll2string performance**: Uses a precomputed 200-byte table of digit pairs (00 through 99). Processes two decimal digits at a time by table lookup, avoiding division/modulo in the main loop. This is significantly faster than `snprintf`.
- **string2ll overflow safety**: Checks for overflow before each multiplication/addition step: `v > ULLONG_MAX / 10` and `v > ULLONG_MAX - digit`. Also checks negative boundary for `LLONG_MIN`.
- **d2string safe casting**: Only uses the integer fast-path when `DBL_MANT_DIG >= 52` and `LLONG_MAX == 0x7fffffffffffffffLL` (i.e., IEEE 754 double and 64-bit long long), and the value is within the exact integer range `[-2^52+1, 2^52]` with no fractional part.
- **getRandomHexChars**: Uses SHA1 in counter mode (hash seed concatenated with incrementing counter). Converts each byte to a single hex character (lower nibble only). For Run IDs this provides non-colliding 40-char hex strings without cryptographic requirements.
- **Pattern matching**: Implements full glob matching including character classes `[...]`, negated classes `[^...]`, and ranges `[a-z]`. Supports case-insensitive matching via `tolower`.

### 4.5 Relationships

- The `stringmatchlen` function is used for `KEYS` (pattern matching), `SCAN` (MATCH option), Pub/Sub channel patterns, and `CONFIG GET` pattern matching.
- `getRandomHexChars` generates the Redis Run ID and Cluster Node IDs.
- `getAbsolutePath` is used when resolving configuration file paths, RDB/AOF file paths, and log file paths.
- `memtoll` is used for parsing configuration directives like `maxmemory`, `client-output-buffer-limit`, etc.

---

## 5. SHA1 Hashing

### Files
- `sha1.h` -- Header with `SHA1_CTX` struct and public API
- `sha1.c` -- Implementation (Steve Reid's public domain code, adapted by Redis)

### 5.1 Purpose

Provides SHA-1 cryptographic hash computation. Used for Lua script caching (script SHA), `DEBUG DIGEST` (dataset fingerprinting), Run ID generation, and general-purpose hashing in the Redis dict implementation.

### 5.2 Key Data Structures

```c
typedef struct {
    uint32_t state[5];       /* Current hash state (A, B, C, D, E) */
    uint32_t count[2];       /* Bit count of input data (64-bit split across 2 x 32-bit) */
    unsigned char buffer[64]; /* Input buffer for incomplete blocks */
} SHA1_CTX;
```

### 5.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `SHA1Init` | `void SHA1Init(SHA1_CTX* context)` | Initializes context with SHA-1 magic constants (0x67452301, etc.) |
| `SHA1Update` | `void SHA1Update(SHA1_CTX* context, const unsigned char* data, uint32_t len)` | Processes input data in 64-byte blocks; buffers partial blocks |
| `SHA1Final` | `void SHA1Final(unsigned char digest[20], SHA1_CTX* context)` | Pads the message, appends length, processes final blocks, outputs 20-byte digest, and zeros the context |
| `SHA1Transform` | `void SHA1Transform(uint32_t state[5], const unsigned char buffer[64])` | Core transform: processes one 512-bit block with 80 rounds (4 rounds of 20 operations) |

### 5.4 Implementation Notes

- **Endian handling**: Uses `blk0()` and `blk()` macros with big-endian byte swapping when `BYTE_ORDER == LITTLE_ENDIAN`. Redis always defines `BYTE_ORDER` via `config.h`.
- **SHA1HANDSOFF**: Defined by default, meaning input data is copied (`memcpy`) before processing rather than cast in place. This preserves `const` correctness.
- **Loop unrolling**: The 80 rounds of SHA-1 are fully unrolled in the code (80 explicit calls to R0-R4 macros). This trades code size for performance.
- **Rounds breakdown**: R0 (rounds 0-19, function f1, constant 0x5A827999), R1 (rounds 20-39, function f1, uses `blk` instead of `blk0`), R2 (rounds 40-59, function f2, constant 0x6ED9EBA1), R3 (rounds 60-79, function f3, constant 0x8F1BBCDC), R4 (rounds 80, function f2, constant 0xCA62C1D6). Note: This implementation deviates from the standard by applying R4 only to rounds 60-79 and not having the standard round 4 (function f4, constant 0xCA62C1D6) -- this is a known variant that is compatible with Redis's use cases.
- **Padding**: The message is padded with a 0x80 byte followed by zeros, then the 64-bit message length in bits, per the SHA-1 specification. The padding code in `SHA1Final` is careful about endian-independent byte ordering.

### 5.5 Relationships

- Used by `debug.c` for `DEBUG DIGEST` (`xorDigest`, `mixDigest`, `computeDatasetDigest`).
- Used by `util.c` for `getRandomHexChars` (Run ID generation).
- Used by the dict implementation (`dict.c`) for the default hash function (`dictGenHashFunction`).
- Used by Lua scripting (`scripting.c`) for `SCRIPT LOAD` / `EVALSHA`.
- Used by Redis Cluster for keyslot computation.

---

## 6. CRC64 Checksum

### Files
- `crc64.h` -- Header declaring `crc64()` function
- `crc64.c` -- Implementation with 256-entry lookup table

### 6.1 Purpose

Provides CRC64 checksum computation using the CRC-64-Jones variant. Used for RDB file integrity verification (checksum at end of RDB), and for computing the `redisBuildId()` -- a numeric identifier that changes whenever the Redis version, git SHA1, or dirty status changes.

### 6.2 Key Data Structures

No custom structures. The implementation uses a static 256-entry `uint64_t` lookup table.

### 6.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `crc64` | `uint64_t crc64(uint64_t crc, const unsigned char *s, uint64_t l)` | Computes CRC64 incrementally; initial CRC is typically 0; processes one byte at a time via table lookup |

### 6.4 Implementation Notes

- **CRC-64-Jones parameters**: Polynomial `0xad93d23594c935a9`, reflected in, reflected out, initial value `0xffffffffffffffff`, final XOR `0x0`. Check value for "123456789" is `0xe9c6d914c4b8d9ca`.
- **Table-driven**: Each byte is processed via `crc64_tab[(uint8_t)crc ^ byte] ^ (crc >> 8)`. The lookup table is statically initialized with 256 precomputed values.
- **Incremental**: The function accepts a running CRC value, allowing the checksum to be built up across multiple buffers.
- **RDB checksums**: When RDB version >= 5 and checksums are enabled, an 8-byte CRC64 value is appended. The checker verifies this with proper endian handling (`memrev64ifbe`).

### 6.5 Relationships

- Used by the RDB subsystem (`rdb.c`) for per-file checksum during save and load.
- Used by `release.c` for `redisBuildId()`.
- Replicated (`memrev64ifbe`) is used during RDB checking.

---

## 7. Random Number Generation

### Files
- `rand.h` -- Header declaring `redisLrand48()` and `redisSrand48(int32_t)`
- `rand.c` -- Implementation of a 48-bit linear congruential generator (drand48 clone)

### 7.1 Purpose

Provides a portable pseudo-random number generator with behavior identical across all platforms. Redis uses this to replace Lua's `math.random()` so that Lua scripts produce identical random sequences on all systems (libc's `rand()` is not required by any standard to implement a specific algorithm).

### 7.2 Key Data Structures

No public structures. Internal state:
```c
static uint32_t x[3] = { X0, X1, X2 };  /* State: 48 bits across 3 x 16-bit words */
static uint32_t a[3] = { A0, A1, A2 };  /* Multiplier */
static uint32_t c = C;                    /* Additive constant */
```

### 7.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `redisLrand48` | `int32_t redisLrand48(void)` | Advances the PRNG state and returns a non-negative 32-bit integer in [0, 2^31-1] |
| `redisSrand48` | `void redisSrand48(int32_t seedval)` | Seeds the PRNG state; uses the low 16 bits as X1 and the high 16 bits as X2 |

### 7.4 Implementation Notes

- **Algorithm**: Linear congruential generator with 48-bit state. The `next()` function computes `x = (a * x + c) mod 2^48` using 16-bit word arithmetic (three 16-bit words). The output is the top 31 bits of the state: `(x[2] << 15) | (x[1] >> 1)`.
- **Constants**: `a = 0x5DEECE66D`, `c = 0xB`, consistent with POSIX `drand48()`.
- **Portability**: By implementing the PRNG inside Redis rather than relying on libc, Lua scripts produce identical random sequences on all operating systems and architectures.
- **Word size**: Uses 16-bit intermediate values (`uint32_t` masked to 16 bits) to avoid overflow issues. Multiplication results are split into LOW and HIGH 16-bit parts.

### 7.5 Relationships

- Used by Lua scripting to provide `math.random()` and `math.randomseed()`.
- Used by `redis-benchmark.c` for random key generation in benchmark mode (via system `random()`, not `redisLrand48`).
- The `REDIS_LRAND48_MAX` constant is `INT32_MAX` (2^31 - 1).

---

## 8. ASCII Sparklines

### Files
- `sparkline.h` -- Header with `sample`, `sequence` structs and rendering API
- `sparkline.c` -- Implementation adapted from antirez/aspark

### 8.1 Purpose

Renders time-series data as ASCII art sparkline graphs (inline word-size charts). Used by the `LATENCY GRAPH` command to display latency history directly in the terminal without requiring external graphing tools.

### 8.2 Key Data Structures

```c
struct sample {
    double value;    /* The numeric value of this sample */
    char *label;     /* Optional label string (e.g., "5s", "2m ago") */
};

struct sequence {
    int length;           /* Number of samples */
    int labels;           /* Count of samples that have labels */
    struct sample *samples; /* Dynamically allocated array */
    double min, max;      /* Range of values */
};
```

Rendering flags:
- `SPARKLINE_FILL` -- Fill the area under the curve (uses `#` characters instead of `-`)
- `SPARKLINE_LOG_SCALE` -- Use logarithmic scale

### 8.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `createSparklineSequence` | `struct sequence *createSparklineSequence(void)` | Allocates and initializes an empty sequence |
| `sparklineSequenceAddSample` | `void sparklineSequenceAddSample(struct sequence *seq, double value, char *label)` | Appends a sample; updates min/max; duplicates the label if provided |
| `freeSparklineSequence` | `void freeSparklineSequence(struct sequence *seq)` | Frees all samples, labels, and the sequence itself |
| `sparklineRender` | `sds sparklineRender(sds output, struct sequence *seq, int columns, int rows, int flags)` | Renders the full sequence, breaking into multiple rows if wider than `columns` |
| `sparklineRenderRange` | `sds sparklineRenderRange(sds output, struct sequence *seq, int rows, int offset, int len, int flags)` | Renders a sub-range of the sequence |

### 8.4 Implementation Notes

- **Multi-row resolution**: Sparklines use multiple display rows to increase vertical resolution. Each sample's value is mapped to `charset_len * rows` steps. The character set `"_-`"` provides 3 intensity levels per row, so with R rows you get 3*R levels of detail.
- **Fill mode**: When `SPARKLINE_FILL` is set, the character set `"_o#"` is used instead, and pixels below the curve are filled with `|`.
- **Label rendering**: Labels are rendered below the graph, one character per row (vertical text). Time-based labels (seconds, minutes, hours, days ago) are generated by the latency module.
- **Log scale**: When enabled, values are transformed via `log(value - min + 1)`, compressing large outliers.
- **Memory model**: The output is built as an SDS string, making it safe to return from Redis commands. The sequence uses `zrealloc` for dynamic growth (one sample at a time, which is acceptable given the small fixed max of 160 samples).
- **Column overflow**: When a sequence is wider than `columns`, `sparklineRender` breaks it into multiple chunks separated by blank lines.

### 8.5 Relationships

- Used exclusively by `latency.c` for the `LATENCY GRAPH` subcommand.
- Rendered at 80 columns wide and 4 rows high with fill enabled for latency graphs.
- SDS strings are used for all output.

---

## 9. Memory Testing

### Files
- `memtest.c` -- Memory testing utility (standalone and API)

### 9.1 Purpose

Implements a thorough memory test to detect faulty RAM. It can be used in two modes:
1. **Standalone**: Run via `redis-server --test-memory <megabytes>` for interactive hardware diagnostics with visual progress display.
2. **API**: Called during crash handling (`memtest_preserving_test` in `debug.c`) to perform a quick non-destructive test of anonymous writable memory regions.

### 9.2 Key Data Structures

No custom structures. Helper macros:
- `MEMTEST_32BIT` / `MEMTEST_64BIT` -- Automatically detected based on `ULONG_MAX`
- `ULONG_ONEZERO` -- `0xAA...` (alternating 1/0 bit pattern, 4 bytes for 32-bit, 8 bytes for 64-bit)
- `ULONG_ZEROONE` -- `0x55...` (alternating 0/1 bit pattern)

### 9.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `memtest` | `void memtest(size_t megabytes, int passes)` | Entry point for standalone mode; allocates memory and runs passes with interactive progress |
| `memtest_test` | `int memtest_test(unsigned long *m, size_t bytes, int passes, int interactive)` | Runs a full test suite: addressing test + random fill + compare x4 + solid fill + compare x4 + checkerboard + compare x4, repeated for `passes` passes |
| `memtest_preserving_test` | `int memtest_preserving_test(unsigned long *m, size_t bytes, int passes)` | Tests memory in small chunks (backed up on stack first, then restored), with cache-trashing between fill and compare phases; used during crash handling |
| `memtest_alloc_and_test` | `void memtest_alloc_and_test(size_t megabytes, int passes)` | malloc wrapper that calls `memtest_test` |
| `memtest_addressing` | `int memtest_addressing(unsigned long *l, size_t bytes, int interactive)` | Fills each word with its own address, then verifies; fastest test for basic addressing faults |
| `memtest_fill_random` | `void memtest_fill_random(unsigned long *l, size_t bytes, int interactive)` | Fills memory with xorshift64* PRNG output, writing in page-strided pattern to defeat caching |
| `memtest_fill_value` | `void memtest_fill_value(unsigned long *l, size_t bytes, unsigned long v1, unsigned long v2, char sym, int interactive)` | Fills memory with alternating values (e.g., 0x00 bytes then 0xFF bytes), page-strided |
| `memtest_compare` | `int memtest_compare(unsigned long *l, size_t bytes, int interactive)` | Compares two halves of the memory region for equality |
| `memtest_compare_times` | `int memtest_compare_times(unsigned long *m, size_t bytes, int pass, int times, int interactive)` | Runs `memtest_compare` multiple times |

### 9.4 Implementation Notes

- **Cache defeat strategy**: Memory fill and compare operations stride by 4096 bytes (one page) at a time, touching every page in the smallest possible time. This minimizes the chance that the OS swaps pages out and maximizes the chance of finding hardware faults.
- **Split-memory compare**: The test region is conceptually split in half. The same fill pattern is written to both halves, then compared. The halves are interleaved word-by-word (offset-based access), not physically split.
- **xorshift64* PRNG**: An embedded PRNG is used instead of `rand()` because the system may be in a state where library calls cannot be trusted. The PRNG uses a local seed and state, with the multiplier `2685821657736338717`.
- **Preserving test**: Tests memory in chunks of `MEMTEST_BACKUP_WORDS` (1024*1024/sizeof(long) words, typically 256K words). Before testing a chunk, its contents are backed up on the stack. After testing, the original contents are restored. Between fill and compare phases, `MEMTEST_DECACHE_SIZE` (8K) of memory at the start and end of the total region is accessed to trash the CPU cache.
- **Interactive progress**: Uses VT100 terminal escape sequences to draw a screen-filling progress bar with dot characters, using `ioctl(TIOCGWINSZ)` to detect terminal dimensions.
- **Test patterns**: Three fill patterns are used per pass:
  1. **Addressing**: Each word = its own address
  2. **Random**: xorshift64* pseudo-random values
  3. **Solid fill**: All 0s vs all 1s, checkerboard (0xAA vs 0x55)

### 9.5 Relationships

- Called from `debug.c` during crash handling (`memtest_test_linux_anonymous_maps`).
- Standalone mode is invoked via `redis-server --test-memory` (handled in `server.c`/`redis.c`).
- Uses only raw I/O (no malloc/free in the key paths, uses stack allocation for backup).

---

## 10. Set Process Title

### Files
- `setproctitle.c` -- Implementation for Linux and Darwin (macOS)

### 10.1 Purpose

Allows the Redis server process to change its title as displayed in `ps`, `top`, and other process-listing tools. This is used to show the current role/mode of the Redis process (e.g., "redis-server *:6379", "redis-sentinel", "redis-check-rdb").

### 10.2 Key Data Structures

```c
static struct {
    const char *arg0;   /* Original argv[0] value (strdup'd) */
    char *base, *end;   /* Start and end of the writable memory region (environ + argv) */
    char *nul;          /* Pointer to the original NUL terminator of argv[0] */
    _Bool reset;        /* Whether the region has been zeroed */
    int error;          /* Last error code */
} SPT;
```

The technique exploits the fact that on Linux and macOS, the `argv` array and the `environ` array are placed in contiguous memory. By treating this contiguous region as a writable buffer and zeroing it before each title change, the process can display arbitrary text up to the end of the region.

### 10.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `spt_init` | `void spt_init(int argc, char *argv[])` | Saves the original argv[0], copies argv and environ to new heap allocations, determines the writable range |
| `setproctitle` | `void setproctitle(const char *fmt, ...)` | Formats a new title string and writes it into the argv/environ memory region; zeroes unused space |

### 10.4 Implementation Notes

- **Memory layout exploit**: The function finds the extent of writable memory by scanning from `argv[0]` through all `argv[]` and `environ[]` entries, finding the last byte. This contiguous region becomes the writable canvas.
- **Preservation of original state**: Before modifying the memory region, `spt_init` copies all `argv` and `environ` strings to new heap allocations and re-points the `environ` global. This ensures `getenv()` and `argv` access continue to work.
- **Title length limit**: `SPT_MAXTITLE` is 255 bytes.
- **Compatibility**: The implementation is guarded by `!HAVE_SETPROCTITLE` (i.e., only used when the OS does not have a native `setproctitle`). On BSD systems with native support, the system's `setproctitle(3)` is used.
- **NUL/continuation marker**: If the new title is shorter than the original `argv[0]`, a `.` character is placed at the old NUL position. If exactly the same length, a space is placed instead. This is a cosmetic nicety for `ps` output.

### 10.5 Relationships

- Called during server startup (`main()` in `redis.c`/`server.c`) to set the initial title.
- Called when entering special modes (e.g., sentinel mode, RDB check mode).
- `redis-cli.c` and `redis-benchmark.c` do NOT use `setproctitle`.

---

## 11. Release/Build Info

### Files
- `release.c` -- Provides version and build identification functions

### 11.1 Purpose

Encapsulates Redis version, git commit SHA1, and build identification into small, easily-recompiled functions. By isolating these in a small `.c` file, only `release.c` needs to be recompiled when the git state changes -- not the entire server.

### 11.2 Key Data Structures

No custom structures. The module relies on macros defined at build time:
- `REDIS_VERSION` (from `version.h`)
- `REDIS_GIT_SHA1` (from `release.h`, generated by build system from `git rev-parse HEAD`)
- `REDIS_GIT_DIRTY` (from `release.h`, indicates uncommitted changes)
- `REDIS_BUILD_ID` (from `version.h`, a build identifier string)

### 11.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `redisGitSHA1` | `char *redisGitSHA1(void)` | Returns the git SHA1 of the build |
| `redisGitDirty` | `char *redisGitDirty(void)` | Returns the git dirty status string |
| `redisBuildId` | `uint64_t redisBuildId(void)` | Computes a CRC64 of the concatenated version + build ID + dirty status + git SHA1 |

### 11.4 Implementation Notes

- **Efficient recompilation**: Because all other files include `release.h` but do not contain the git SHA1 value (only the declaration), only `release.c` is recompiled during incremental builds when git state changes.
- **Build ID**: The `redisBuildId()` is a 64-bit number that serves as a compact fingerprint of the exact build. It appears in the `INFO` output and can be used to verify that a running server matches a specific build.

### 11.5 Relationships

- Used by `redis-cli.c` for `--version` output.
- Used by `server.c` for the `INFO server` command and crash report headers.
- Uses `crc64()` from `crc64.c` for build ID computation.

---

## 12. Redis CLI Client

### Files
- `redis-cli.c` -- 2698-line standalone Redis command-line client

### 12.1 Purpose

The Redis CLI (`redis-cli`) is a comprehensive command-line client for Redis. It supports:
- **Interactive REPL mode** with line editing, history, tab completion, and syntax hints
- **Command-line mode** (send single commands and print result)
- **Lua script debugging** (step-through debugger for EVAL scripts)
- **Latency monitoring** (continuous PING-based latency sampling with min/max/avg)
- **Latency spectrum** (colorized xterm 256-color latency distribution visualization)
- **Slave simulation** (connect as a replica and stream commands from the master)
- **RDB transfer** (fetch RDB file from a remote server via SYNC)
- **Bulk import** (pipe raw Redis protocol from stdin to server)
- **Big keys finder** (scan keyspace and find largest keys by size)
- **Stats mode** (rolling INFO display with keys, mem, clients, commands/sec)
- **SCAN mode** (list all keys matching a pattern)
- **LRU test mode** (simulate cache workload with 80-20 distribution)
- **Intrinsic latency** (measure system scheduling latency without network)
- **Cluster mode** (follow MOVED/ASK redirects automatically)

### 12.2 Key Data Structures

```c
static struct config {
    char *hostip;                              /* Server IP (default "127.0.0.1") */
    int hostport;                              /* Server port (default 6379) */
    char *hostsocket;                          /* Unix socket path (overrides TCP) */
    long repeat;                               /* Command repeat count (-r) */
    long interval;                             /* Interval between repeats in usec (-i) */
    int dbnum;                                 /* Database number (-n) */
    int interactive;                           /* Whether in REPL mode */
    int shutdown;                              /* True if SHUTDOWN was issued */
    int monitor_mode;                          /* MONITOR special mode */
    int pubsub_mode;                           /* Pub/Sub special mode */
    int latency_mode;                          /* --latency */
    int latency_dist_mode;                     /* --latency-dist */
    int latency_history;                       /* --latency-history */
    int lru_test_mode;                         /* --lru-test */
    long long lru_test_sample_size;            /* Keyspace size for LRU test */
    int cluster_mode;                          /* -c (follow redirects) */
    int cluster_reissue_command;               /* Flag to reissue after MOVED */
    int slave_mode;                            /* --slave */
    int pipe_mode;                             /* --pipe */
    int pipe_timeout;                          /* --pipe-timeout */
    int getrdb_mode;                           /* --rdb */
    int stat_mode;                             /* --stat */
    int scan_mode;                             /* --scan */
    int intrinsic_latency_mode;                /* --intrinsic-latency */
    int intrinsic_latency_duration;            /* Duration in seconds */
    char *pattern;                             /* SCAN pattern */
    char *rdb_filename;                        /* RDB output filename */
    int bigkeys;                               /* --bigkeys */
    int stdinarg;                              /* -x (read last arg from stdin) */
    char *auth;                                /* -a password */
    int output;                                /* OUTPUT_STANDARD / OUTPUT_RAW / OUTPUT_CSV */
    sds mb_delim;                              /* Multi-bulk delimiter for raw mode */
    char prompt[128];                          /* Prompt string */
    char *eval;                                /* --eval script file */
    int eval_ldb;                              /* --ldb Lua debugger */
    int eval_ldb_sync;                         /* --ldb-sync-mode */
    int eval_ldb_end;                          /* Flag: debugging session ended */
    int enable_ldb_on_eval;                    /* Auto-enable LDB on next EVAL */
    int last_cmd_type;                         /* Type of last command reply */
} config;
```

```c
/* For latency distribution mode */
struct distsamples {
    long long max;   /* Upper bound of this bucket (usec) */
    long long count; /* Number of samples in this bucket */
    int character;   /* Display character */
};

/* Help entry for tab completion */
typedef struct {
    int type;         /* CLI_HELP_COMMAND or CLI_HELP_GROUP */
    int argc;         /* Number of argument parts */
    sds *argv;        /* Tokenized command name */
    sds full;         /* Full command name */
    struct commandHelp *org; /* Pointer to original help data */
} helpEntry;
```

### 12.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `cliConnect` | `static int cliConnect(int force)` | Connects/reconnects to Redis, sets TCP keepalive, authenticates, selects DB |
| `cliReadReply` | `static int cliReadReply(int output_raw_strings)` | Reads and formats a reply; handles MOVED/ASK redirects in cluster mode |
| `cliSendCommand` | `static int cliSendCommand(int argc, char **argv, int repeat)` | Sends a command with optional repetition; handles help, monitor, pubsub, slave modes |
| `cliFormatReplyTTY` | `static sds cliFormatReplyTTY(redisReply *r, char *prefix)` | Formats replies for human-readable TTY output |
| `cliFormatReplyRaw` | `static sds cliFormatReplyRaw(redisReply *r)` | Formats replies as raw protocol |
| `cliFormatReplyCSV` | `static sds cliFormatReplyCSV(redisReply *r)` | Formats replies as CSV |
| `repl` | `static void repl(void)` | Main REPL loop with linenoise integration, history, hints, completion |
| `issueCommand` | `static int issueCommand(int argc, char **argv)` | Issues a command with auto-reconnect and cluster reissue on redirect |
| `evalMode` | `static int evalMode(int argc, char **argv)` | EVAL/--eval mode with Lua debugger lifecycle management |
| `latencyMode` | `static void latencyMode(void)` | Continuous PING-based latency measurement |
| `latencyDistMode` | `static void latencyDistMode(void)` | Latency distribution with xterm 256-color spectrum |
| `slaveMode` | `static void slaveMode(void)` | Simulates a Redis slave (SYNC + command streaming) |
| `getRDB` | `static void getRDB(void)` | Fetches RDB via SYNC protocol |
| `pipeMode` | `static void pipeMode(void)` | Transfers raw protocol from stdin via non-blocking socket with sentinel ECHO |
| `findBigKeys` | `static void findBigKeys(void)` | SCANs keyspace, determines types and sizes using pipelining, reports largest keys |
| `statMode` | `static void statMode(void)` | Continuously polls INFO and displays rolling statistics |
| `scanMode` | `static void scanMode(void)` | Iterates all keys via SCAN and prints them |
| `LRUTestMode` | `static void LRUTestMode(void)` | Simulates cache workload with power-law key distribution |
| `intrinsicLatencyMode` | `static void intrinsicLatencyMode(void)` | Measures system scheduling latency (no network) |
| `powerLawRand` | `long long powerLawRand(long long min, long long max, double alpha)` | Generates power-law distributed random numbers (alpha=6.2 for 80-20) |
| `bytesToHuman` | `void bytesToHuman(char *s, long long n)` | Converts byte count to human-readable string (B, K, M, G) |
| `cliRefreshPrompt` | `static void cliRefreshPrompt(void)` | Builds the prompt string from host:port[dbnum] |
| `cliInitHelp` | `static void cliInitHelp(void)` | Initializes help entries from `help.h` compiled-in data |
| `cliIntegrateHelp` | `static void cliIntegrateHelp(void)` | Fetches additional commands via the COMMAND command from the server |
| `completionCallback` | `static void completionCallback(const char *buf, linenoiseCompletions *lc)` | Tab-completion callback for linenoise |
| `hintsCallback` | `static char *hintsCallback(const char *buf, int *color, int *bold)` | Syntax hint callback for linenoise |

### 12.4 Implementation Notes

- **Output modes**: Three output formats are supported: standard (human-readable with `(integer)`, `(nil)`, quoted strings), raw (bytes as-is), and CSV. Raw mode is automatically selected when stdout is not a TTY (unless `FAKETTY` env var is set or `--no-raw` is specified).
- **Cluster redirect**: In cluster mode (`-c`), when a MOVED or ASK error is received, redis-cli automatically reconnects to the correct node and reissues the command. This happens transparently up to one level deep.
- **Pipe mode sentinel**: When piping data to the server (`--pipe`), redis-cli tracks a special random ECHO command sent after the data completes. Only when the matching reply is received does it consider the transfer fully complete, avoiding the race condition where data is still being processed.
- **Latency distribution visualization**: Uses xterm 256-color escape codes to render a spectrum. Each latency bucket is represented by a character whose background color intensity is proportional to the bucket's count relative to all samples. The legend shows the meaning of each character (`.` through `?` representing 0.01ms through >1 minute).
- **Completion and hints**: Built-in help system uses static data from `help.h` (generated from Redis command JSON). At startup, `cliIntegrateHelp()` also queries the server's COMMAND command to add any commands not in the static list.
- **Lua debugger integration**: When `--ldb` or `--ldb-sync-mode` is used with `--eval`, the CLI enters the Lua debugger REPL after sending the EVAL. The `sdsCatColorizedLdbReply` function colorizes debugger output (green for `<redis>`, red for `<error>`, yellow for current line, etc.).
- **Reconnection**: In interactive mode, the CLI handles disconnections gracefully -- it attempts to reconnect on the next command rather than exiting. The prompt changes to "not connected>" when disconnected.
- **History file**: Command history is saved to `~/.rediscli_history` (overridable via `REDISCLI_HISTFILE` env var).
- **RC file**: User preferences are loaded from `~/.redisclirc` (overridable via `REDISCLI_RCFILE` env var). Currently supports `:set hints` and `:set nohints`.

### 12.5 Relationships

- Uses `hiredis` (external) for the Redis protocol client.
- Uses `linenoise` (bundled) for readline-like interactive line editing.
- Uses `anet` (Redis networking) for TCP keepalive configuration.
- Uses `ae` (Redis event loop) for non-blocking I/O in pipe mode and other modes.
- Uses `help.h` (generated) for static command help.
- Uses `sds` (from hiredis) for string handling.
- Uses `zmalloc` for memory allocation.
- References `release.c` functions for `--version` output.

---

## 13. Redis Benchmark

### Files
- `redis-benchmark.c` -- 846-line standalone benchmarking tool

### 13.1 Purpose

A benchmarking utility that measures Redis server throughput and latency by running configurable workloads with multiple parallel clients. It supports pipelining, keepalive connections, random key distribution, CSV output, and user-specified custom commands.

### 13.2 Key Data Structures

```c
static struct config {
    aeEventLoop *el;               /* Event loop for non-blocking I/O */
    const char *hostip;            /* Server IP */
    int hostport;                  /* Server port */
    const char *hostsocket;        /* Unix socket */
    int numclients;                /* Total parallel clients (default 50) */
    int liveclients;               /* Currently connected clients */
    int requests;                  /* Total requests to issue (default 100000) */
    int requests_issued;           /* Requests sent so far */
    int requests_finished;         /* Responses received so far */
    int keysize;                   /* Key size (unused, kept for compat) */
    int datasize;                  /* Value size in bytes (default 3) */
    int randomkeys;                /* Whether to randomize keys */
    int randomkeys_keyspacelen;    /* Range for random keys */
    int keepalive;                 /* 1=keepalive, 0=reconnect after each req */
    int pipeline;                  /* Pipeline depth (default 1) */
    int showerrors;                /* Whether to print server errors */
    long long start;               /* Test start time */
    long long totlatency;          /* Total test duration in ms */
    long long *latency;            /* Array of per-request latencies */
    const char *title;             /* Current test name */
    list *clients;                 /* Linked list of client structs */
    int quiet;                     /* Quiet mode (just QPS) */
    int csv;                       /* CSV output mode */
    int loop;                      /* Loop forever (-l) */
    int idlemode;                  /* Idle mode (-I) */
    int dbnum;                     /* Database number */
    sds dbnumstr;                  /* DB number as string */
    char *tests;                   /* Comma-separated test filter */
    char *auth;                    /* AUTH password */
} config;

typedef struct _client {
    redisContext *context;         /* Hiredis connection */
    sds obuf;                      /* Output buffer */
    char **randptr;                /* Pointers to __rand_int__ markers in obuf */
    size_t randlen;                /* Number of random markers */
    size_t randfree;               /* Free slots in randptr array */
    size_t written;                /* Bytes written from obuf */
    long long start;               /* Request start time (usec) */
    long long latency;             /* Request latency (usec), -1 = not yet received */
    int pending;                   /* Pending replies (pipeline depth) */
    int prefix_pending;            /* Pending prefix responses (AUTH/SELECT) */
    int prefixlen;                 /* Byte length of prefix commands in obuf */
} *client;
```

### 13.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `createClient` | `static client createClient(char *cmd, size_t len, client from)` | Creates a new benchmark client: connects via hiredis, builds the output buffer with AUTH/SELECT prefix and N copies of the command for pipelining, and registers with the event loop |
| `freeClient` | `static void freeClient(client c)` | Disconnects, frees resources, removes from client list |
| `freeAllClients` | `static void freeAllClients(void)` | Frees all clients in the list |
| `resetClient` | `static void resetClient(client c)` | Reconfigures a client for reuse (keepalive mode): resets written/pending and re-registers write handler |
| `randomizeClientKey` | `static void randomizeClientKey(client c)` | Replaces `__rand_int__` placeholders in the command buffer with random 12-digit numbers |
| `clientDone` | `static void clientDone(client c)` | Called when a client finishes all its requests; recycles or frees depending on keepalive |
| `readHandler` | `static void readHandler(aeEventLoop *el, int fd, void *privdata, int mask)` | Event loop read callback: parses replies, records latency, handles prefix discarding |
| `writeHandler` | `static void writeHandler(aeEventLoop *el, int fd, void *privdata, int mask)` | Event loop write callback: randomizes keys, writes output buffer in non-blocking chunks |
| `benchmark` | `static void benchmark(char *title, char *cmd, int len)` | Runs a single benchmark test: creates clients, runs the event loop, reports results |
| `showLatencyReport` | `static void showLatencyReport(void)` | Computes and prints latency percentiles and requests/sec |
| `compareLatency` | `static int compareLatency(const void *a, const void *b)` | qsort comparator for latency values |
| `showThroughput` | `int showThroughput(struct aeEventLoop *eventLoop, long long id, void *clientData)` | Periodic timer (250ms): prints live throughput during the benchmark run |
| `parseOptions` | `int parseOptions(int argc, const char **argv)` | Parses all command-line options; returns the index of the first non-option arg |
| `test_is_selected` | `int test_is_selected(char *name)` | Checks if a named test is in the `-t` filter list |

### 13.4 Implementation Notes

- **Pipelining**: When `pipeline > 1`, the command is replicated N times in the output buffer. The client tracks `pending` replies and does not consider itself done until all are received. This enables measuring throughput under high pipeline load.
- **Prefix commands**: AUTH and SELECT are prepended to the output buffer as "prefix" commands. On the first response, these are consumed and the prefix portion of the output buffer is trimmed. This means subsequent reuse of the client (in keepalive mode) does not re-send AUTH/SELECT.
- **Random key support**: The string `__rand_int__` in command arguments is replaced with a random 12-digit number from 0 to `keyspacelen-1`. Marker pointers (`randptr`) are maintained in each client so keys can be randomized before each request without re-parsing the buffer.
- **Latency measurement**: Latency is measured as the time from the first `write()` to the first `read()` of the response. Parsing overhead is excluded (latency is only set once, on the first read event). The `latency` field starts at -1 to distinguish unset from zero.
- **Client throttling**: When creating clients, `createMissingClients` limits the connection rate to prevent overwhelming the server's listen backlog (pauses 50ms every 64 connections).
- **Benchmark suite**: When no custom command is specified, a comprehensive default suite runs: PING (inline and bulk), SET, GET, INCR, LPUSH, RPUSH, LPOP, RPOP, SADD, HSET, SPOP, LRANGE (100/300/500/600), and MSET (10 keys).
- **CSV output**: When `--csv` is used, only `<testname>,<QPS>` lines are printed. The live throughput display is suppressed.
- **Idle mode**: When `-I` is specified, the tool creates N idle connections and waits -- useful for testing the server's ability to handle many idle connections.
- **Memory for latencies**: A `long long` array of size `config.requests` is allocated to store each request's latency, then sorted with `qsort` for percentile reporting.

### 13.5 Relationships

- Uses `hiredis` for Redis protocol client.
- Uses `ae` event loop for non-blocking I/O.
- Uses `adlist` for the client list.
- Uses `sds` (from hiredis) for string handling.
- Uses `zmalloc` for memory allocation.
- Does NOT use Redis server internals (standalone client).

---

## 14. RDB File Checker

### Files
- `redis-check-rdb.c` -- 345-line standalone RDB validation tool

### 14.1 Purpose

Validates an RDB file for corruption. It reads through the entire RDB file, parsing each opcode, verifying types, loading keys and values (without storing them in the dataset), and validating the checksum. It can also detect already-expired keys and report them, and provides detailed diagnostics when corruption is found.

### 14.2 Key Data Structures

```c
struct {
    rio *rio;                 /* RDB I/O abstraction */
    robj *key;                /* Currently-read key */
    int key_type;             /* Current key type (RDB type number), or -1 */
    unsigned long keys;       /* Total keys processed */
    unsigned long expires;    /* Keys with expiration set */
    unsigned long already_expired; /* Expired keys found */
    int doing;                /* Current parsing state (one of RDB_CHECK_DOING_*) */
    int error_set;            /* Whether rdbstate.error has been populated */
    char error[1024];         /* Detailed error message buffer */
} rdbstate;
```

State machine constants:
- `RDB_CHECK_DOING_START`, `RDB_CHECK_DOING_READ_TYPE`, `RDB_CHECK_DOING_READ_EXPIRE`, `RDB_CHECK_DOING_READ_KEY`, `RDB_CHECK_DOING_READ_OBJECT_VALUE`, `RDB_CHECK_DOING_CHECK_SUM`, `RDB_CHECK_DOING_READ_LEN`, `RDB_CHECK_DOING_READ_AUX`

### 14.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `redis_check_rdb` | `int redis_check_rdb(char *rdbfilename)` | Main checking function: opens file, validates magic string and version, iterates through all opcodes, validates checksum |
| `redis_check_rdb_main` | `int redis_check_rdb_main(int argc, char **argv)` | Entry point: called from `main()` when the binary is named `redis-check-rdb` |
| `rdbCheckError` | `void rdbCheckError(const char *fmt, ...)` | Reports a fatal error with offset and current state information |
| `rdbCheckInfo` | `void rdbCheckInfo(const char *fmt, ...)` | Reports informational messages with offset |
| `rdbCheckSetError` | `void rdbCheckSetError(const char *fmt, ...)` | Sets the deferred error message (used by rdb.c loading internals) |
| `rdbCheckHandleCrash` | `void rdbCheckHandleCrash(int sig, siginfo_t *info, void *secret)` | Signal handler for SIGSEGV/SIGBUS/SIGFPE/SIGILL -- reports the crash and exits |
| `rdbCheckSetupSignals` | `void rdbCheckSetupSignals(void)` | Installs crash signal handlers |
| `rdbShowGenericInfo` | `void rdbShowGenericInfo(void)` | Prints summary: keys read, expires count, already expired count |

### 14.4 Implementation Notes

- **RDB opcodes handled**: The checker parses all standard RDB v1-v7 opcodes:
  - `RDB_OPCODE_EXPIRETIME` (second precision)
  - `RDB_OPCODE_EXPIRETIME_MS` (millisecond precision, v3+)
  - `RDB_OPCODE_EOF`
  - `RDB_OPCODE_SELECTDB`
  - `RDB_OPCODE_RESIZEDB` (v5+)
  - `RDB_OPCODE_AUX` (v5+, generic key-value metadata)
  - All object type opcodes (string, list, set, zset, hash, module, and all encoding variants)
- **Expiry detection**: Keys that are already expired at check time are counted separately but do not cause errors -- this is normal for an RDB file that has aged.
- **Checksum verification**: For RDB version >= 5 with checksums enabled, the trailing 8-byte CRC64 is verified. If the CRC in the file is 0, checksums were disabled at save time and verification is skipped.
- **Error context**: On error, the checker reports the byte offset in the file, the current parsing state (read-type, read-key, etc.), the key being read, and the object type.
- **Signal safety**: Crash signals are trapped so that even if the checker crashes (e.g., due to a wildly corrupt file causing a bad memory access), a diagnostic message is printed showing the RDB offset and current state before exiting.
- **Shared objects**: `createSharedObjects()` is called before parsing because object loading functions may reference shared object constants (e.g., `shared.ok`, `shared.nokeyerr`).
- **RDB loading internals**: The checker sets the global `rdbCheckMode = 1`, which causes `rdb.c`'s loading functions to call back into `rdbCheckSetError` on errors rather than using `serverLog`.

### 14.5 Relationships

- Calls RDB loading functions from `rdb.c`: `rdbLoadType`, `rdbLoadTime`, `rdbLoadLen`, `rdbLoadStringObject`, `rdbLoadObject`, `rdbLoadMillisecondTime`, `rdbLoadProgressCallback`.
- Uses `rio` (Redis I/O abstraction) with `rioInitWithFile`.
- Uses `startLoading`/`endLoading` (from `rdb.c`) for progress tracking.
- References `server.rdb_checksum`, `server.masterhost` for configuration.
- The `rdbtype` enum and `rdb_type_string` arrays provide human-readable type names.

---

## 15. AOF File Checker

### Files
- `redis-check-aof.c` -- 218-line standalone AOF validation and repair tool

### 15.1 Purpose

Validates AOF (Append-Only File) for correct Redis protocol formatting. It parses the file command-by-command, tracking MULTI/EXEC transaction boundaries, and reports the byte offset of the first error. When invoked with `--fix`, it truncates the file at the last valid command, removing any trailing corruption.

### 15.2 Key Data Structures

No custom data structures. The tool uses:
```c
static char error[1024];  /* Error message buffer */
static off_t epos;        /* Current byte position in the file (for error reporting) */
```

### 15.3 Key API Functions

| Function | Signature | Description |
|---|---|---|
| `consumeNewline` | `int consumeNewline(char *buf)` | Verifies a `\r\n` sequence follows the current position |
| `readLong` | `int readLong(FILE *fp, char prefix, long *target)` | Reads a Redis integer (prefixed with `*` or `$`) |
| `readBytes` | `int readBytes(FILE *fp, char *target, long length)` | Reads an exact number of bytes from the file |
| `readString` | `int readString(FILE *fp, char** target)` | Reads a Redis bulk string (`$<len>\r\n<data>\r\n`) |
| `readArgc` | `int readArgc(FILE *fp, long *target)` | Reads the array length (`*<count>\r\n`) |
| `process` | `off_t process(FILE *fp)` | Main parsing loop: reads commands one at a time, tracks MULTI/EXEC nesting, returns the byte offset of the first error or the end of file |
| `main` | `int main(int argc, char **argv)` | Entry point: opens file, calls `process`, reports results, optionally truncates with `--fix` |

### 15.4 Implementation Notes

- **Protocol-aware parsing**: The checker reads the AOF in Redis protocol format: arrays (`*<N>\r\n`), bulk strings (`$<len>\r\n<data>\r\n`). It validates the protocol framing at each step.
- **Transaction tracking**: The parser maintains a `multi` counter. It increments on `MULTI` and decrements on `EXEC`. An unexpected `MULTI` or `EXEC` (e.g., `MULTI` inside `MULTI`, or `EXEC` without `MULTI`) is treated as an error. If EOF is reached while still inside a transaction, that is also an error.
- **Error reporting**: Errors include the file offset where the problem was detected. The `ERROR` macro records the position and formatted message into the static `error` buffer.
- **Fix mode**: When `--fix` is specified and corruption is found, the tool asks for confirmation and then truncates the file at the last valid byte position using `ftruncate()`. This is a safe repair because AOF is append-only -- everything before the corruption point is valid.
- **Memory management**: Allocated strings (`strdup`, `malloc` for read strings) are freed immediately after use. The `--fix` confirmation prompt reads from stdin.
- **File statistics**: After processing, the tool reports: total file size, bytes up to the last valid command, and the difference (which represents corrupted trailing data).

### 15.5 Relationships

- Standalone tool; does not use Redis server internals.
- Uses `redis_fstat` from the platform compatibility layer.
- Used operationally to repair AOF files that have been truncated or corrupted (e.g., after a crash with an incomplete write).

---

## Cross-Module Relationships Summary

```
slowlog.c ──► list (adlist), server state
latency.c ──► dict, sparkline.c, server state
debug.c ────► sha1.c, crc64.c, memtest.c, bio.c, rdb.c
util.c ─────► sha1.c, sds
sha1.c ─────► (standalone, used by debug.c, util.c, dict.c, scripting.c, cluster.c)
crc64.c ────► (standalone, used by rdb.c, release.c)
rand.c ─────► (standalone, used by scripting/lua)
sparkline.c ─► sds, zmalloc (used by latency.c)
memtest.c ──► (standalone + used by debug.c)
setproctitle.c ─ (used by server startup)
release.c ──► crc64.c
redis-cli.c ─► hiredis, linenoise, anet, ae, sds, zmalloc, help.h, release.c
redis-benchmark.c ─ hiredis, ae, adlist, sds, zmalloc
redis-check-rdb.c ─ rdb.c (rdbLoadType, rdbLoadTime, etc.), rio
redis-check-aof.c ─ (standalone, only depends on config.h/fmacros.h)
```
