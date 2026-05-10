# Redis 3.x Core Server Architecture

This document provides a detailed architectural reference for the Redis 3.x core server, covering the startup sequence, main event loop, command dispatch pipeline, database layer, object model, memory eviction, expiration, and configuration system. It is based on the source files `server.h`, `server.c`, `db.c`, `object.c`, `config.h`, `config.c`, `notify.c`, and `networking.c`.

---

## 1. Global Data Structures

### 1.1 `redisObject` (robj)

**File:** `server.h` (lines 460-469)

Every value in Redis (strings, lists, sets, sorted sets, hashes) is wrapped in a `redisObject`:

```
typedef struct redisObject {
    unsigned type:4;        // OBJ_STRING(0), OBJ_LIST(1), OBJ_SET(2), OBJ_ZSET(3), OBJ_HASH(4)
    unsigned encoding:4;    // OBJ_ENCODING_RAW(0), INT(1), HT(2), ZIPMAP(3), LINKEDLIST(4),
                            //   ZIPLIST(5), INTSET(6), SKIPLIST(7), EMBSTR(8), QUICKLIST(9)
    unsigned lru:24;        // LRU clock value at last access (wrapping counter, units ~1 sec)
    int refcount;           // Reference count for shared objects and copy-on-write
    void *ptr;              // Pointer to the actual data (sds string, dict, ziplist, etc.)
} robj;
```

Key design points:
- **Bit-packed fields:** `type` (4 bits) and `encoding` (4 bits) share a single byte with LRU (24 bits), fitting the entire object header in 16 bytes (on 64-bit).
- **LRU field:** 24-bit wrapping counter with a resolution of ~1000ms (`LRU_CLOCK_RESOLUTION`). Updated on key access. Used by the LRU-based eviction policies.
- **Refcounting:** Shared objects (integer pool, shared response strings like `+OK\r\n`) have `refcount > 1`. When `refcount` drops to 0, the destructor is called based on `type` and `encoding`.
- **`void *ptr`** points to the inner data structure (e.g., `sds` string, `dict*`, `quicklist*`, `ziplist*`, etc.) depending on encoding.

**Object Types and Encodings:**
| Type       | Common Encodings                                      |
|------------|-------------------------------------------------------|
| STRING     | `RAW` (sds), `INT` (ptr stores long), `EMBSTR` (embedded, <=44 bytes) |
| LIST       | `QUICKLIST` (linked list of ziplists)                 |
| SET        | `HT` (hash table), `INTSET` (sorted int array)        |
| ZSET       | `SKIPLIST` (dict + skiplist), `ZIPLIST`               |
| HASH       | `HT` (hash table), `ZIPLIST`                          |

**Shared Objects:** Pre-allocated globally in `sharedObjectsStruct` (populated in `createSharedObjects()`). Includes:
- Standard replies: `+OK\r\n`, `-ERR\r\n`, `:0\r\n`, `:1\r\n`, `$-1\r\n`, `*-1\r\n`, etc.
- Error messages: `-WRONGTYPE...`, `-ERR no such key`, `-NOAUTH...`, `-OOM...`, etc.
- Integer pool: `shared.integers[0..9999]` for small integer sharing.
- Response headers: `shared.bulkhdr[0..31]`, `shared.mbulkhdr[0..31]`.
- Command-specific: `shared.del`, `shared.rpop`, `shared.lpop`, `shared.lpush`.

### 1.2 `redisDb` (per-DB state)

**File:** `server.h` (lines 504-513)

```
typedef struct redisDb {
    dict *dict;                     // Main keyspace: sds key -> robj value
    dict *expires;                  // Expiry map: sds key -> expire timestamp (long long)
    dict *blocking_keys;           // Keys with clients blocked (BLPOP etc.)
    dict *ready_keys;              // Keys that got pushed to while clients were blocked
    dict *watched_keys;            // Keys watched by MULTI/EXEC CAS
    struct evictionPoolEntry *eviction_pool;  // LRU eviction candidate pool (size 16)
    int id;                        // DB number (0..server.dbnum-1)
    long long avg_ttl;             // Running average TTL in ms (for INFO keyspace stats)
} redisDb;
```

Key design points:
- **`dict` (keyspace):** Uses `dbDictType` -- keys are SDS strings, values are `robj*`. The key's SDS is shared between `dict` and `expires` dicts (both point to the same allocation).
- **`expires`:** Uses `keyptrDictType` -- keys are the same SDS pointers as in `dict` (no duplication), values are `long long` (absolute expiration in milliseconds).
- **`blocking_keys`:** Maps keys to lists of clients blocked on BLPOP/BRPOP for that key. Used to find which blocked clients to unblock when a push occurs.
- **`ready_keys`:** Set of keys that received data (push) while clients were blocked. After each command execution, the server scans `ready_keys` to unblock waiting clients.
- **`watched_keys`:** Maps watched keys to lists of clients watching them. On any modification, `touchWatchedKey()` sets `CLIENT_DIRTY_CAS` on watching clients.
- **`eviction_pool`:** Array of 16 `evictionPoolEntry` structs (each holds `idle` time and `key` name), ordered by idle time ascending. Used by LRU eviction to remember the best eviction candidates across `freeMemoryIfNeeded()` calls.

### 1.3 `client` struct

**File:** `server.h` (lines 565-616)

```
typedef struct client {
    uint64_t id;                   // Unique incremental client ID
    int fd;                        // Client socket fd
    redisDb *db;                   // Currently SELECTed DB
    int dictid;                    // DB id
    robj *name;                    // CLIENT SETNAME value
    sds querybuf;                  // Query input buffer (accumulates read data)
    size_t querybuf_peak;          // Recent peak size
    int argc;                      // Argument count of current command
    robj **argv;                   // Argument vector of current command
    struct redisCommand *cmd, *lastcmd;  // Current and last command
    int reqtype;                   // PROTO_REQ_INLINE or PROTO_REQ_MULTIBULK
    int multibulklen;              // Remaining multibulk args to read
    long bulklen;                  // Length of current bulk argument
    list *reply;                   // Output reply list
    unsigned long long reply_bytes;// Total bytes in reply list
    size_t sentlen;                // Bytes sent of current object
    time_t ctime;                  // Creation time
    time_t lastinteraction;        // Last interaction (for idle timeout)
    time_t obuf_soft_limit_reached_time;
    int flags;                     // CLIENT_* flags bitmask
    int authenticated;             // AUTH passed
    int replstate;                 // Replication state if slave
    multiState mstate;             // MULTI/EXEC queued commands
    int btype;                     // BLOCKED_NONE, BLOCKED_LIST, BLOCKED_WAIT
    blockingState bpop;            // Blocking operation details
    list *watched_keys;            // Keys watched for CAS
    dict *pubsub_channels;         // Subscribed channels
    list *pubsub_patterns;         // Subscribed patterns
    char buf[PROTO_REPLY_CHUNK_BYTES];  // 16k static output buffer
    int bufpos;                    // Write cursor in buf[]
} client;
```

**Client flags** (bitmask): `CLIENT_SLAVE`, `CLIENT_MASTER`, `CLIENT_MONITOR`, `CLIENT_MULTI`, `CLIENT_BLOCKED`, `CLIENT_DIRTY_CAS`, `CLIENT_LUA`, `CLIENT_PUBSUB`, `CLIENT_PENDING_WRITE`, `CLIENT_CLOSE_AFTER_REPLY`, `CLIENT_CLOSE_ASAP`, and many more.

### 1.4 `redisServer` (global server state)

**File:** `server.h` (lines 704-981) -- The single global `server` variable holds all server state.

Major categories of fields:

**General & Process:**
- `pid`, `hz` (cron frequency, default 10), `arch_bits`, `cronloops`, `runid`, `sentinel_mode`
- `configfile`, `executable`, `exec_argv` (for CONFIG REWRITE / RESTART)
- `db` (array of `redisDb`, size = `dbnum`), `dbnum` (default 16)
- `commands` (dict: command name -> `redisCommand*`), `orig_commands` (before renaming)

**Networking:**
- `port`, `tcp_backlog`, `bindaddr[]`, `unixsocket`
- `ipfd[]`, `sofd`, `clients` (linked list of all connected clients)
- `clients_to_close`, `clients_pending_write`
- `maxclients`, `next_client_id`, `protected_mode`

**Event Loop:**
- `el` (aeEventLoop pointer), `lruclock` (current LRU clock)

**Stats:**
- `stat_numcommands`, `stat_numconnections`, `stat_expiredkeys`, `stat_evictedkeys`
- `stat_keyspace_hits/misses`, `stat_peak_memory`, `stat_fork_time/rate`
- `stat_net_input/output_bytes`
- `inst_metric[3]` (instantaneous QPS, input rate, output rate - 16-sample ring buffers)
- `slowlog`, `slowlog_entry_id`, `slowlog_log_slower_than`, `slowlog_max_len`

**Persistence (RDB):**
- `rdb_filename`, `rdb_child_pid`, `rdb_compression`, `rdb_checksum`
- `saveparams[]` (array of save conditions: seconds + changes), `saveparamslen`
- `dirty` (counter of changes since last save), `lastsave`, `lastbgsave_try`
- `stop_writes_on_bgsave_err`

**Persistence (AOF):**
- `aof_state` (OFF/ON/WAIT_REWRITE), `aof_fsync` (NO/ALWAYS/EVERYSEC), `aof_fd`
- `aof_filename`, `aof_buf`, `aof_rewrite_buf_blocks`
- `aof_child_pid`, `aof_rewrite_scheduled`, `aof_rewrite_perc`, `aof_rewrite_min_size`
- `aof_last_write_status`, `aof_last_write_errno`

**Replication (master side):**
- `master_repl_offset`, `slaves` (list of slave clients)
- `repl_backlog`, `repl_backlog_size/idx/off/histlen`, `repl_backlog_time_limit`
- `repl_diskless_sync`, `repl_diskless_sync_delay`

**Replication (slave side):**
- `masterhost`, `masterport`, `masterauth`, `master` (client pointer to master connection)
- `repl_state` (REPL_STATE_NONE through REPL_STATE_CONNECTED), `repl_syncio_timeout`
- `repl_serve_stale_data`, `repl_slave_ro`

**Memory Management:**
- `maxmemory`, `maxmemory_policy` (6 policies), `maxmemory_samples`

**Blocking Operations:**
- `bpop_blocked_clients`, `unblocked_clients` (list), `ready_keys` (list of `readyList`)

**Pub/Sub:**
- `pubsub_channels` (dict: channel -> list of clients), `pubsub_patterns` (list of `pubsubPattern`)
- `notify_keyspace_events` (bitmask of NOTIFY_* flags)

**Lua Scripting:**
- `lua` (lua_State*), `lua_client`, `lua_caller`, `lua_scripts`
- `lua_time_limit`, `lua_timedout`, `lua_kill`
- `lua_write_dirty`, `lua_random_dirty`

**Cluster:**
- `cluster_enabled`, `cluster` (clusterState*)

**Other:**
- `unixtime`, `mstime` (cached time, updated in serverCron)
- `loading` (true while loading RDB/AOF)
- `requirepass`, `pidfile`

### 1.5 `redisCommand` struct

**File:** `server.h` (lines 990-1004)

```
struct redisCommand {
    char *name;                          // Command name (lowercase)
    redisCommandProc *proc;              // Function pointer to command handler
    int arity;                           // Arg count: positive=N, negative=at least abs(N)
    char *sflags;                        // String flags like "wmF" (one char per flag)
    int flags;                           // Integer flags (populated from sflags)
    redisGetKeysProc *getkeys_proc;      // Optional function to extract key args
    int firstkey, lastkey, keystep;      // Indexes of key args in argv
    long long microseconds, calls;       // Cumulative stats (for INFO commandstats)
};
```

**Command flags** (from `sflags`):
| Char | Flag Constant        | Meaning                                            |
|------|---------------------|-----------------------------------------------------|
| `w`  | `CMD_WRITE`         | Modifies the key space                              |
| `r`  | `CMD_READONLY`      | Never modifies the key space                        |
| `m`  | `CMD_DENYOOM`       | Denied when out of memory (may increase usage)      |
| `a`  | `CMD_ADMIN`         | Admin command (SAVE, SHUTDOWN, etc.)                |
| `p`  | `CMD_PUBSUB`        | Pub/Sub related                                    |
| `s`  | `CMD_NOSCRIPT`      | Not allowed in Lua scripts                          |
| `R`  | `CMD_RANDOM`        | Non-deterministic result (SPOP, RANDOMKEY)          |
| `S`  | `CMD_SORT_FOR_SCRIPT`| Sort output in scripts for determinism             |
| `l`  | `CMD_LOADING`       | Allowed while loading RDB/AOF from disk             |
| `t`  | `CMD_STALE`         | Allowed on stale slave (link down)                  |
| `M`  | `CMD_SKIP_MONITOR`  | Don't automatically send to MONITOR clients         |
| `k`  | `CMD_ASKING`        | Implicit ASKING in cluster mode                     |
| `F`  | `CMD_FAST`          | O(1) or O(log N), should never delay                |

The command table is defined as a static array `redisCommandTable[]` in `server.c` (lines 125-302) and loaded into `server.commands` (a dict) by `populateCommandTable()` during initialization. The original command names are also preserved in `server.orig_commands` so that commands renamed via `rename-command` can still be resolved by internal code.

---

## 2. Server Main Loop (startup through aeMain)

### 2.1 Startup Sequence (`main()` in server.c, line 3962)

```
main()
  |
  +-- spt_init()                   // Set process title support
  +-- setlocale(LC_COLLATE, "")    // Collation for ordering
  +-- zmalloc_set_oom_handler()    // Custom OOM handler (panics server)
  +-- srand(time^getpid())         // Seed RNG
  +-- dictSetHashFunctionSeed()    // Seed hash function
  +-- checkForSentinelMode()       // Detect --sentinel flag
  +-- initServerConfig()           // Set all defaults
  |     +-- populateCommandTable() // Load command table into dict
  |     +-- appendServerSaveParams(3 default save policies)
  +-- server.executable = getAbsolutePath(argv[0])
  +-- initSentinelConfig/initSentinel()  // If sentinel mode
  +-- loadServerConfig(filename, options)
  |     +-- loadServerConfigFromString()
  |           +-- Parses each line of redis.conf
  |           +-- Handles ~60+ configuration directives
  +-- daemonize()                  // fork+setsid if background
  +-- initServer()
  |     +-- setupSignalHandlers()  // SIGTERM, SIGINT -> graceful shutdown
  |     |                            SIGSEGV, SIGBUS, SIGFPE, SIGILL -> crash handler
  |     +-- createSharedObjects()  // Pre-allocate shared reply objects
  |     +-- adjustOpenFilesLimit() // Set RLIMIT_NOFILE based on maxclients
  |     +-- aeCreateEventLoop()
  |     +-- zmalloc(sizeof(redisDb) * dbnum) // Allocate DB array
  |     +-- listenToPort()         // Bind TCP sockets, accept handlers
  |     +-- For each DB: create dict, expires, blocking_keys, ready_keys,
  |                      watched_keys, eviction_pool
  |     +-- aeCreateTimeEvent(1, serverCron, ...) // Schedule cron every 1ms
  |     +-- aeCreateFileEvent(ipfd[], acceptTcpHandler) // Accept connections
  |     +-- Open AOF file if enabled
  +-- createPidFile()
  +-- redisAsciiArt()              // Log startup banner
  +-- loadDataFromDisk()           // Load RDB or AOF
  +-- aeSetBeforeSleepProc(el, beforeSleep)  // Register beforeSleep
  +-- aeMain(el)                   // ENTER EVENT LOOP (blocking)
```

### 2.2 Event Loop Architecture

Redis uses its own event library (`ae.c`) that multiplexes file events (sockets) and time events (cron).

```
aeMain(el)
  while (!eventLoop->stop) {
      aeProcessEvents(el, flags)
        |
        +-- 1. Find earliest time event deadline
        +-- 2. Poll (epoll/kqueue/select) for file events up to deadline
        +-- 3. Fire file event callbacks (readQueryFromClient, acceptTcpHandler, etc.)
        +-- 4. Fire expired time event callbacks (serverCron)
        +-- 5. Call beforeSleep(el) BEFORE sleeping / before each poll iteration
  }
```

### 2.3 `beforeSleep()` (server.c, line 1324)

Called before the event loop polls for events (and after processing all ready events):

```
beforeSleep(el)
  |
  +-- clusterBeforeSleep()              // If cluster enabled
  +-- activeExpireCycle(FAST)           // Fast expire cycle (only if needed)
  +-- Send REPLCONF GETACK to slaves    // If get_ack_from_slaves is set
  +-- processClientsWaitingReplicas()   // Unblock WAIT clients
  +-- processUnblockedClients()         // Process freshly unblocked clients
  +-- flushAppendOnlyFile(0)            // Write AOF buffer to disk
  +-- handleClientsWithPendingWrites()  // Flush output buffers to clients
```

This ensures auxiliary work is done every iteration of the event loop, even when no new events arrive.

### 2.4 `serverCron()` (server.c, line 1102)

The core timer callback, invoked approximately `server.hz` (default 10) times per second:

```
serverCron(el, id, clientData)
  |
  +-- watchdogScheduleSignal()       // Software watchdog
  +-- updateCachedTime()             // server.unixtime = time(NULL), server.mstime = mstime()
  +-- [every 100ms] trackInstantaneousMetric()  // Update QPS, net I/O metrics
  +-- server.lruclock = getLRUClock()           // Update LRU clock
  +-- Record peak memory, sample RSS
  +-- If server.shutdown_asap: prepareForShutdown()
  +-- [every 5s] Log DB key counts
  +-- [every 5s] Log client/slave counts
  +-- clientsCron()                  // Client timeout handling, query buffer resizing
  |     +-- clientsCronHandleTimeout()
  |     |     +-- Idle clients: freeClient() if maxidletime exceeded
  |     |     +-- Blocked clients: check bpop.timeout, reply+unblock if expired
  |     +-- clientsCronResizeQueryBuffer()  // Reclaim querybuf free space
  +-- databasesCron()                // Active expiration + hash table maintenance
  |     +-- activeExpireCycle(SLOW)  // Adaptive random-sampling key expiration
  |     +-- tryResizeHashTables()    // Shrink oversized hash tables
  |     +-- incrementallyRehash()    // 1ms of incremental rehashing per DB
  +-- Start scheduled AOF rewrite if possible
  +-- Check for terminated child processes (wait3 WNOHANG):
  |     +-- If rdb_child_pid died -> backgroundSaveDoneHandler()
  |     +-- If aof_child_pid died -> backgroundRewriteDoneHandler()
  +-- If no child running:
  |     +-- Check RDB save conditions (dirty >= changes && time >= seconds)
  |     +-- Check AOF rewrite threshold (percentage growth)
  +-- flushAppendOnlyFile(0)         // AOF fsync scheduling
  +-- freeClientsInAsyncFreeQueue()  // Close deferred client connections
  +-- clientsArePaused()             // Side-effect: clear paused flag if duration elapsed
  +-- [every 1s] replicationCron()   // Master reconnection, timeout detection
  +-- [every 100ms] clusterCron()    // If cluster enabled
  +-- [every 100ms] sentinelTimer()  // If sentinel mode
  +-- migrateCloseTimedoutSockets()
  +-- Check scheduled BGSAVE
  +-- server.cronloops++
  +-- return 1000/server.hz          // Next fire interval in ms
```

The `run_with_period(_ms_)` macro gates periodic sub-tasks within cron so that even if `hz` changes, the effective period of lower-frequency tasks remains stable.

---

## 3. Command Dispatch Flow

### 3.1 Query Reading Pipeline

```
Client connects
  -> acceptTcpHandler/acceptUnixHandler
      -> createClient(fd)
          -> aeCreateFileEvent(fd, AE_READABLE, readQueryFromClient, c)
          -> Add client to server.clients list
```

```
data arrives on socket
  -> readQueryFromClient(fd, c)
      -> read() into c->querybuf (SDS buffer)
      -> update c->lastinteraction, net stats, querybuf_peak
      -> processInputBuffer(c)
```

### 3.2 `processInputBuffer(c)` (networking.c, line 1272)

```
processInputBuffer(c)
  |
  +-- server.current_client = c
  +-- while (something in querybuf):
  |     +-- Stop if: clients paused, client blocked, CLIENT_CLOSE_AFTER_REPLY/ASAP
  |     +-- Detect protocol: first byte '*' => MULTIBULK, else INLINE
  |     +-- processInlineBuffer(c)         // Simple space-separated protocol
  |     |     or
  |     +-- processMultibulkBuffer(c)      // Standard RESP: *<count>\r\n$<len>\r\n<data>\r\n...
  |     +-- If argc==0: resetClient(c)     // Keep-alive, wait for next command
  |     +-- Else: processCommand(c)        // Execute the parsed command
  |           +-- If C_OK: resetClient(c)
  |           +-- If server.current_client == NULL: break (client was freed)
  +-- server.current_client = NULL
```

### 3.3 `processCommand(c)` (server.c, line 2366)

This is the gatekeeper function that validates and dispatches every command:

```
processCommand(c)
  |
  +-- [QUIT] -> addReply + CLIENT_CLOSE_AFTER_REPLY, return C_ERR
  |
  +-- c->cmd = lookupCommand(argv[0]->ptr)   // Case-insensitive dict lookup
  +-- If unknown command: flagTransaction + error reply
  +-- If wrong arity: flagTransaction + error reply
  |
  +-- Auth check: if requirepass && !authenticated && proc != authCommand
  |     -> flagTransaction + NOAUTH error
  |
  +-- Cluster redirection: if cluster_enabled && not master/lua
  |     -> getNodeByQuery() to find responsible node
  |     -> If wrong node: clusterRedirectClient() (MOVED/ASK)
  |
  +-- Memory check: if server.maxmemory > 0
  |     -> freeMemoryIfNeeded()  // Evict keys until below maxmemory
  |     -> If still over limit && command has CMD_DENYOOM:
  |          -> flagTransaction + OOM error
  |
  +-- Persistence error check: if bgsave errored && stop_writes_on_bgsave_err
  |     -> flagTransaction + MISCONF error
  |
  +-- Write check on slave: if masterhost && repl_slave_ro && CMD_WRITE
  |     -> READONLY error
  |
  +-- Insufficient good slaves: if repl_min_slaves_to_write
  |     -> NOREPLICAS error
  |
  +-- Pub/Sub restriction: if CLIENT_PUBSUB, only allow SUBSCRIBE/UNSUBSCRIBE/etc.
  +-- Stale slave: if master link down && !repl_serve_stale_data && !CMD_STALE
  |     -> MASTERDOWN error
  +-- Loading: if server.loading && !CMD_LOADING -> LOADING error
  +-- Lua timeout: if lua_timedout, only allow AUTH/REPLCONF/SHUTDOWN NOSAVE/SCRIPT KILL
  |
  +-- [MULTI context]: queueMultiCommand(c), reply QUEUED
  +-- [Normal]: call(c, CMD_CALL_FULL)
  |     +-- Update c->woff = master_repl_offset
  |     +-- If ready_keys list is non-empty: handleClientsBlockedOnLists()
  |
  +-- return C_OK
```

### 3.4 `call(c, flags)` (server.c, line 2244)

The actual command execution wrapper. Handles monitoring, propagation, slowlog, and stats.

```
call(c, flags)
  |
  +-- Save client_old_flags
  +-- [Monitor]: If monitors list is non-empty, feed command to MONITOR clients
  +-- Clear CLIENT_FORCE_AOF|FORCE_REPL|PREVENT_PROP from client flags
  +-- redisOpArrayInit(&server.also_propagate)  // Reset additional propagation list
  |
  +-- dirty_before = server.dirty
  +-- start = ustime()
  +-- c->cmd->proc(c)                    // *** Execute the command ***
  +-- duration = ustime() - start
  +-- dirty = server.dirty - dirty_before
  |
  +-- [Lua]: If script called a write, propagate force flags to EVAL caller
  +-- [Slowlog]: If CMD_CALL_SLOWLOG && proc != execCommand
  |     +-- latencyAddSampleIfNeeded("command" or "fast-command", duration/1000)
  |     +-- slowlogPushEntryIfNeeded(argv, argc, duration)
  +-- [Stats]: If CMD_CALL_STATS
  |     +-- c->lastcmd->microseconds += duration
  |     +-- c->lastcmd->calls++
  |
  +-- [Propagation]: If CMD_CALL_PROPAGATE && !CLIENT_PREVENT_PROP
  |     +-- Build propagate_flags:
  |     |     +-- If dirty > 0: add PROPAGATE_AOF | PROPAGATE_REPL
  |     |     +-- If CLIENT_FORCE_REPL: add PROPAGATE_REPL
  |     |     +-- If CLIENT_FORCE_AOF: add PROPAGATE_AOF
  |     |     - Remove flags if CLIENT_PREVENT_REPL_PROP or CLIENT_PREVENT_AOF_PROP
  |     +-- If propagate_flags != NONE:
  |           propagate(cmd, dbid, argv, argc, propagate_flags)
  |             +-- If PROPAGATE_AOF: feedAppendOnlyFile()
  |             +-- If PROPAGATE_REPL: replicationFeedSlaves()
  |
  +-- Restore old client flags
  +-- [alsoPropagate]: Process additional commands queued by the command
  |     For each op in server.also_propagate:
  |       propagate(rop->cmd, rop->dbid, rop->argv, rop->argc, target)
  |     redisOpArrayFree(&server.also_propagate)
  +-- server.stat_numcommands++
```

**Propagation control API** (used inside command implementations):
- `forceCommandPropagation(c, flags)` -- Force AOF/replication even if no data changed
- `preventCommandPropagation(c)` -- Suppress both AOF and replication
- `preventCommandAOF(c)` / `preventCommandReplication(c)` -- Suppress one or the other
- `alsoPropagate(cmd, dbid, argv, argc, target)` -- Schedule additional commands to propagate after the current command (used by commands like RENAME, EXPIRE that need to send DEL operations)

---

## 4. Database Layer (db.c)

### 4.1 Key Lookup API

**`lookupKey(db, key, flags)`** -- Low-level dict lookup:
- Finds the entry in `db->dict` using `dictFind(db->dict, key->ptr)`.
- If found and no child process is saving (to avoid CoW), updates `val->lru = LRU_CLOCK()`.
- `LOOKUP_NOTOUCH` flag skips the LRU update.
- Returns `robj*` or NULL.

**`lookupKeyReadWithFlags(db, key, flags)`** -- Read-path lookup:
- Calls `expireIfNeeded(db, key)` first.
- On master: if TTL expired, returns NULL immediately.
- On slave: returns NULL only for `CMD_READONLY` commands (for read-scaling consistency).
- Calls `lookupKey()` and updates `stat_keyspace_hits` / `stat_keyspace_misses`.

**`lookupKeyWrite(db, key)`** -- Write-path lookup:
- Calls `expireIfNeeded()` -- if the key is expired, deletes it and returns NULL.
- Calls `lookupKey(db, key, LOOKUP_NONE)`.

**Convenience wrappers:**
- `lookupKeyRead(db, key)` -- Read lookup with no flags.
- `lookupKeyReadOrReply(c, key, reply)` -- Lookup or send a reply.
- `lookupKeyWriteOrReply(c, key, reply)` -- Write lookup or send a reply.

### 4.2 Key Create/Update/Delete

**`dbAdd(db, key, val)`**:
- Duplicates the key's SDS string (`sdsdup`).
- Adds to `db->dict` via `dictAdd` (aborts if key already exists).
- If the value is a list: `signalListAsReady(db, key)` -- check blocking clients.
- If cluster enabled: `slotToKeyAdd(key)`.

**`dbOverwrite(db, key, val)`**:
- Finds the existing entry in `db->dict` (aborts if not found).
- Calls `dictReplace` to swap the value in-place.
- Does NOT modify the expire time of the key.

**`setKey(db, key, val)`** -- High-level set:
- If key does not exist: `dbAdd()`. If it exists: `dbOverwrite()`.
- Increments `val->refcount`.
- `removeExpire(db, key)` -- SET always resets the TTL (makes key persistent).
- `signalModifiedKey(db, key)` -- trigger WATCH and keyspace notifications.

**`dbDelete(db, key)`**:
- Deletes from `db->expires` dict first (if non-empty). Note: the SDS key is shared, so deleting from expires does not free the key string.
- Deletes from `db->dict`. If successful, returns 1.
- If cluster enabled: `slotToKeyDel(key)`.

**`dbExists(db, key)`**: Checks `dictFind(db->dict, key->ptr) != NULL`.

**`dbRandomKey(db)`**: Loop: `dictGetRandomKey()`, check expire; if expired, continue. Returns a `robj*` or NULL.

**`dbUnshareStringValue(db, key, o)`**:
- Used for destructive operations (SETBIT, APPEND, INCR).
- If the object is shared (refcount > 1) or not RAW-encoded, creates an unshared RAW copy and overwrites the key.

**`emptyDb(callback)`**:
- Iterates all DBs, calls `dictEmpty()` on both `db->dict` and `db->expires`.
- If cluster enabled: `slotToKeyFlush()`.
- Returns total number of keys removed.

### 4.3 Keyspace Change Hooks

**`signalModifiedKey(db, key)`**:
- `touchWatchedKey(db, key)` -- Sets `CLIENT_DIRTY_CAS` on all clients watching this key for MULTI/EXEC.

**`signalFlushedDb(dbid)`**:
- `touchWatchedKeysOnFlush(dbid)` -- Marks all clients watching keys in this DB as dirty CAS.
- If dbid == -1: all DBs flushed.

### 4.4 Keyspace Notification System (notify.c)

**Configuration:** `notify-keyspace-events` string maps chars to `NOTIFY_*` bitmask.

**`notifyKeyspaceEvent(type, event, key, dbid)`** -- Called from commands and internal operations:

Flags check: if `!(server.notify_keyspace_events & type)`, return immediately.

Two notification channel formats:
1. **Keyspace notification:** `__keyspace@<db>__:<key>` publishes `<event>`
   - Example: `__keyspace@0__:mykey` publishes `set`
2. **Key-event notification:** `__keyevent@<db>__:<event>` publishes `<key>`
   - Example: `__keyevent@0__:set` publishes `mykey`

Both are published via `pubsubPublishMessage()`. This means:
- Clients subscribed to `__keyspace@0__:mykey` receive the event name.
- Clients subscribed to `__keyevent@0__:set` receive the key name.

**Notification events emitted by the codebase:**
- `del` -- on DEL command and key expiration
- `set`, `incrby`, `decrby`, `append`, etc. -- per-string operations (via `notifyKeyspaceEvent(NOTIFY_STRING, ...)`)
- `expire` / `expired` -- on EXPIRE and actual key expiration
- `evicted` -- on maxmemory eviction
- `rename_from` / `rename_to` -- on RENAME
- `lpush`, `rpush`, `lpop`, `rpop`, etc. -- per-list operations
- `sadd`, `srem`, etc. -- per-set operations
- `hset`, `hdel`, etc. -- per-hash operations
- `zadd`, `zrem`, etc. -- per-zset operations

### 4.5 FLUSHDB and FLUSHALL

- **FLUSHDB:** Empties current DB's `dict` and `expires`. Calls `signalFlushedDb(db->id)`.
- **FLUSHALL:** Empties all DBs. Saves the dirty counter, calls `rdbSave()` to persist the empty state, restores dirty counter (so the FLUSHALL itself is propagated). Increments `server.dirty`. If a child RDB process is running, it is killed.

### 4.6 Scan Implementation (`scanGenericCommand`)

Implements SCAN, HSCAN, SSCAN, ZSCAN in a single function:

1. **Parse options:** `COUNT <n>`, `MATCH <pattern>`.
2. **Iterate collection:**
   - If the underlying data structure is a hash table: use `dictScan()` (cursor-based, incremental).
   - If it is an intset: dump all elements (cursor = 0, one-shot).
   - If it is a ziplist: iterate all (cursor = 0, one-shot).
3. **Filter elements:** Check pattern match, check key expiration (for SCAN).
4. **Reply:** Return two-element array: `[new_cursor, [elements...]]`.

---

## 5. Key Expiration

### 5.1 Passive Expiration (Lazy)

Every time a key is read via `lookupKeyReadWithFlags()` or written via `lookupKeyWrite()`, `expireIfNeeded(db, key)` is called:

```
expireIfNeeded(db, key)
  |
  +-- when = getExpire(db, key)  // Look up in db->expires dict
  +-- If when < 0: return 0       // No expiry set
  +-- If server.loading: return 0 // Don't expire during RDB/AOF load
  +-- If lua_caller: now = lua_time_start  // Time is frozen for script consistency
  |   else: now = mstime()
  +-- If masterhost != NULL (slave): return now > when  // Don't actually delete, just report
  +-- If now <= when: return 0     // Not expired yet
  +-- server.stat_expiredkeys++
  +-- propagateExpire(db, key)    // Send DEL to slaves and AOF
  +-- notifyKeyspaceEvent(NOTIFY_EXPIRED, "expired", key, db->id)
  +-- return dbDelete(db, key)     // Actually delete
```

**On slaves:** The key is never actually deleted by the slave. Instead, the slave returns 1 (logically expired) so that read-only commands see it as gone, but the actual deletion is driven by the master sending a synthesized DEL command.

**In Lua scripts:** Time is frozen to `server.lua_time_start` to ensure consistent behavior throughout script execution.

### 5.2 Active Expiration (`activeExpireCycle`)

Implemented in `server.c` (line 771). Called in two modes:

**SLOW mode** (from `databasesCron()` during `serverCron()`):
- Uses at most `ACTIVE_EXPIRE_CYCLE_SLOW_TIME_PERC` (25%) of the cron time slice.
- Time limit: `1000000 * 25 / server.hz / 100` microseconds per call.
- Iterates `CRON_DBS_PER_CALL` (16) databases per call, with global static state tracking which DB was last processed.
- For each DB: samples `ACTIVE_EXPIRE_CYCLE_LOOKUPS_PER_LOOP` (20) random keys from the `expires` dict.
- Expired keys are deleted, `server.stat_expiredkeys` incremented, and propagation/notification sent.
- If more than 25% of sampled keys were expired, the loop repeats (adaptive aggression).
- Tracks and updates `db->avg_ttl` as a running average (2% weight per sample).
- Stops early if the time limit is exceeded (sets `timelimit_exit = 1`).

**FAST mode** (from `beforeSleep()`):
- Only runs if the last SLOW cycle hit its time limit (`timelimit_exit == 1`).
- Uses a fixed 1000 microsecond time limit (`ACTIVE_EXPIRE_CYCLE_FAST_DURATION`).
- Does not repeat within 2x the fast cycle duration.

**Key behaviors:**
- Active expiration is disabled when clients are paused (`clientsArePaused()`).
- Slaves do NOT run active expiration (they wait for master-sent DELs).
- If the `expires` dict has fewer than 1% fill and is over the initial size, the DB is skipped (the dict needs resizing first).
- The `avg_ttl` stat uses a simple exponential moving average: `new = (old * 49 + sample) / 50`.

### 5.3 Expire Propagation

`propagateExpire(db, key)`:
- Constructs a 2-element argv: `[shared.del, key]`.
- Feeds into AOF: `feedAppendOnlyFile(server.delCommand, db->id, argv, 2)`.
- Feeds to slaves: `replicationFeedSlaves(server.slaves, db->id, argv, 2)`.

### 5.4 Expire API

- **`setExpire(db, key, when)`**: Sets the expiration timestamp. The expire dict reuses the SDS key pointer from the main dict (no string duplication). Uses `dictSetSignedIntegerVal()`.
- **`getExpire(db, key)`**: Returns -1 (no expire) or the absolute expiration time in milliseconds.
- **`removeExpire(db, key)`**: Removes the expire entry. Called by SET (which resets TTL) and PERSIST.

### 5.5 Expire Commands

`expireGenericCommand(c, basetime, unit)` handles EXPIRE, EXPIREAT, PEXPIRE, PEXPIREAT:
- If the calculated TTL is in the past (on master, not loading): converts to a DEL command (rewrites argv) for immediate deletion and proper propagation.
- Otherwise: calls `setExpire()`.

---

## 6. Memory Eviction (maxmemory)

### 6.1 `freeMemoryIfNeeded()` (server.c, line 3473)

Called from `processCommand()` before executing any command when `server.maxmemory > 0`.

```
freeMemoryIfNeeded()
  |
  +-- If clientsArePaused(): return C_OK    // Don't evict while paused
  |
  +-- mem_used = zmalloc_used_memory()
  +-- Subtract slave output buffer memory from mem_used
  +-- Subtract AOF buffer memory from mem_used
  +-- If mem_used <= maxmemory: return C_OK
  |
  +-- If maxmemory_policy == NO_EVICTION: return C_ERR
  |
  +-- mem_tofree = mem_used - maxmemory
  +-- mem_freed = 0
  |
  +-- while (mem_freed < mem_tofree):
  |     +-- keys_freed = 0
  |     +-- For each DB (j = 0..dbnum-1):
  |     |     +-- Determine the source dict:
  |     |     |     ALLKEYS_LRU / ALLKEYS_RANDOM: db->dict (all keys)
  |     |     |     VOLATILE_LRU / VOLATILE_RANDOM / VOLATILE_TTL: db->expires (expiring only)
  |     |     +-- If dict is empty: continue
  |     |     |
  |     |     +-- [LRU policies]: evictionPoolPopulate() + pool selection
  |     |     |     +-- Sample server.maxmemory_samples (default 5) keys
  |     |     |     +-- For each sample: compute idle time via estimateObjectIdleTime()
  |     |     |     +-- Insert into eviction_pool (size 16) sorted by idle time ascending
  |     |     |     +-- Pick from pool right-to-left (worst idle time = best candidate)
  |     |     |     +-- If key doesn't exist (ghost entry), try next in pool
  |     |     |
  |     |     +-- [RANDOM policies]: dictGetRandomKey()
  |     |     |
  |     |     +-- [VOLATILE_TTL]: Sample N keys, pick the one with smallest TTL value
  |     |     |
  |     |     +-- [Evict the selected key]:
  |     |           +-- propagateExpire(db, keyobj)
  |     |           +-- delta = zmalloc_used_memory() before - after dbDelete()
  |     |           +-- mem_freed += delta
  |     |           +-- server.stat_evictedkeys++
  |     |           +-- notifyKeyspaceEvent(NOTIFY_EVICTED, "evicted", keyobj, db->id)
  |     |           +-- keys_freed++
  |     |           +-- If slaves exist: flushSlavesOutputBuffers()
  |     |
  |     +-- If keys_freed == 0: return C_ERR  // Nothing to free
  |     +-- Loop continues if mem_freed still < mem_tofree
  |
  +-- return C_OK
```

### 6.2 Eviction Pool Algorithm

The `eviction_pool` (per-DB, size 16) is a sorted array of `{idle_time, key_sds}` entries, ascending by idle time. It persists across `freeMemoryIfNeeded()` calls within the same DB, providing an MRU-like eviction quality improvement over pure random sampling.

**`evictionPoolPopulate(sampledict, keydict, pool)`**:
1. Sample `server.maxmemory_samples` keys from `sampledict`.
2. For each sample: compute idle time via `estimateObjectIdleTime(o)`.
3. Insert into the pool maintaining ascending order by idle time. If the pool is full and the new entry is better (higher idle time) than the worst, the worst entry is evicted from the pool.
4. Ghost entries (keys no longer in the DB) are handled during eviction: if `dictFind()` returns NULL, the entry is skipped and the next one in the pool is tried.

### 6.3 LRU Clock and `estimateObjectIdleTime()`

**`getLRUClock()`** (`server.c`, line 898):
- Returns `(mstime() / LRU_CLOCK_RESOLUTION) & LRU_CLOCK_MAX`
- Resolution: 1000ms (1 second). 24-bit counter wraps every ~194 days.

**`LRU_CLOCK()` macro:**
- If `1000/server.hz <= LRU_CLOCK_RESOLUTION` (i.e., cron frequency >= 1/sec), uses `server.lruclock` directly (fast, precomputed).
- Otherwise calls `getLRUClock()`.

**`estimateObjectIdleTime(o)`** (`object.c`, line 680):
- Handles wrapping: `if lruclock >= o->lru: (lruclock - o->lru) * 1000`
- `else: (lruclock + (LRU_CLOCK_MAX - o->lru)) * 1000`
- Returns idle time in milliseconds.

### 6.4 Eviction Policies

| Constant                    | Policy             | Source Dict  | Selection Method            |
|-----------------------------|--------------------|--------------|-----------------------------|
| `MAXMEMORY_VOLATILE_LRU`   | volatile-lru       | `db->expires`| Eviction pool (LRU sampling)|
| `MAXMEMORY_VOLATILE_TTL`   | volatile-ttl       | `db->expires`| Smallest TTL (random sample)|
| `MAXMEMORY_VOLATILE_RANDOM`| volatile-random    | `db->expires`| Random single key           |
| `MAXMEMORY_ALLKEYS_LRU`    | allkeys-lru        | `db->dict`   | Eviction pool (LRU sampling)|
| `MAXMEMORY_ALLKEYS_RANDOM` | allkeys-random     | `db->dict`   | Random single key           |
| `MAXMEMORY_NO_EVICTION`    | noeviction         | N/A          | C_ERR to caller             |

### 6.5 Interaction with Sharing

When `maxmemory` is enabled with an LRU policy, `tryObjectEncoding()` in `object.c` disables shared integer objects (lines 389-397). This is because shared objects don't have a private LRU field -- they would all appear to have the same access time, breaking the LRU algorithm. When `maxmemory` is 0 or the policy is non-LRU, integers 0-9999 are shared.

---

## 7. Object System (object.c)

### 7.1 Object Creation

| Function                           | Type   | Encoding      | Notes                                      |
|------------------------------------|--------|---------------|---------------------------------------------|
| `createRawStringObject(ptr, len)`  | STRING | RAW           | Separate sds allocation                     |
| `createEmbeddedStringObject(ptr,len)`| STRING | EMBSTR        | Object + sds in single allocation, <=44 bytes|
| `createStringObject(ptr, len)`     | STRING | EMBSTR or RAW | Chooses based on len <= 44                  |
| `createStringObjectFromLongLong(v)`| STRING | INT or RAW    | Shared if 0..9999 and no LRU policy         |
| `createQuicklistObject()`          | LIST   | QUICKLIST     | Default list encoding                       |
| `createSetObject()`                | SET    | HT            | Hash table backed set                       |
| `createIntsetObject()`             | SET    | INTSET        | Sorted integer array                        |
| `createHashObject()`               | HASH   | ZIPLIST       | Starts as ziplist, converts to HT when large |
| `createZsetObject()`               | ZSET   | SKIPLIST      | dict + skiplist                             |
| `createZsetZiplistObject()`        | ZSET   | ZIPLIST       | Ziplist for small sorted sets               |

### 7.2 Reference Counting and Deallocation

```
incrRefCount(o)  -> o->refcount++

decrRefCount(o):
  if refcount == 1:
    switch(o->type):
      OBJ_STRING: freeStringObject(o)  -- sdsfree() if RAW encoding
      OBJ_LIST:   freeListObject(o)    -- quicklistRelease() if QUICKLIST
      OBJ_SET:    freeSetObject(o)     -- dictRelease() or zfree()
      OBJ_ZSET:   freeZsetObject(o)    -- dictRelease() + zslFree() + zfree()
      OBJ_HASH:   freeHashObject(o)    -- dictRelease() or zfree()
    zfree(o)  -- free the robj struct itself
  else:
    o->refcount--
```

### 7.3 Object Encoding Optimizations

**`tryObjectEncoding(o)`** -- Attempts to reduce memory for STRING objects:
1. If refcount > 1 (shared): skip (don't modify shared objects).
2. If value fits in a long integer (len <= 20 and `string2l` succeeds):
   - If maxmemory is not LRU-based and value is 0..9999: use shared integer.
   - Otherwise: convert to INT encoding (store value in `ptr` itself).
3. If `len <= 44` and not already EMBSTR: convert to EMBSTR.
4. If RAW with >10% free space in SDS: trim free space.

### 7.4 String Object Value Extraction

Functions to extract numeric values from `robj*` into C types:
- `getLongLongFromObject(o, &target)` / `getLongLongFromObjectOrReply(c, o, &target, msg)`
- `getLongFromObjectOrReply(c, o, &target, msg)`
- `getDoubleFromObject(o, &target)` / `getDoubleFromObjectOrReply(c, o, &target, msg)`
- `getLongDoubleFromObject(o, &target)` / `getLongDoubleFromObjectOrReply(c, o, &target, msg)`

Each handles INT, RAW, and EMBSTR encodings transparently.

### 7.5 Hash Table DictTypes (server.c)

The codebase defines several `dictType` structs for different uses:

| DictType              | Hash Function      | Key Compare            | Key Dtor       | Val Dtor            | Used For                    |
|-----------------------|--------------------|------------------------|----------------|---------------------|-----------------------------|
| `dbDictType`          | `dictSdsHash`     | `dictSdsKeyCompare`    | `dictSdsDestructor` | `dictObjectDestructor` | Main keyspace (`db->dict`)   |
| `keyptrDictType`      | `dictSdsHash`     | `dictSdsKeyCompare`    | NULL           | NULL                | `db->expires` (shared keys)  |
| `setDictType`         | `dictEncObjHash`  | `dictEncObjKeyCompare` | `dictObjectDestructor` | NULL             | SET (HT encoding), `ready_keys` |
| `zsetDictType`        | `dictEncObjHash`  | `dictEncObjKeyCompare` | `dictObjectDestructor` | NULL             | ZSET (HT component)          |
| `hashDictType`        | `dictEncObjHash`  | `dictEncObjKeyCompare` | `dictObjectDestructor` | `dictObjectDestructor` | HASH (HT encoding)       |
| `commandTableDictType`| `dictSdsCaseHash` | `dictSdsKeyCaseCompare`| `dictSdsDestructor` | NULL             | `server.commands`            |
| `keylistDictType`     | `dictObjHash`     | `dictObjKeyCompare`    | `dictObjectDestructor` | `dictListDestructor` | `blocking_keys`, `watched_keys` |

### 7.6 Hash Table Maintenance

**`htNeedsResize(dict)`**: Returns true if `dictSlots > DICT_HT_INITIAL_SIZE` and fill percentage < `HASHTABLE_MIN_FILL` (10%).

**`tryResizeHashTables(dbid)`**: Resizes `db->dict` and `db->expires` if they are under-filled.

**`incrementallyRehash(dbid)`**: Performs 1ms of incremental rehashing. First tries `db->dict`, then `db->expires`. Returns 1 if work was done.

**`updateDictResizePolicy()`**: Enables dict resizing only when no child process is running (to avoid copy-on-write overhead during BGSAVE/AOF rewrite). Disables resizing while a child exists.

---

## 8. Configuration System (config.c)

### 8.1 Configuration File Parsing

**`loadServerConfig(filename, options)`**:
- Reads config file (or stdin if filename is "-").
- Appends command-line options (converted to config syntax).
- Passes the combined string to `loadServerConfigFromString()`.

**`loadServerConfigFromString(config)`**:
- Splits into lines, splits each line into arguments.
- Uses a massive `if/else if` chain matching lowercase directive names.
- Sets `server.*` fields directly.
- On error: prints a fatal error with line number and exits.

**Supported directives** (partial list):
Network: `bind`, `port`, `tcp-backlog`, `timeout`, `tcp-keepalive`, `unixsocket`, `unixsocketperm`, `protected-mode`
General: `daemonize`, `supervised`, `pidfile`, `loglevel`, `logfile`, `syslog-enabled`, `syslog-ident`, `syslog-facility`, `databases`
Persistence: `save`, `dbfilename`, `dir`, `rdbcompression`, `rdbchecksum`, `appendonly`, `appendfilename`, `appendfsync`, `no-appendfsync-on-rewrite`, `auto-aof-rewrite-percentage`, `auto-aof-rewrite-min-size`, `aof-rewrite-incremental-fsync`, `aof-load-truncated`
Memory: `maxmemory`, `maxmemory-policy`, `maxmemory-samples`
Replication: `slaveof`, `masterauth`, `slave-serve-stale-data`, `slave-read-only`, `repl-ping-slave-period`, `repl-timeout`, `repl-disable-tcp-nodelay`, `repl-diskless-sync`, `repl-diskless-sync-delay`, `repl-backlog-size`, `repl-backlog-ttl`, `min-slaves-to-write`, `min-slaves-max-lag`, `slave-priority`, `slave-announce-ip`, `slave-announce-port`
Data structure tuning: `hash-max-ziplist-entries`, `hash-max-ziplist-value`, `list-max-ziplist-size`, `list-compress-depth`, `set-max-intset-entries`, `zset-max-ziplist-entries`, `zset-max-ziplist-value`, `hll-sparse-max-bytes`
Cluster: `cluster-enabled`, `cluster-config-file`, `cluster-node-timeout`, `cluster-migration-barrier`, `cluster-slave-validity-factor`, `cluster-require-full-coverage`
Other: `maxclients`, `hz`, `requirepass`, `rename-command`, `notify-keyspace-events`, `lua-time-limit`, `slowlog-log-slower-than`, `slowlog-max-len`, `latency-monitor-threshold`, `client-output-buffer-limit`, `stop-writes-on-bgsave-error`

**Special handling:**
- `include` directive recursively calls `loadServerConfig()` for another file.
- `rename-command` modifies the `server.commands` dict in-place (deletes old name, adds new name).
- `save` directive: `save ""` clears all save params; `save <seconds> <changes>` appends.
- `client-output-buffer-limit` takes 4 args: `class hard soft seconds`.

### 8.2 CONFIG SET / GET

**`configSetCommand(c)`** -- Runtime configuration changes:
- Uses a clever macro chain (`config_set_bool_field`, `config_set_numerical_field`, `config_set_memory_field`, `config_set_enum_field`, `config_set_special_field`) to minimize boilerplate.
- Each field validates input and updates `server.*` directly.
- Special cases: `appendonly` starts/stops AOF; `maxclients` checks OS FD limits and resizes the event loop; `save` resets and rebuilds save params; `maxmemory` triggers `freeMemoryIfNeeded()` if new limit is lower; `dir` does `chdir()`.

**`configGetCommand(c)`** -- Pattern-based retrieval:
- Returns all matching config values as key-value pairs.
- Supports glob-style pattern matching via `stringmatch()`.

### 8.3 CONFIG REWRITE

**`rewriteConfig(path)`**:
1. Reads the existing config file line-by-line into a `rewriteConfigState`.
2. Builds a map of option names -> list of line numbers.
3. Rewrites each supported option by either replacing existing lines or appending new ones.
4. Options not in the new config but marked as "processed" are blanked.
5. Options not understood by the rewrite system are left untouched.
6. Output is written atomically: write to temp file, rename over the original.

---

## 9. Signal Handling and Shutdown

### 9.1 Signal Setup (`setupSignalHandlers`, server.c line 3791)

- **SIGTERM, SIGINT:** Set `server.shutdown_asap = 1`. The actual shutdown is performed in `serverCron()` (the signal handler only sets the flag). Double SIGINT forces immediate exit (no persistence).
- **SIGSEGV, SIGBUS, SIGFPE, SIGILL:** Registered with `SA_SIGINFO`, handled by `sigsegvHandler()` which logs a full bug report (stack trace, register dump, client info) and forces a core dump.
- **SIGHUP, SIGPIPE:** Explicitly ignored.

### 9.2 Shutdown (`prepareForShutdown`, server.c line 2569)

```
prepareForShutdown(flags)
  |
  +-- ldbKillForkedSessions()       // Kill Lua debugger children
  +-- If rdb_child_pid active:       // Kill background save child
  |     kill(SIGUSR1), rdbRemoveTempFile()
  +-- If AOF enabled:
  |     +-- If aof_child_pid active: kill, unless in WAIT_REWRITE state (refuse shutdown)
  |     +-- flushAppendOnlyFile(1)   // Force flush
  |     +-- aof_fsync(aof_fd)        // Force fsync
  +-- If save conditions exist and (!nosave || save):
  |     rdbSave(rdb_filename)        // Synchronous save
  |     (On error: return C_ERR, do not exit)
  +-- If daemonize || pidfile: unlink(pidfile)
  +-- flushSlavesOutputBuffers()
  +-- closeListeningSockets(1)       // Unlink unix socket
  +-- return C_OK
```

---

## 10. Process/Thread Model and Data Flow

### 10.1 Single-Threaded Event Loop

Redis 3.x is entirely single-threaded in its main process:
- One thread runs the ae event loop (epoll/kqueue/select).
- All command processing is synchronous and sequential within this loop.
- Network I/O is non-blocking.

### 10.2 Background Processes (fork)

Redis forks for two operations:
- **RDB BGSAVE:** Child process calls `rdbSave()`, writes to disk, exits.
- **AOF Rewrite:** Child process calls `rewriteAppendOnlyFile()`, writes to temp file, exits.
- Parent uses `wait3(WNOHANG)` in `serverCron()` to reap children.

To avoid copy-on-write explosion during forking:
- LRU field updates are skipped while a child is running (`rdb_child_pid != -1 || aof_child_pid != -1`).
- Hash table resizing is disabled while a child is running (`dictDisableResize()`).

### 10.3 Bio Threads (background I/O)

Three background threads (in `bio.c`) handle:
- Close file descriptors asynchronously
- AOF fsync
- Lazy free operations (not in 3.x core, but infrastructure exists)

These are worker threads that never touch Redis data structures -- they only perform OS-level I/O.

### 10.4 Data Flow Summary

```
Client Request
  |
  socket read (epoll event)
  -> readQueryFromClient()
  -> processInputBuffer()
     -> processInlineBuffer() / processMultibulkBuffer()  [parse RESP protocol]
     -> processCommand()
        -> freeMemoryIfNeeded()  [evict if over maxmemory]
        -> call(c, CMD_CALL_FULL)
           -> c->cmd->proc(c)                     [execute command handler]
           -> c->cmd->calls++, microseconds update  [stats]
           -> slowlogPushEntryIfNeeded()           [slow log]
           -> propagate()                          [AOF + replication]
              -> feedAppendOnlyFile()
              -> replicationFeedSlaves()
        -> handleClientsBlockedOnLists()  [if ready_keys is non-empty]
  |
  Reply queued in c->reply / c->buf[]
  |
  event loop: handleClientsWithPendingWrites()
  -> writeToClient()
  -> socket write()
```

---

## 11. Key Design Patterns

### 11.1 Shared SDS Keys in db->dict and db->expires

The main keyspace dict and the expires dict share the same SDS string pointer. When a key is deleted from the main dict, its SDS is freed by the main dict's key destructor. The expires dict's key destructor is NULL, so the expire entry removes itself without freeing the shared key string. This saves memory and avoids string copies.

### 11.2 Incremental Rehashing

Redis uses incremental rehashing for its dictionary hash tables. Instead of moving all entries at once, `dictRehash()` does N steps per call. This is called:
- On every write/read operation (transparent, 1 step at a time).
- In `serverCron()` via `incrementallyRehash()` (1ms of work per DB).

This prevents latency spikes from large hash table resizes.

### 11.3 Adaptive Active Expiration

The expiration system adapts its aggressiveness:
- If many sampled keys are expired (>25%), the loop continues.
- Otherwise, it moves on to the next DB.
- If the time limit is exceeded, the SLOW cycle sets `timelimit_exit = 1`.
- The FAST cycle (in `beforeSleep`) picks up the slack when the SLOW cycle ran out of time.
- This gives a "best-effort" guarantee: expired keys will be collected eventually, but CPU usage is bounded.

### 11.4 Command Propagation Architecture

The propagation system uses a flexible API:
- By default: if `server.dirty` increased during command execution, the command is propagated to AOF and slaves.
- `forceCommandPropagation()`: Commands can force propagation even if no data changed (e.g., EXPIRE setting a TTL that expires immediately).
- `preventCommandPropagation()`: Commands can suppress propagation (e.g., FLUSHALL does its own explicit save).
- `alsoPropagate()`: Commands can schedule additional commands (e.g., RENAME creates one propagation event for the source deletion and destination creation, but the actual args cause the command handler to use `alsoPropagate` to send explicit DEL operations to AOF/slaves).

### 11.5 Copy-on-Write Awareness

The codebase is carefully designed to minimize copy-on-write during forking:
- LRU updates are skipped (`LOOKUP_NOTOUCH` equivalent when children exist).
- Dict resizing is disabled (`updateDictResizePolicy()`).
- This keeps parent memory pages unchanged while the child process runs.

---

## 12. Source File Map

| File               | Purpose                                                          |
|--------------------|------------------------------------------------------------------|
| `server.h`         | All data structure definitions, constants, externs, prototypes   |
| `server.c`         | Main(), initServerConfig/initServer, serverCron, processCommand, call(), freeMemoryIfNeeded, shutdown, signal handlers, command table, dictType definitions |
| `db.c`             | Database CRUD (lookupKey, dbAdd, dbDelete, setKey, etc.), expiration (expireIfNeeded, activeExpireCycle), scan (scanGenericCommand), FLUSHDB/FLUSHALL, keyspace notification hooks (signalModifiedKey, signalFlushedDb) |
| `object.c`         | redisObject creation/destruction, refcounting, encoding optimization (tryObjectEncoding), numeric extraction helpers, LRU/idle time estimation |
| `config.c`         | Config file parsing (loadServerConfigFromString), CONFIG SET/GET, CONFIG REWRITE |
| `config.h`         | Platform detection (endianness, epoll/kqueue, atomic ops, sync_file_range, proc title) |
| `networking.c`     | Client creation, query reading/parsing, reply writing, client output buffer management |
| `notify.c`         | Keyspace notification (notifyKeyspaceEvent, flags string conversion) |
