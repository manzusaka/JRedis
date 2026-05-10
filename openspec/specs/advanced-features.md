# Redis 3.x Advanced Features -- Architectural Documentation

This document provides a detailed architectural reference for the advanced
feature modules in Redis 3.x. Each section covers purpose, key data structures,
API functions, implementation notes, and inter-module relationships.

---

## 1. Pub/Sub (`pubsub.c`)

### 1.1 Purpose

Implements Redis's publish/subscribe messaging system. Clients can subscribe to
named channels for direct message delivery, or subscribe to glob-style patterns
(PSUBSCRIBE) to receive messages published to any channel matching the pattern.
This enables real-time notifications and decoupled communication between
clients within a Redis instance.

### 1.2 Key Data Structures

**`pubsubPattern`** (defined in `server.h:983`)

```c
typedef struct pubsubPattern {
    client *client;   /* The subscribing client */
    robj *pattern;    /* The glob-style pattern (e.g. "news.*") */
} pubsubPattern;
```

**Client-side subscription fields** (in `struct client`, `server.h:609-610`)

| Field | Type | Description |
|-------|------|-------------|
| `pubsub_channels` | `dict *` | Dictionary mapping channel names (strings) the client is subscribed to. Keys are channel names, values are unused (NULL). |
| `pubsub_patterns` | `list *` | List of `robj*` pattern strings the client subscribed to via PSUBSCRIBE. |

**Server-side subscription state** (in `struct redisServer`, `server.h:939-940`)

| Field | Type | Description |
|-------|------|-------------|
| `pubsub_channels` | `dict *` | Global dictionary mapping channel names (robj) to `list *` of subscribed clients. |
| `pubsub_patterns` | `list *` | Global list of `pubsubPattern` structs. Every pattern subscription from every client lives here. |

**Client flag**

- `CLIENT_PUBSUB` (bit 18): Set when a client is in Pub/Sub mode. While set, the client cannot issue regular commands (except SUBSCRIBE/UNSUBSCRIBE/PING/QUIT).

### 1.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `pubsubSubscribeChannel` | `int pubsubSubscribeChannel(client *c, robj *channel)` | Adds client to channel. Updates both client->pubsub_channels and server.pubsub_channels. Returns 1 if new, 0 if already subscribed. |
| `pubsubUnsubscribeChannel` | `int pubsubUnsubscribeChannel(client *c, robj *channel, int notify)` | Removes client from channel. If `notify` is 1, sends unsubscribe confirmation to client. Cleans up empty channel lists from the server dict. |
| `pubsubSubscribePattern` | `int pubsubSubscribePattern(client *c, robj *pattern)` | Adds client to a glob pattern. Allocates a `pubsubPattern`, adds it to server.pubsub_patterns. |
| `pubsubUnsubscribePattern` | `int pubsubUnsubscribePattern(client *c, robj *pattern, int notify)` | Removes pattern subscription. Uses `listSearchKey` with `listMatchPubsubPattern` comparator. |
| `pubsubUnsubscribeAllChannels` | `int pubsubUnsubscribeAllChannels(client *c, int notify)` | Iterates client->pubsub_channels dict, unsubscribing from each. Returns count. |
| `pubsubUnsubscribeAllPatterns` | `int pubsubUnsubscribeAllPatterns(client *c, int notify)` | Iterates client->pubsub_patterns list, unsubscribing from each. Returns count. |
| `pubsubPublishMessage` | `int pubsubPublishMessage(robj *channel, robj *message)` | Core publish logic. Looks up channel in server.pubsub_channels, sends to each client. Then iterates server.pubsub_patterns, using `stringmatchlen()` for glob matching. Returns number of total receivers. |
| `clientSubscriptionsCount` | `int clientSubscriptionsCount(client *c)` | Returns `dictSize(pubsub_channels) + listLength(pubsub_patterns)`. |

**Command Handlers:**

| Handler | Signature | Description |
|---------|-----------|-------------|
| `subscribeCommand` | `void subscribeCommand(client *c)` | Subscribes to channels listed in argv[1..]. Sets CLIENT_PUBSUB. |
| `unsubscribeCommand` | `void unsubscribeCommand(client *c)` | Unsubscribes. No args means unsubscribe all. Clears CLIENT_PUBSUB if no subscriptions remain. |
| `psubscribeCommand` | `void psubscribeCommand(client *c)` | Pattern subscribe. Sets CLIENT_PUBSUB. |
| `punsubscribeCommand` | `void punsubscribeCommand(client *c)` | Pattern unsubscribe. Clears CLIENT_PUBSUB if no subscriptions remain. |
| `publishCommand` | `void publishCommand(client *c)` | Publishes to channel. Propagates to slaves/AOF. In cluster mode, calls `clusterPropagatePublish()`. |
| `pubsubCommand` | `void pubsubCommand(client *c)` | Introspection: CHANNELS [pattern], NUMSUB [channels...], NUMPAT. |

### 1.4 Implementation Notes

- **Bidirectional mapping**: Channel subscriptions are tracked in both the client->pubsub_channels dict and the server.pubsub_channels dict. This two-way index enables O(1) publish delivery and O(1) unsubscribe cleanup.
- **Pattern matching**: Uses `stringmatchlen()` for glob matching (supports `*`, `?`, `[...]`). Each publish must scan the entire server.pubsub_patterns list, which is O(N) in the number of pattern subscriptions.
- **Channel cleanup**: When the last client unsubscribes from a channel, the dict entry in server.pubsub_channels is deleted entirely to allow "millions of channels" without memory leaks.
- **Reference counting**: Channel and pattern objects are reference-counted. During unsubscribe, the object is explicitly incrRefCount'd before deletion to handle the case where the argument and the dict key are the same object.
- **Pub/Sub mode gating**: Once CLIENT_PUBSUB is set, the client is excluded from normal command processing. The flag is cleared only when all subscriptions (channels + patterns) reach zero.

### 1.5 Relationships

- **Uses `dict.c`**: For server.pubsub_channels (channel -> client list) and client->pubsub_channels.
- **Uses `adlist.c`**: For server.pubsub_patterns (global pattern list) and client->pubsub_patterns.
- **Uses `sds.c`**: Pattern strings are SDS strings.
- **Uses `object.c`**: Reference counting on robj pointers.
- **Connected to `networking.c`**: addReply family for sending messages.
- **Connected to `cluster.c`**: `clusterPropagatePublish()` for cluster-wide publish.
- **Connected to `notify.c`**: Keyspace notifications are built on top of pubsub (see Section 8).

---

## 2. Multi/Exec Transactions (`multi.c`)

### 2.1 Purpose

Implements Redis transactions (MULTI/EXEC) and optimistic locking (WATCH). A
transaction queues commands during MULTI and executes them atomically during
EXEC. WATCH provides check-and-set semantics: if any watched key is modified
before EXEC, the transaction is aborted (returns null).

### 2.2 Key Data Structures

**`multiCmd`** (defined in `server.h`)

```c
typedef struct multiCmd {
    robj **argv;      /* Argument vector (copied, refcount increased) */
    int argc;         /* Number of arguments */
    struct redisCommand *cmd; /* Pointer to the command descriptor */
} multiCmd;
```

**`multiState`** (defined in `server.h`)

```c
typedef struct multiState {
    multiCmd *commands;  /* Array of queued commands */
    int count;           /* Number of queued commands */
} multiState;
```

**`watchedKey`** (defined locally in `multi.c:196-199`)

```c
typedef struct watchedKey {
    robj *key;    /* The watched key name */
    redisDb *db;  /* The database the key belongs to */
} watchedKey;
```

**Client-side transaction state** (in `struct client`, `server.h:604-608`)

| Field | Type | Description |
|-------|------|-------------|
| `mstate` | `multiState` | The current MULTI transaction state (command queue). |
| `watched_keys` | `list *` | List of `watchedKey` structs representing keys this client is WATCHing. |

**Database-side WATCH state** (in `redisDb`, `server.h:509`)

| Field | Type | Description |
|-------|------|-------------|
| `watched_keys` | `dict *` | Dictionary mapping key names to `list *` of clients watching each key. |

**Client flags**

| Flag | Bit | Meaning |
|------|-----|---------|
| `CLIENT_MULTI` | 3 | Client is inside a MULTI transaction. |
| `CLIENT_DIRTY_CAS` | 5 | At least one WATCHed key was modified. EXEC will return null. |
| `CLIENT_DIRTY_EXEC` | 12 | A queued command had a syntax error. EXEC will return EXECABORT. |

### 2.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `initClientMultiState` | `void initClientMultiState(client *c)` | Initializes `mstate` to empty (NULL commands, count 0). |
| `freeClientMultiState` | `void freeClientMultiState(client *c)` | Decrements refcount on all argv objects, frees the commands array. |
| `queueMultiCommand` | `void queueMultiCommand(client *c)` | Copies the current client command (argv, argc, cmd) into the mstate.commands array using `zrealloc` and `memcpy`, incrementing refcounts. |
| `discardTransaction` | `void discardTransaction(client *c)` | Frees multi state, clears CLIENT_MULTI/CLIENT_DIRTY_CAS/CLIENT_DIRTY_EXEC flags, and unwatches all keys. |
| `flagTransaction` | `void flagTransaction(client *c)` | Sets CLIENT_DIRTY_EXEC if the client is in MULTI context. Called on command queueing errors. |
| `watchForKey` | `void watchForKey(client *c, robj *key)` | Adds a key to the client's watched_keys list and the DB's watched_keys dict. Skips if the key is already being watched in the same DB. |
| `unwatchAllKeys` | `void unwatchAllKeys(client *c)` | Removes client from all DB watched_keys dicts and frees all watchedKey entries. |
| `touchWatchedKey` | `void touchWatchedKey(redisDb *db, robj *key)` | Marks all clients watching `key` on `db` as CLIENT_DIRTY_CAS. Called before any key modification. |
| `touchWatchedKeysOnFlush` | `void touchWatchedKeysOnFlush(int dbid)` | Scans all clients for watched keys that would be deleted by FLUSHDB/FLUSHALL, marking them dirty if the key still exists. `dbid == -1` means all DBs. |

**Command Handlers:**

| Handler | Signature | Description |
|---------|-----------|-------------|
| `multiCommand` | `void multiCommand(client *c)` | Sets CLIENT_MULTI flag. Returns error if already in MULTI (no nesting). |
| `discardCommand` | `void discardCommand(client *c)` | Calls `discardTransaction()`. Returns error if not in MULTI. |
| `execCommand` | `void execCommand(client *c)` | Executes all queued commands atomically. Checks CLIENT_DIRTY_CAS/CLIENT_DIRTY_EXEC first. Unwatches all keys before execution. Propagates MULTI to slaves/AOF on the first write command. Restores original argv/argc after execution. |
| `watchCommand` | `void watchCommand(client *c)` | WATCHes listed keys. Disallowed inside MULTI. |
| `unwatchCommand` | `void unwatchCommand(client *c)` | Unwatches all keys and clears CLIENT_DIRTY_CAS. |

### 2.4 Implementation Notes

- **Optimistic locking via WATCH**: Each DB maintains a `watched_keys` dictionary. Before any command modifies a key, `touchWatchedKey()` is called. Clients watching the modified key are flagged CLIENT_DIRTY_CAS. EXEC checks this flag and returns null if set.
- **No nested MULTI**: Redis explicitly prevents nested transactions.
- **Lazy MULTI propagation**: In replication/AOF, MULTI is only propagated when the first write command is encountered during EXEC. This allows read-only transactions to not generate replication traffic. Once a write is detected, `execCommandPropagateMulti()` sends MULTI to slaves/AOF. EXEC is propagated at the end (if MULTI was propagated).
- **EXEC abort conditions**: Two distinct failure modes: (1) CLIENT_DIRTY_CAS returns a null multi-bulk (the WATCH key was modified); (2) CLIENT_DIRTY_EXEC returns an EXECABORT error (a command syntax error occurred during queuing).
- **Command queueing**: `queueMultiCommand()` copies the entire arg vector at queue time rather than at exec time, ensuring the exact state is preserved. Each argv element has its refcount doubled.
- **FLUSHDB/FLUSHALL interaction**: `touchWatchedKeysOnFlush()` correctly marks clients as dirty for keys that will be deleted by the flush, but only if the key actually exists in the DB. This avoids false positives.

### 2.5 Relationships

- **Uses `adlist.c`**: For client->watched_keys lists and DB watched_keys dict values.
- **Uses `dict.c`**: For DB->watched_keys (key -> client list).
- **Uses `object.c`**: Reference counting for key objects and command arguments.
- **Connected to `db.c`**: `touchWatchedKey()` must be called before every key-modifying operation. `signalModifiedKey()` in `db.c` calls `touchWatchedKey()`.
- **Connected to `networking.c`**: For sending replies.
- **Connected to `aof.c`/`replication.c`**: `propagate()` and `execCommandPropagateMulti()` handle replication of transactional commands.
- **Connected to `scripting.c`**: `execCommandPropagateMulti()` is also called by the Lua scripting engine for single-command replication mode.

---

## 3. Blocking Operations (`blocked.c`)

### 3.1 Purpose

Provides a generic framework for blocking client operations (e.g., BLPOP, WAIT).
When a client cannot be immediately served, it is put into a blocked state.
The event loop continues processing other clients. When new data arrives or
conditions change, the client is unblocked and its pending query buffer is
processed.

### 3.2 Key Data Structures

**`blockingState`** (defined in `server.h:531-545`)

```c
typedef struct blockingState {
    /* Generic fields */
    mstime_t timeout;       /* Absolute UNIX time (ms) when timeout expires, or 0 for no timeout */

    /* BLOCKED_LIST fields */
    dict *keys;             /* Keys we are waiting on (e.g., for BLPOP). NULL for non-list ops */
    robj *target;           /* Destination key for BRPOPLPUSH */

    /* BLOCKED_WAIT fields */
    int numreplicas;        /* Number of replicas we are waiting for ACK */
    long long reploffset;   /* Replication offset to reach */
} blockingState;
```

**`readyList`** (defined in `server.h:558-561`)

```c
typedef struct readyList {
    redisDb *db;    /* DB containing the key */
    robj *key;      /* The key that received new data */
} readyList;
```

**Block types** (defined in `server.h:278-280`)

| Constant | Value | Meaning |
|----------|-------|---------|
| `BLOCKED_NONE` | 0 | Not blocked |
| `BLOCKED_LIST` | 1 | Blocked on BLPOP/BRPOP/BRPOPLPUSH |
| `BLOCKED_WAIT` | 2 | Blocked on WAIT for synchronous replication |

**Client fields** (in `struct client`)

| Field | Type | Description |
|-------|------|-------------|
| `btype` | `int` | Block type (BLOCKED_NONE, BLOCKED_LIST, BLOCKED_WAIT) |
| `bpop` | `blockingState` | Per-client blocking state structure |

**Server fields** (in `struct redisServer`)

| Field | Type | Description |
|-------|------|-------------|
| `unblocked_clients` | `list *` | FIFO list of clients that have been unblocked and need their query buffer processed. |
| `bpop_blocked_clients` | `int` | Counter of currently blocked clients. |

**Client flags**

| Flag | Bit | Meaning |
|------|-----|---------|
| `CLIENT_BLOCKED` | 4 | Client is in a blocking operation. Its query buffer accumulates but is not processed. |
| `CLIENT_UNBLOCKED` | ? | Client is in the unblocked_clients list awaiting processing. |

### 3.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `getTimeoutFromObjectOrReply` | `int getTimeoutFromObjectOrReply(client *c, robj *object, mstime_t *timeout, int unit)` | Parses a timeout argument. Supports seconds (UNIT_SECONDS) or milliseconds. Converts to absolute time by adding `mstime()`. Zero means infinite wait. Returns C_OK/C_ERR. |
| `blockClient` | `void blockClient(client *c, int btype)` | Sets CLIENT_BLOCKED, stores btype, increments `server.bpop_blocked_clients`. |
| `unblockClient` | `void unblockClient(client *c)` | Dispatches to btype-specific cleanup function (e.g., `unblockClientWaitingData()` for BLOCKED_LIST, `unblockClientWaitingReplicas()` for BLOCKED_WAIT). Clears CLIENT_BLOCKED, decrements counter, puts client in `server.unblocked_clients`. |
| `processUnblockedClients` | `void processUnblockedClients(void)` | Called from `beforeSleep()`. Drains server.unblocked_clients list, clearing CLIENT_UNBLOCKED and calling `processInputBuffer()` for each. |
| `replyToBlockedClientTimedOut` | `void replyToBlockedClientTimedOut(client *c)` | Called by cron when timeout expires. Sends appropriate timeout reply (null multi-bulk for BLOCKED_LIST, ack count for BLOCKED_WAIT). |
| `disconnectAllBlockedClients` | `void disconnectAllBlockedClients(void)` | Mass-unblock when instance state changes (e.g., master becomes slave). Sends -UNBLOCKED error and flags for close after reply. |

### 3.4 Implementation Notes

- **Deferred processing pattern**: When a client is unblocked, it is NOT immediately processed. Instead, it is placed into `server.unblocked_clients`. The actual processing happens in `beforeSleep()` via `processUnblockedClients()`. This ensures that the client's pending query buffer is processed at a safe point in the event loop.
- **Double-block prevention**: `unblockClient()` checks the CLIENT_UNBLOCKED flag to avoid adding a client to the unblocked list twice (possible if a client was already unblocked by a previous operation).
- **Timeout is absolute time**: Timeouts are stored as absolute UNIX milliseconds (`mstime() + timeout`). Zero means no timeout. The cron function compares current time against stored timeout.
- **btype dispatch**: `unblockClient()` and `replyToBlockedClientTimedOut()` use a switch/if-else chain on c->btype. Adding a new blocking operation type requires adding cases here.
- **Master-slave safety**: `disconnectAllBlockedClients()` is called when a master is turned into a slave (role change), because the data it was blocking on may no longer be valid.
- **Counter for monitoring**: `server.bpop_blocked_clients` tracks the total number of blocked clients, used for INFO output.

### 3.5 Relationships

- **Used by `t_list.c`**: BLPOP, BRPOP, BRPOPLPUSH use `blockClient()` and `getTimeoutFromObjectOrReply()`.
- **Used by `replication.c`**: WAIT command uses BLOCKED_WAIT.
- **Connected to `ae.c`**: `beforeSleep()` -> `processUnblockedClients()`. Event loop unregisters readable events for blocked clients.
- **Connected to `networking.c`**: `processInputBuffer()` is called for unblocked clients.
- **Connected to `db.c`**: The `ready_keys` mechanism signals which keys received data, triggering unblocking.

---

## 4. SORT Command (`sort.c`)

### 4.1 Purpose

Implements the SORT command -- the most complex command in Redis. It sorts
elements of a list, set, or sorted set, with options for: ascending/descending
order, lexicographic (ALPHA) sorting, LIMIT for pagination, BY for external
key lookup, GET for cross-key retrieval during output, and STORE for saving
the result to a destination key.

### 4.2 Key Data Structures

**`redisSortObject`** (defined in `server.h:1011-1017`)

```c
typedef struct _redisSortObject {
    robj *obj;          /* The element itself */
    union {
        double score;   /* Numeric score for sorting (or 0 if not sorted) */
        robj *cmpobj;   /* Comparison object for ALPHA sorting with BY */
    } u;
} redisSortObject;
```

**`redisSortOperation`** (defined in `server.h:1019-1022`)

```c
typedef struct _redisSortOperation {
    int type;           /* SORT_OP_GET */
    robj *pattern;      /* Pattern string for GET (e.g. "object:*") */
} redisSortOperation;
```

**Sort state stored in server globals** (for use by `sortCompare()` which is called by qsort and cannot receive extra arguments on non-BSD systems):

| Field | Type | Description |
|-------|------|-------------|
| `server.sort_desc` | `int` | 1 = descending, 0 = ascending |
| `server.sort_alpha` | `int` | 1 = lexicographic sort |
| `server.sort_bypattern` | `int` | 1 = BY pattern is present (sort by external keys) |
| `server.sort_store` | `int` | 1 = STORE option in use |

### 4.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `createSortOperation` | `redisSortOperation *createSortOperation(int type, robj *pattern)` | Allocates and initializes a sort operation descriptor. |
| `lookupKeyByPattern` | `robj *lookupKeyByPattern(redisDb *db, robj *pattern, robj *subst)` | Key lookup engine for GET/BY. Handles three cases: (1) `#` returns the substitution object itself, (2) `*` substitution in the pattern, (3) `->` for hash field dereference. Returns object with refcount incremented, or NULL. |
| `sortCompare` | `int sortCompare(const void *s1, const void *s2)` | qsort comparator. Handles numeric (by `u.score`), alphanumeric with BY pattern (by `u.cmpobj`), and alphanumeric without BY (by `obj` directly). Respects `server.sort_desc`. For numeric ties, falls back to lexicographic comparison for determinism. |
| `sortCommand` | `void sortCommand(client *c)` | The main SORT command handler. Parses options (ASC, DESC, ALPHA, LIMIT, BY, GET, STORE), populates the sort vector, runs qsort/pqsort, and outputs results. |

### 4.4 Implementation Notes

- **Destructive conversion for sorted sets**: If the input is a ZSET, it is converted to skiplist encoding (`OBJ_ENCODING_SKIPLIST`) before sorting. This is necessary because the dict in a ziplist-encoded ZSET does not support iteration.
- **Deterministic set sorting**: When sorting a set with `dontsort` (no explicit sort order) in the context of Lua scripting or STORE, the code forces an ALPHA sort to ensure consistency across replicas. Without this, set iteration order (dict) could differ.
- **Optimized "dontsort" paths**: When `dontsort` is true, elements are loaded in their natural order:
  - **Lists**: Elements are iterated from head or tail depending on DESC/ASC. LIMIT is applied at load time via `listTypeInitIterator()` with offset.
  - **Sorted sets**: Uses `zslGetElementByRank()` for O(log N) positioning, then walks the skiplist forward or backward.
  - **Sets**: Always require full iteration (dict iteration).
- **Partial quicksort (pqsort)**: When a BY pattern is specified AND a LIMIT is active, the code uses `pqsort()` instead of `qsort()` (see Section 9). This is an optimization: pqsort only fully sorts the range of interest, leaving elements outside the range partially sorted.
- **Sort vector lifetime**: The `vector` array of `redisSortObject` is allocated as `zmalloc(sizeof(redisSortObject)*vectorlen)`. For lists and sets, each `vector[j].obj` has an incremented refcount. These are decremented during cleanup. For sorted sets, objects come directly from the dict and do NOT get refcounted (they are owned by the zset).
- **Integer conversion error handling**: During score computation for numeric sorting, `strtod()` is used. If the result is NaN, or errno is ERANGE, or trailing characters exist, `int_conversion_error` is set. This causes an error reply rather than a corrupted sort result.
- **Cluster mode restrictions**: BY and GET options with wildcard patterns are denied in cluster mode because they access keys outside the current node's hash slot range.
- **Reference counting discipline**: `lookupKeyByPattern()` returns objects with incremented refcount. The SORT output loop decrements refcounts after sending or storing each value.

### 4.5 Relationships

- **Uses `pqsort.c`**: For optimized partial sorting when BY + LIMIT.
- **Uses `adlist.c`**: Operations list for GET ops.
- **Uses `t_list.c`**: For iterating list elements.
- **Uses `t_set.c`**: For iterating set elements.
- **Uses `t_zset.c`**: For iterating sorted set elements and `zslGetElementByRank()`.
- **Uses `t_hash.c`**: `hashTypeGetObject()` for `->` GET dereference.
- **Uses `object.c`**: Object creation, refcounting, encoding checks.
- **Connected to `db.c`**: Key lookup via `lookupKeyRead()`, key setting via `setKey()`.
- **Connected to `notify.c`**: Emits sortstore notification for STORE option.

---

## 5. Lua Scripting (`scripting.c`)

### 5.1 Purpose

Embeds a Lua 5.1 interpreter into Redis, enabling server-side script execution
via EVAL and EVALSHA commands. Scripts execute atomically, have access to all
Redis commands through `redis.call()` and `redis.pcall()`, and support
deterministic replication via whole-script or single-command modes. Includes
a full Lua debugger with breakpoints, stepping, stack inspection, and live
variable viewing.

### 5.2 Key Data Structures

**`ldbState`** -- Lua Debugger State (defined in `scripting.c:60-77`)

```c
struct ldbState {
    int fd;                         /* Socket fd of the debugging client */
    int active;                     /* Are we currently debugging? */
    int forked;                     /* Is this a fork()ed debugging session? */
    list *logs;                     /* Message queue for the debugging client */
    list *traces;                   /* Redis commands executed since last stop */
    list *children;                 /* PIDs of forked debugging sessions */
    int bp[LDB_BREAKPOINTS_MAX];    /* Array of breakpoint line numbers (max 64) */
    int bpcount;                    /* Valid entries in bp[] */
    int step;                       /* Stop at next line regardless of breakpoints */
    int luabp;                      /* Stop because redis.breakpoint() was called */
    sds *src;                       /* Lua script source code split by newline */
    int lines;                      /* Number of lines in src[] */
    int currentline;                /* Current line number during execution */
    sds cbuf;                       /* Debugger client command buffer */
    size_t maxlen;                  /* Max var dump / reply length (default 256) */
    int maxlen_hint_sent;           /* Have we hinted about 'set maxlen'? */
} ldb;
```

**`shaScriptObjectDictType`** -- Dictionary type for SHA-to-script mapping

- Keys are 40-character hex SHA1 strings (SDS).
- Values are `robj*` pointing to the original script body.

**Server-side scripting state** (in `struct redisServer`)

| Field | Type | Description |
|-------|------|-------------|
| `lua` | `lua_State *` | The Lua interpreter instance |
| `lua_client` | `client *` | A fake client (fd=-1, CLIENT_LUA) used for executing Redis commands from Lua. Not connected to any socket. |
| `lua_caller` | `client *` | The client that called EVAL/EVALSHA |
| `lua_scripts` | `dict *` | SHA1 -> script body mapping for EVALSHA -> EVAL conversion |
| `lua_time_limit` | `mstime_t` | Script execution timeout in milliseconds (0 = no limit) |
| `lua_time_start` | `mstime_t` | Timestamp when script execution began |
| `lua_timedout` | `int` | 1 if the script has exceeded lua_time_limit |
| `lua_kill` | `int` | 1 if SCRIPT KILL was issued |
| `lua_random_dirty` | `int` | 1 if a random command was called in this script |
| `lua_write_dirty` | `int` | 1 if a write command was called in this script |
| `lua_replicate_commands` | `int` | 1 = single-command replication mode (redis.replicate_commands()) |
| `lua_always_replicate_commands` | `int` | Controlled via DEBUG command only |
| `lua_multi_emitted` | `int` | 1 if MULTI has been propagated in single-command mode |
| `lua_repl` | `int` | Replication flags (PROPAGATE_AOF, PROPAGATE_REPL) for single-command mode |

### 5.3 Key API Functions

**Scripting Engine Lifecycle:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `scriptingInit` | `void scriptingInit(int setup)` | Creates/initializes the Lua state. On first call (setup=1), creates the lua_client. Loads libraries (base, table, string, math, debug, cjson, struct, cmsgpack, bit). Installs redis.* global table with call/pcall/log/sha1hex/error_reply/status_reply/replicate_commands/set_repl/debug/breakpoint. Replaces math.random/math.randomseed with deterministic implementations. Enables globals protection (strict mode). |
| `scriptingRelease` | `void scriptingRelease(void)` | Frees lua_scripts dict and closes the Lua state. |
| `scriptingReset` | `void scriptingReset(void)` | Calls scriptingRelease() then scriptingInit(0) to reset the Lua environment. |
| `sha1hex` | `void sha1hex(char *digest, char *script, size_t len)` | Computes SHA1 hash in hex (40 chars + null). Used for script naming (f_<sha1>) and redis.sha1hex(). |
| `luaCreateFunction` | `int luaCreateFunction(client *c, lua_State *lua, char *funcname, robj *body)` | Compiles a script body as a Lua function named `funcname` (must be 42 chars: "f_" + 40 hex chars). On success, adds the SHA-to-script-body mapping to server.lua_scripts. Returns C_OK/C_ERR. |

**Redis Command Execution from Lua:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `luaRedisGenericCommand` | `int luaRedisGenericCommand(lua_State *lua, int raise_error)` | Core of redis.call/pcall. Builds argv from Lua stack, validates arguments, looks up the command, applies permission checks (CMD_NOSCRIPT, write on read-only slave, OOM, random+write restrictions, cluster key locality). Executes the command via `call()`, converts reply to Lua type via `redisProtocolToLuaType()`. Uses a static object cache (32 slots, max 64 bytes each) to avoid allocation on repeated calls. |
| `luaRedisCallCommand` | `int luaRedisCallCommand(lua_State *lua)` | redis.call() -- calls luaRedisGenericCommand with raise_error=1. Errors terminate script execution. |
| `luaRedisPCallCommand` | `int luaRedisPCallCommand(lua_State *lua)` | redis.pcall() -- calls luaRedisGenericCommand with raise_error=0. Errors are returned as Lua tables with 'err' field. |

**Redis Protocol <-> Lua Type Conversion:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `redisProtocolToLuaType` | `char *redisProtocolToLuaType(lua_State *lua, char *reply)` | Converts Redis protocol reply to Lua value. Integers -> numbers, Bulk strings -> strings, Status -> table {ok=...}, Error -> table {err=...}, Multi bulk -> 1-indexed table. |
| `luaReplyToRedisReply` | `void luaReplyToRedisReply(client *c, lua_State *lua)` | Converts a Lua value on the stack to a Redis reply. Handles string, boolean, number, table (with error/status/array detection). Recursive for nested tables. |
| `luaPushError` | `void luaPushError(lua_State *lua, char *error)` | Pushes a Lua error table {err="source:line: message"} including source file and line number info. |
| `luaRaiseError` | `int luaRaiseError(lua_State *lua)` | Extracts the error from a table and calls lua_error() to halt script execution. |

**EVAL/SCRIPT Commands:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `evalGenericCommand` | `void evalGenericCommand(client *c, int evalsha)` | Core implementation for both EVAL (evalsha=0) and EVALSHA (evalsha=1). Sets up PRNG, resets dirty flags, extracts numkeys, defines or looks up the Lua function, sets KEYS/ARGV globals, selects the correct DB, installs the count hook for timeout detection, calls lua_pcall(), handles the gc step, and manages replication script cache for EVALSHA. |
| `evalCommand` | `void evalCommand(client *c)` | Handles EVAL. Dispatches to evalGenericCommandWithDebugging if debugging is active. |
| `evalShaCommand` | `void evalShaCommand(client *c)` | Handles EVALSHA. Validates SHA length (must be exactly 40 chars). |
| `scriptCommand` | `void scriptCommand(client *c)` | Handles SCRIPT subcommands: FLUSH (resets Lua env), EXISTS (checks SHA presence), LOAD (compiles and caches), KILL (stops long-running script if no writes yet), DEBUG (enables/disables debugger). |

**Lua Hook and Timeout:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `luaMaskCountHook` | `void luaMaskCountHook(lua_State *lua, lua_Debug *ar)` | Called every 100,000 Lua VM instructions. Checks elapsed time against lua_time_limit. On timeout, sets lua_timedout=1, unregisters the client's readable event (to allow SCRIPT KILL to be processed), and calls processEventsWhileBlocked() to allow other clients to interact. If lua_kill is set, raises a Lua error. |

**Lua Debugger:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `ldbInit` | `void ldbInit(void)` | Initializes debugger state: fd=-1, active=0, creates empty logs and children lists. |
| `ldbEnable` | `void ldbEnable(client *c)` | Enables debug mode for a client. Sets CLIENT_LUA_DEBUG, captures fd, resets breakpoints, initializes cbuf. |
| `ldbDisable` | `void ldbDisable(client *c)` | Disables debug mode, clears CLIENT_LUA_DEBUG and CLIENT_LUA_DEBUG_SYNC. |
| `ldbStartSession` | `int ldbStartSession(client *c)` | Starts a debugging session. For async mode (non-sync), forks the process: child continues debugging, parent closes the client. Returns 1 if the caller should continue, 0 if the parent should abort. |
| `ldbEndSession` | `void ldbEndSession(client *c)` | Sends remaining logs plus `<endsession>` mark. In forked mode, exits the child process. In sync mode, restores non-blocking socket. |
| `luaLdbLineHook` | `void luaLdbLineHook(lua_State *lua, lua_Debug *ar)` | Line hook for the debugger. Fired at every source line. Checks breakpoints, luabp flag, and timeout. When stopped, sends source line and stop reason, then enters the REPL via `ldbRepl()`. |
| `ldbRepl` | `int ldbRepl(lua_State *lua)` | The debugger REPL loop. Reads commands from the client socket, dispatches to: step/next, continue, list, whole, print, break, trace, eval, redis, maxlen, abort. |
| `ldbCatStackValueRec` | `sds ldbCatStackValueRec(sds s, lua_State *lua, int idx, int level)` | Recursive Lua value pretty-printer used by `print` command. Handles arrays, tables, functions, userdata. Respects max recursion depth (LDB_MAX_VALUES_DEPTH). |
| `ldbPrint` | `void ldbPrint(lua_State *lua, char *varname)` | Searches stack frames for variable with given name, prints its value. Falls back to global KEYS/ARGV. |
| `ldbEval` | `void ldbEval(lua_State *lua, sds *argv, int argc)` | Compiles and executes a Lua expression/statement in a sandboxed call frame, showing the return value. |

### 5.4 Implementation Notes

- **Sandboxing**: The Lua environment is heavily sandboxed. `loadfile` and `dofile` are removed. Global variable creation is prevented via a strict metatable on `_G`. The `os` and `package` libraries are not loaded.
- **Deterministic math.random**: The standard `math.random` and `math.randomseed` are replaced with Redis's own `redisLrand48()`-based PRNG. When whole-script replication is used, the seed is reset to 0 before each EVAL to ensure identical sequences across replicas. In single-command replication mode, the seed is randomized.
- **Object caching**: `luaRedisGenericCommand()` uses a static cache of 32 robj pointers (`cached_objects`) to avoid re-allocating argument objects on every redis.call(). Objects are cached if they are small (< 64 bytes), SDS-encoded, and have refcount=1. This significantly reduces allocation overhead in loops.
- **Timeout mechanism**: Uses Lua count hooks (every 100,000 VM instructions). On timeout, the client's readable event is removed and `processEventsWhileBlocked()` is called, allowing other clients to issue SCRIPT KILL. The script can be killed only if no write commands have been executed yet (to preserve data consistency).
- **Two replication modes**:
  1. **Whole-script replication** (default): The entire script body is sent to replicas/AOF. Requires scripts to be deterministic. Random commands after writes are forbidden. EVALSHA is propagated as EVAL using the replication script cache.
  2. **Single-command replication** (redis.replicate_commands()): Each write command is individually propagated, wrapped in a MULTI/EXEC block for atomicity. Random commands can be freely intermixed with writes.
- **Replication Script Cache**: When an EVALSHA is executed, if the SHA is already known to all replicas (tracked in the replication script cache), it is propagated as EVALSHA. Otherwise, the command arguments are rewritten to EVAL + full script body, and the SHA is added to the cache. The cache is flushed when a new slave attaches or AOF is rewritten.
- **Lua GC management**: A full Lua GC cycle would introduce latency. Instead, the code performs incremental GC steps (`LUA_GCSTEP`) every 50 EVAL commands.
- **Debugger fork mode**: In async debugging, the server forks. The child process handles debugging I/O directly via `write()`/`read()` on the captured fd, while the parent continues serving other clients. This avoids blocking the main event loop.
- **Error handling consistency**: Errors from redis.call() terminate the script. Errors from redis.pcall() return a Lua table `{err="message"}`. This matches Lua's error handling conventions.

### 5.5 Relationships

- **Uses `sha1.c`**: SHA1 hashing for script function names.
- **Uses `rand.c`**: `redisSrand48()`/`redisLrand48()` for deterministic PRNG.
- **Uses `dict.c`**: SHA-to-script cache and replication script cache.
- **Uses `sds.c`**: String manipulation throughout.
- **Uses `anet.c`**: `anetBlock()`/`anetNonBlock()` for debugger socket control.
- **Connected to `networking.c`**: `call()` executes commands via the fake lua_client.
- **Connected to `db.c`**: `selectDb()` switches the lua_client's database context.
- **Connected to `multi.c`**: `execCommandPropagateMulti()` wraps single-command replication in MULTI/EXEC.
- **Connected to `ae.c`**: `processEventsWhileBlocked()` for timeout handling.
- **Connected to `cluster.c`**: Key locality checking via `getNodeByQuery()`.
- **Connected to `replication.c`**: `replicationScriptCacheExists()/Add/Flush()` for EVALSHA propagation.
- **External dependency**: liblua 5.1, with additional C extensions: cjson, struct, cmsgpack, bit.

---

## 6. HyperLogLog (`hyperloglog.c`)

### 6.1 Purpose

Implements the HyperLogLog probabilistic data structure for cardinality
estimation (counting unique elements). Provides PFADD, PFCOUNT, and PFMERGE
commands. Uses approximately 12 KB of memory to count up to 2^64 unique
elements with a standard error of 0.81%.

### 6.2 Key Data Structures

**`hllhdr`** (defined in `hyperloglog.c:182-188`)

```c
struct hllhdr {
    char magic[4];       /* "HYLL" -- magic string for type identification */
    uint8_t encoding;    /* HLL_DENSE (0) or HLL_SPARSE (1) */
    uint8_t notused[3];  /* Reserved, must be zero */
    uint8_t card[8];     /* Cached cardinality (64-bit little endian). MSB of byte 7 is a "dirty" flag. */
    uint8_t registers[]; /* Variable-length data: dense = 12288 bytes, sparse = variable */
};
```

**Encoding constants:**

| Constant | Value | Meaning |
|----------|-------|---------|
| `HLL_DENSE` | 0 | Dense encoding: 16384 registers x 6 bits each |
| `HLL_SPARSE` | 1 | Sparse (run-length) encoding for low cardinalities |
| `HLL_RAW` | 255 | Internal-only: raw byte array for multi-key PFCOUNT |

**Core sizing constants:**

| Constant | Value | Meaning |
|----------|-------|---------|
| `HLL_P` | 14 | Precision: 14 bits for register index |
| `HLL_REGISTERS` | 16384 | Number of registers (1 << 14) |
| `HLL_BITS` | 6 | Bits per register (sufficient for up to 63 leading zeros) |
| `HLL_REGISTER_MAX` | 63 | Maximum register value |
| `HLL_HDR_SIZE` | 16 | Header size in bytes |
| `HLL_DENSE_SIZE` | 12304 | Total dense size: 16 + (16384*6+7)/8 = 16 + 12288 |

**Sparse encoding opcodes:**

| Opcode | Bit pattern | Length | Description |
|--------|-------------|--------|-------------|
| ZERO | `00xxxxxx` | 1 byte | `(xxxxxx)+1` consecutive zero registers (1-64) |
| XZERO | `01xxxxxx yyyyyyyy` | 2 bytes | `(xxxxxx<<8|yyyyyyyy)+1` consecutive zero registers (1-16384) |
| VAL | `1vvvvvxx` | 1 byte | `(vvvvv)+1` registers with value `(vv)+1` repeated `(xx)+1` times (values 1-32, length 1-4) |

### 6.3 Key API Functions

**Core HLL Operations:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `MurmurHash64A` | `uint64_t MurmurHash64A(const void *key, int len, unsigned int seed)` | 64-bit MurmurHash2 variant, endian-neutral. Used for hashing elements. Seed constant: `0xadc83b19ULL`. |
| `hllPatLen` | `int hllPatLen(unsigned char *ele, size_t elesize, long *regp)` | Hashes element, extracts register index (lower P bits) and pattern length (leading zeros + 1). Pattern length is the position of the first 1 bit after the P-th bit. Max pattern length = 64-P+1 = 51. |
| `hllAdd` | `int hllAdd(robj *o, unsigned char *ele, size_t elesize)` | Dispatches to hllDenseAdd or hllSparseAdd based on encoding. Returns 1 if register updated, 0 if unchanged, -1 on error. |

**Dense Representation:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `hllDenseAdd` | `int hllDenseAdd(uint8_t *registers, unsigned char *ele, size_t elesize)` | Gets current register value, updates if new pattern length is larger. Uses `HLL_DENSE_GET_REGISTER` / `HLL_DENSE_SET_REGISTER` macros for 6-bit packed register access. |
| `hllDenseSum` | `double hllDenseSum(uint8_t *registers, double *PE, int *ezp)` | Computes SUM(2^-reg) for all registers. Uses unrolled loop (16 registers per iteration, processing 12 bytes at a time) for `HLL_REGISTERS=16384, HLL_BITS=6`. |

**Sparse Representation:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `hllSparseAdd` | `int hllSparseAdd(robj *o, unsigned char *ele, size_t elesize)` | Updates sparse representation. Locates the opcode covering the target register. Handles multiple cases: trivial VAL update (case B), ZERO->VAL conversion (case C), and general splitting of ZERO/XZERO/VAL opcodes (case D). After update, merges adjacent VAL opcodes with same value. Promotes to dense if value > 32 or size exceeds `server.hll_sparse_max_bytes`. |
| `hllSparseToDense` | `int hllSparseToDense(robj *o)` | Converts sparse to dense representation. Iterates opcodes, setting registers via `HLL_DENSE_SET_REGISTER`. Returns C_ERR if idx != HLL_REGISTERS (corrupted data). |
| `hllSparseSum` | `double hllSparseSum(uint8_t *sparse, int sparselen, double *PE, int *ezp, int *invalid)` | Computes SUM(2^-reg) from sparse opcodes. Sets `*invalid` to 1 if idx != HLL_REGISTERS. |

**Cardinality Computation:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `hllCount` | `uint64_t hllCount(struct hllhdr *hdr, int *invalid)` | Implements the complete HLL cardinality algorithm: computes E = alpha*m^2 / SUM(2^-reg), applies LinearCounting correction for small cardinalities (E < 2.5*m), and polynomial bias correction for medium values (E < 72000 when m=16384). |
| `hllRawSum` | `double hllRawSum(uint8_t *registers, double *PE, int *ezp)` | Optimized SUM for HLL_RAW encoding (used in multi-key PFCOUNT). Processes 8 registers per 64-bit word. |
| `hllMerge` | `int hllMerge(uint8_t *max, robj *hll)` | Merges an HLL into a max-register array. For sparse HLLs, iterates opcodes and updates max[]. For dense, uses HLL_DENSE_GET_REGISTER. Returns C_ERR on invalid sparse data. |

**Command Handlers:**

| Handler | Signature | Description |
|---------|-----------|-------------|
| `pfaddCommand` | `void pfaddCommand(client *c)` | Adds elements to HLL. Creates HLL if key doesn't exist. Returns 1 if at least one register was updated. |
| `pfcountCommand` | `void pfcountCommand(client *c)` | Cardinality estimation. Single key: returns cached or computed cardinality. Multiple keys: computes union cardinality by merging all HLLs into a temporary HLL_RAW buffer. |
| `pfmergeCommand` | `void pfmergeCommand(client *c)` | Merges source HLLs into destination key. Forces destination to dense encoding. Invalidates cached cardinality. |
| `createHLLObject` | `robj *createHLLObject(void)` | Creates a new HLL string object in sparse encoding (all registers zero, represented as XZERO opcodes). |
| `isHLLObjectOrReply` | `int isHLLObjectOrReply(client *c, robj *o)` | Validates HLL: checks type is string, has minimal length, magic is "HYLL", encoding is valid, dense size matches. |
| `pfselftestCommand` | `void pfselftestCommand(client *c)` | Internal test command. Tests register read/write correctness and approximation error bounds over 10M elements. |
| `pfdebugCommand` | `void pfdebugCommand(client *c)` | Debug commands: GETREG (dump all registers), DECODE (decode sparse opcodes), ENCODING, TODENSE. |

### 6.4 Implementation Notes

- **Dual encoding strategy**: New HLLs start in sparse encoding (run-length compressed), which is extremely memory-efficient for low cardinalities (e.g., ~267 bytes for cardinality 100 vs 12 KB for dense). When registers require values > 32 (impossible in sparse) or the total size exceeds `server.hll_sparse_max_bytes` (default 3000), the structure is promoted to dense.
- **6-bit packed registers**: In dense mode, registers are packed 6 bits at a time across byte boundaries. Access uses two macros with careful bit manipulation (see detailed comments in the source). The packing is: register 0 in bits 0-5, register 1 in bits 6-7 of byte 0 and bits 0-3 of byte 1, etc. The implicit null terminator of SDS strings provides the extra byte needed for the last register without bounds checking.
- **Cached cardinality optimization**: The header stores a cached cardinality. The MSB of the last byte of `card` serves as a dirty flag. `HLL_VALID_CACHE()` checks this flag; `HLL_INVALIDATE_CACHE()` sets it. This avoids recomputation when PFADD doesn't change any register (statistically common).
- **Multi-key PFCOUNT optimization**: When multiple keys are provided, PFCOUNT builds a temporary `max[]` array of raw byte-wide registers (HLL_RAW encoding, 1 byte per register). Each source HLL is merged into this array via `hllMerge()`. The final cardinality is computed via `hllRawSum()`, which uses 64-bit word operations for speed.
- **MurmurHash64A**: The hash function is endian-neutral (handles both big and little endian byte order). Uses a seed of `0xadc83b19ULL`.
- **Correction formula**: For small cardinalities (E < 2.5*m with non-zero empty registers), LinearCounting is used: `E = m * ln(m/ez)`. For medium cardinalities (E < 72000 with m=16384), a 4th-degree polynomial bias correction is applied. For large cardinalities, the raw HyperLogLog estimate is returned without correction (since 64-bit hash and 6-bit counters make overflow correction unnecessary).

### 6.5 Relationships

- **Stored as Redis Strings**: HLL uses the OBJ_STRING type. No new Redis type is introduced. The "HYLL" magic bytes in the header identify it.
- **Uses `sds.c`**: All HLL data is stored in SDS strings (`o->ptr`).
- **Uses `dict.c`**: Used internally for cardinality computation (no external dict dependencies).
- **Connected to `db.c`**: Key creation, lookup, and DB sharing via `lookupKeyWrite`, `dbAdd`, `dbUnshareStringValue`.
- **Connected to `notify.c`**: PFADD and PFMERGE emit keyspace notification events.

---

## 7. Geospatial Indexing (`geo.c` + `geo.h`)

### 7.1 Purpose

Implements geospatial indexing commands using sorted sets as the underlying data
structure. Coordinates (longitude, latitude) are encoded as 52-bit scores via
geohash. Provides GEOADD, GEORADIUS, GEORADIUSBYMEMBER, GEOPOS, GEODIST, and
GEOHASH commands with radius search, distance calculation, and optional storage.

### 7.2 Key Data Structures

**`geoPoint`** (defined in `geo.h:8-14`)

```c
typedef struct geoPoint {
    double longitude;   /* Longitude in degrees */
    double latitude;    /* Latitude in degrees */
    double dist;        /* Distance from search center (in meters) */
    double score;       /* The original 52-bit geohash score from the zset */
    char *member;       /* Member name (SDS string, owned by this struct) */
} geoPoint;
```

**`geoArray`** (defined in `geo.h:16-20`)

```c
typedef struct geoArray {
    struct geoPoint *array;  /* Dynamic array of geoPoint */
    size_t buckets;          /* Allocated capacity */
    size_t used;             /* Number of elements in use */
} geoArray;
```

**Geohash Types** (from `deps/geohash-int/geohash.h` and `geohash_helper.h`)

| Type | Description |
|------|-------------|
| `GeoHashBits` | `{uint64_t bits, uint8_t step}` -- Geohash value and precision (number of bisection steps). Max step = 26, giving 52-bit precision. |
| `GeoHashFix52Bits` | `uint64_t` -- A geohash value aligned to 52 bits (left-shifted). Used as sorted set score. |
| `GeoHashRange` | `{double min, double max}` -- A coordinate range (for longitude or latitude). |
| `GeoHashArea` | `{GeoHashBits hash, GeoHashRange longitude, GeoHashRange latitude}` -- The bounding box for a geohash value. |
| `GeoHashNeighbors` | `{GeoHashBits north, east, west, south, north_east, south_east, north_west, south_west}` -- The 8 neighboring geohash cells. |
| `GeoHashRadius` | `{GeoHashBits hash, GeoHashArea area, GeoHashNeighbors neighbors}` -- Complete search region info. |

**Coordinate limits** (defined in `geohash.h:50-53`)

| Constant | Value | Meaning |
|----------|-------|---------|
| `GEO_LONG_MIN` | -180 | Minimum valid longitude |
| `GEO_LONG_MAX` | 180 | Maximum valid longitude |
| `GEO_LAT_MIN` | -85.05112878 | Minimum valid latitude (EPSG:900913 mercator limit) |
| `GEO_LAT_MAX` | 85.05112878 | Maximum valid latitude |
| `GEO_STEP_MAX` | 26 | Maximum geohash precision (52 bits = 26*2) |

### 7.3 Key API Functions

**geoArray Management:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `geoArrayCreate` | `geoArray *geoArrayCreate(void)` | Allocates an empty geoArray (NULL array, 0 buckets, 0 used). |
| `geoArrayAppend` | `geoPoint *geoArrayAppend(geoArray *ga)` | Grows the array (doubling from initial 8) and returns a pointer to the new geoPoint slot for the caller to populate. |
| `geoArrayFree` | `void geoArrayFree(geoArray *ga)` | Frees all member SDS strings, the array, and the struct itself. |

**Input Parsing Helpers:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `extractLongLatOrReply` | `int extractLongLatOrReply(client *c, robj **argv, double *xy)` | Parses longitude and latitude from two consecutive argv entries. Validates ranges. |
| `extractDistanceOrReply` | `double extractDistanceOrReply(client *c, robj **argv, double *conversion)` | Parses `<number> <unit>` from argv, returning distance in meters. Sets conversion factor for the requested unit. |
| `extractUnitOrReply` | `double extractUnitOrReply(client *c, robj *unit)` | Returns the meters-per-unit conversion factor for "m" (1), "km" (1000), "ft" (0.3048), "mi" (1609.34). |
| `decodeGeohash` | `int decodeGeohash(double bits, double *xy)` | Decodes a 52-bit geohash score back to (longitude, latitude). |
| `longLatFromMember` | `int longLatFromMember(robj *zobj, robj *member, double *xy)` | Retrieves a member's score from the zset and decodes it to coordinates. |

**Radius Search Core:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `geoAppendIfWithinRadius` | `int geoAppendIfWithinRadius(geoArray *ga, double lon, double lat, double radius, double score, sds member)` | Decodes the score to coordinates, checks if within radius using `geohashGetDistanceIfInRadiusWGS84()`, and appends to the geoArray if so. |
| `geoGetPointsInRange` | `int geoGetPointsInRange(robj *zobj, double min, double max, double lon, double lat, double radius, geoArray *ga)` | Queries the sorted set for scores in [min, max), filters by radius, and appends matching points. Supports both ziplist and skiplist encodings. |
| `scoresOfGeoHashBox` | `void scoresOfGeoHashBox(GeoHashBits hash, GeoHashFix52Bits *min, GeoHashFix52Bits *max)` | Computes the score range [min, max) that covers all coordinates within a geohash cell. The range is: hash left-shifted to 52 bits for min, and (hash+1) left-shifted for max. |
| `membersOfGeoHashBox` | `int membersOfGeoHashBox(robj *zobj, GeoHashBits hash, geoArray *ga, double lon, double lat, double radius)` | Gets all members within a single geohash box. |
| `membersOfAllNeighbors` | `int membersOfAllNeighbors(robj *zobj, GeoHashRadius n, double lon, double lat, double radius, geoArray *ga)` | Searches the center cell plus all 8 neighbor cells. Skips zero hashes and deduplicates identical neighbors (which occur with very large radii). |

**Command Handlers:**

| Handler | Signature | Description |
|---------|-----------|-------------|
| `geoaddCommand` | `void geoaddCommand(client *c)` | Encodes coordinates to 52-bit geohash scores, then delegates to ZADD. Builds a synthetic argv for ZADD with encoded scores. |
| `georadiusGeneric` | `void georadiusGeneric(client *c, int flags)` | Unified radius search for GEORADIUS, GEORADIUSBYMEMBER, and their _RO variants. Flags: RADIUS_COORDS, RADIUS_MEMBER, RADIUS_NOSTORE. Supports WITHDIST, WITHHASH, WITHCOORD, ASC/DESC, COUNT, STORE, STOREDIST options. |
| `geohashCommand` | `void geohashCommand(client *c)` | Returns 11-character standard geohash strings. Decodes from Redis's internal coordinate range (-85.05 to 85.05 latitude) and re-encodes using standard range (-90 to 90). |
| `geoposCommand` | `void geoposCommand(client *c)` | Returns [longitude, latitude] arrays for member positions. |
| `geodistCommand` | `void geodistCommand(client *c)` | Returns distance between two members using `geohashGetDistance()` (Haversine formula), in the requested unit. |

### 7.4 Implementation Notes

- **ZSET as storage engine**: Geospatial data is stored in a regular sorted set. The score is a 52-bit geohash value (26 bisection steps, alternating longitude and latitude bits). This means standard ZSET operations (ZCARD, ZREM, ZRANK) work transparently on geo data. The geohash encoding interleaves bits: the MSBs represent the coarse region, providing spatial locality -- nearby points have similar scores.
- **Radius search algorithm**: The search uses a two-phase approach:
  1. **Geohash approximation**: `geohashGetAreasByRadiusWGS84()` computes the geohash cell and its 8 neighbors that cover the radius + bounding box. The step count (precision) is estimated based on the radius: larger radii use fewer steps (coarser cells).
  2. **Score range scanning**: For each of the 9 cells, `scoresOfGeoHashBox()` computes the score range [min, max) and the sorted set is queried via `geoGetPointsInRange()`.
  3. **Distance filtering**: Each candidate is checked with `geohashGetDistanceIfInRadiusWGS84()` (Haversine formula) to filter out points that are in the bounding box but outside the circle.
- **Neighbor deduplication**: When the radius is very large (thousands of km), adjacent geohash neighbors can resolve to the same cell. The `last_processed` tracking in `membersOfAllNeighbors()` prevents duplicate processing.
- **STORE/STOREDIST options**: Results can be stored to a new sorted set key. STORE saves the original geohash scores; STOREDIST saves the computed distances as scores.
- **Geohash string output**: The GEOHASH command outputs standard 11-character base32 geohash strings (using alphabet: "0123456789bcdefghjkmnpqrstuvwxyz"). Because Redis uses a narrower latitude range (-85.05 to 85.05) internally than standard geohash (-90 to 90), the coordinates are decoded and re-encoded with standard ranges before output.
- **Distance precision**: Distances are formatted with 4 decimal places (`addReplyDoubleDistance`), providing millimeter-level accuracy for small distances while keeping output manageable for kilometer-scale measurements.

### 7.5 Relationships

- **Uses `t_zset.c`**: All geo data is stored in sorted sets. Uses `zsetScore()`, `zslFirstInRange()`, `zzlFirstInRange()`, `zslInsert()`, `zaddCommand()`, and `zsetConvertToZiplistIfNeeded()`.
- **Uses `deps/geohash-int/`**: External geohash library providing coordinate encoding/decoding, neighbor computation, bounding box estimation, and Haversine distance calculation.
- **Uses `adlist.c`**: For managing dynamic geoArray growth (though implemented with manual realloc).
- **Uses `sds.c`**: Member strings are SDS.
- **Connected to `db.c`**: Key lookup via `lookupKeyReadOrReply`. Key setting via `setKey()`.
- **Connected to `notify.c`**: Emits notification events for STORE/STOREDIST operations.

---

## 8. Bit Operations (`bitops.c`)

### 8.1 Purpose

Implements Redis's bit-oriented commands operating on string values as bitmaps:
SETBIT, GETBIT, BITCOUNT, BITOP, BITPOS, and BITFIELD. These commands treat
Redis strings as arbitrarily large bit arrays (up to 512 MB = 2^32 bits),
enabling compact storage of boolean flags, counters, and bit-level data
structures.

### 8.2 Key Data Structures

**`bitfieldOp`** (defined in `bitops.c:894-901`)

```c
struct bitfieldOp {
    uint64_t offset;    /* Bit offset in the bitmap */
    int64_t i64;        /* Value for SET or increment for INCRBY */
    int opcode;         /* BITFIELDOP_GET (0), BITFIELDOP_SET (1), BITFIELDOP_INCRBY (2) */
    int owtype;         /* Overflow type: BFOVERFLOW_WRAP (0), BFOVERFLOW_SAT (1), BFOVERFLOW_FAIL (2) */
    int bits;           /* Width of the integer field in bits (1-64 for signed, 1-63 for unsigned) */
    int sign;           /* 1 = signed (i16), 0 = unsigned (u8) */
};
```

**Bit operation type constants:**

| Constant | Value | Operation |
|----------|-------|-----------|
| `BITOP_AND` | 0 | Bitwise AND |
| `BITOP_OR` | 1 | Bitwise OR |
| `BITOP_XOR` | 2 | Bitwise XOR |
| `BITOP_NOT` | 3 | Bitwise NOT (only one source key) |

**Overflow handling for BITFIELD:**

| Constant | Value | Meaning |
|----------|-------|---------|
| `BFOVERFLOW_WRAP` | 0 | Wrap around (unsigned: mod 2^bits, signed: two's complement wrapping) |
| `BFOVERFLOW_SAT` | 1 | Saturation (clip to min/max representable value) |
| `BFOVERFLOW_FAIL` | 2 | Fail (do not write, return NULL on overflow) |

### 8.3 Key API Functions

**Population Count (Popcount):**

| Function | Signature | Description |
|----------|-----------|-------------|
| `redisPopcount` | `size_t redisPopcount(void *s, long count)` | Counts set bits using a 256-entry lookup table for unaligned bytes, then processes aligned 32-bit words in batches of 7 (28 bytes at a time) using bitwise parallel addition: subtract mask, pair-wise sum, 4-bit accumulation, multiply to sum into top byte. Handles up to 512 MB. |

**Bit Position Search:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `redisBitpos` | `long redisBitpos(void *s, unsigned long count, int bit)` | Finds the first occurrence of `bit` (0 or 1). Skips aligned words matching skipval using word-at-a-time comparison. Handles trailing bytes by loading into a padded word and scanning bit by bit. Returns -1 if searching for 1 and none found (assumes right-padding with zeros for 0 search). |

**Arbitrary-Width Bitfield Access:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `setUnsignedBitfield` | `void setUnsignedBitfield(unsigned char *p, uint64_t offset, uint64_t bits, uint64_t value)` | Sets an unsigned integer of `bits` width at `offset`. Uses big-endian bit ordering (bit 0 = MSB of first byte). Processes bit by bit for generality. |
| `setSignedBitfield` | `void setSignedBitfield(unsigned char *p, uint64_t offset, uint64_t bits, int64_t value)` | Sets a signed integer via two's complement conversion to unsigned, then `setUnsignedBitfield()`. |
| `getUnsignedBitfield` | `uint64_t getUnsignedBitfield(unsigned char *p, uint64_t offset, uint64_t bits)` | Reads an unsigned integer field. Uses big-endian bit ordering. |
| `getSignedBitfield` | `int64_t getSignedBitfield(unsigned char *p, uint64_t offset, uint64_t bits)` | Reads a signed integer field with two's complement sign extension. |

**Overflow Detection:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `checkUnsignedBitfieldOverflow` | `int checkUnsignedBitfieldOverflow(uint64_t value, int64_t incr, uint64_t bits, int owtype, uint64_t *limit)` | Checks if value+incr overflows an unsigned field. Returns 1 for overflow, -1 for underflow, 0 for OK. If limit is non-NULL, sets it to the result for WRAP/SAT modes. |
| `checkSignedBitfieldOverflow` | `int checkSignedBitfieldOverflow(int64_t value, int64_t incr, uint64_t bits, int owtype, int64_t *limit)` | Same for signed fields. Handles two's complement wrapping and saturation. |

**Bitmap Access Helpers:**

| Function | Signature | Description |
|----------|-----------|-------------|
| `getBitOffsetFromArgument` | `int getBitOffsetFromArgument(client *c, robj *o, size_t *offset, int hash, int bits)` | Parses bit offset from command argument. Supports `#<offset>` prefix for BITFIELD (multiplies by `bits`). Enforces 512 MB limit. |
| `getBitfieldTypeFromArgument` | `int getBitfieldTypeFromArgument(client *c, robj *o, int *sign, int *bits)` | Parses field type specifier like "i16" or "u8". Validates: signed up to 64 bits, unsigned up to 63 bits (u64 unsupported due to reply protocol limits). |
| `lookupStringForBitCommand` | `robj *lookupStringForBitCommand(client *c, size_t maxbit)` | Creates or expands a string to accommodate up to `maxbit`. Pads with zeros if growing. Returns NULL and sends error if wrong type. |
| `getObjectReadOnlyString` | `unsigned char *getObjectReadOnlyString(robj *o, long *len, char *llbuf)` | Returns pointer to string bytes, handling both SDS-encoded and integer-encoded strings (converting integer to string in llbuf). |

**Command Handlers:**

| Handler | Signature | Description |
|---------|-----------|-------------|
| `setbitCommand` | `void setbitCommand(client *c)` | Sets or clears a single bit. Returns the original bit value. |
| `getbitCommand` | `void getbitCommand(client *c)` | Returns the value of a single bit (0 or 1). |
| `bitcountCommand` | `void bitcountCommand(client *c)` | Counts set bits in the whole string or a byte range. Supports negative indexes. |
| `bitopCommand` | `void bitopCommand(client *c)` | Performs bitwise AND/OR/XOR/NOT across source keys, storing result in target key. Uses fast path for aligned word operations when minlen >= 4*sizeof(long) and numkeys <= 16. |
| `bitposCommand` | `void bitposCommand(client *c)` | Finds the first bit set to 0 or 1 within an optional byte range. For explicit end ranges searching for 0, returns -1 if no 0 found within the range (no right-padding assumption). |
| `bitfieldCommand` | `void bitfieldCommand(client *c)` | Processes a sequence of GET, SET, and INCRBY subcommands on arbitrary-width integer fields. Supports OVERFLOW mode toggling (WRAP/SAT/FAIL). Returns an array of results, one per subcommand. |

### 8.4 Implementation Notes

- **Bit ordering convention**: Redis uses big-endian bit ordering within bytes. Bit 0 is the most significant bit (0x80) of the first byte. This applies consistently to SETBIT, GETBIT, BITFIELD, and BITPOS. For example, `SETBIT key 7 1` sets the LSB of the first byte.
- **512 MB string limit**: The maximum bit offset is limited to 512 MB (2^32 bits), enforced in `getBitOffsetFromArgument()`. For BITFIELD, offsets can span beyond this if the value extends past the 512 MB boundary -- `lookupStringForBitCommand()` creates space up to the farthest bit touched.
- **Popcount optimization**: `redisPopcount()` uses a three-tier strategy:
  1. Byte-by-byte with a 256-entry lookup table for unaligned bytes
  2. Word-by-word using parallel bit counting (the classic `v = v - ((v >> 1) & 0x55555555)` pattern) processing 7 words (28 bytes) per iteration
  3. Byte-by-byte for remaining trailing bytes
- **BITOP fast path**: When all input strings are at least `4*sizeof(unsigned long)` bytes long and there are at most 16 source keys, BITOP unrolls the operation by processing 4 words per iteration. The source pointers are stored in a `unsigned long* lp[16]` array and advanced together. Result is initially copied from the first source key, then the remaining keys are combined.
- **BITFIELD overflow semantics**: Three overflow modes:
  - **WRAP**: Unsigned values wrap modulo 2^bits. Signed values use two's complement wrapping.
  - **SAT**: Values are clipped to the representable range [0, 2^bits-1] for unsigned and [-2^(bits-1), 2^(bits-1)-1] for signed.
  - **FAIL**: If overflow would occur, the operation is not performed and NULL is returned for that subcommand.
- **BITFIELD GET copy-buffer trick**: For GET operations, up to 9 bytes are copied to a local zero-initialized buffer. The field is extracted from this buffer (zero-padded on both sides) rather than directly from the string, allowing safe access to bits spanning the end of the string. The offset is adjusted to be relative to the copied buffer's start.
- **BITFIELD u64 limitation**: 64-bit unsigned integers are not supported because Redis's reply protocol cannot represent values greater than INT64_MAX. Signed 64-bit integers (i64) are allowed.
- **Integer-encoded strings**: `getObjectReadOnlyString()` handles the case where a Redis string is stored as an integer encoding (OBJ_ENCODING_INT). It converts the integer to a string representation in a stack-allocated buffer (`llbuf`), avoiding heap allocation.

### 8.5 Relationships

- **Uses `sds.c`**: String values for bitmaps. `sdsgrowzero()` expands and zero-fills.
- **Connected to `db.c`**: `lookupKeyWrite()`, `lookupKeyRead()`, `dbAdd()`, `dbUnshareStringValue()`.
- **Connected to `notify.c`**: SETBIT and BITFIELD emit keyspace notification events.
- **Connected to `t_string.c`**: Bit manipulation builds on string values (OBJ_STRING type).

---

## 9. Keyspace Notifications (`notify.c`)

### 9.1 Purpose

Implements Redis keyspace notifications, a feature that allows clients to
subscribe to Pub/Sub channels to receive real-time events about keyspace
changes (e.g., key creation, deletion, expiration, eviction). Notifications
are emitted as either keyspace events (channel: `__keyspace@<db>__:<key>`,
message: `<event>`) or keyevent events (channel: `__keyevent@<db>__:<event>`,
message: `<key>`).

### 9.2 Key Data Structures

No custom data structures. Uses the existing Pub/Sub infrastructure.

**Notification flag constants** (defined in `server.h:428-438`):

| Constant | Char | Bit | Scope |
|----------|------|-----|-------|
| `NOTIFY_KEYSPACE` | K | 0 | Enable `__keyspace@<db>__:<key>` channel notifications |
| `NOTIFY_KEYEVENT` | E | 1 | Enable `__keyevent@<db>__:<event>` channel notifications |
| `NOTIFY_GENERIC` | g | 2 | Generic commands (DEL, RENAME, etc.) |
| `NOTIFY_STRING` | $ | 3 | String commands |
| `NOTIFY_LIST` | l | 4 | List commands |
| `NOTIFY_SET` | s | 5 | Set commands |
| `NOTIFY_HASH` | h | 6 | Hash commands |
| `NOTIFY_ZSET` | z | 7 | Sorted set commands |
| `NOTIFY_EXPIRED` | x | 8 | Key expiration events |
| `NOTIFY_EVICTED` | e | 9 | Key eviction events (maxmemory) |
| `NOTIFY_ALL` | A | -- | All type flags OR'd together |

**Server field:**

| Field | Type | Description |
|-------|------|-------------|
| `server.notify_keyspace_events` | `int` | Bitwise OR of NOTIFY_* flags. Configured via `notify-keyspace-events` config directive. |

### 9.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `keyspaceEventsStringToFlags` | `int keyspaceEventsStringToFlags(char *classes)` | Parses a configuration string (e.g., "KElg") into a bitwise OR of NOTIFY_* flags. Returns -1 for invalid characters. |
| `keyspaceEventsFlagsToString` | `sds keyspaceEventsFlagsToString(int flags)` | Converts flags back to a human-readable string for CONFIG GET. Returns SDS string (caller must sdsfree). |
| `notifyKeyspaceEvent` | `void notifyKeyspaceEvent(int type, char *event, robj *key, int dbid)` | The single API function. If `server.notify_keyspace_events & type` is non-zero, publishes two notifications: (1) `__keyspace@<db>__:<key>` with message `event`, and (2) `__keyevent@<db>__:<event>` with message `key`. Each channel type is gated by NOTIFY_KEYSPACE and NOTIFY_KEYEVENT respectively. |

### 9.4 Implementation Notes

- **Two notification channels**: Every key event generates two potential notifications:
  - **Key-space**: Channel `__keyspace@0__:mykey`, message `set`. Tells you what happened to a specific key.
  - **Key-event**: Channel `__keyevent@0__:set`, message `mykey`. Tells you which keys were affected by a specific event.
- **Channel naming convention**: Channels use the pattern `__<prefix>@<dbid>__:<suffix>`. The dbid is the numeric database ID. The prefix is "keyspace" or "keyevent". The suffix is the key name or event name.
- **Lightweight gate**: The function immediately returns if `server.notify_keyspace_events & type` is zero, meaning notifications for that event class are disabled. This makes it cheap to sprinkle `notifyKeyspaceEvent()` calls throughout the codebase.
- **Pub/Sub based**: Notifications use the existing Pub/Sub mechanism via `pubsubPublishMessage()`. This means they are only delivered to subscribed clients; there is no persistent event log.
- **Configuration string format**: The `notify-keyspace-events` config directive uses a string where each character represents a flag: K, E, g, $, l, s, h, z, x, e, A. For example, "KEl" enables keyspace + keyevent notifications for list operations. An empty string disables all notifications.

### 9.5 Relationships

- **Uses `pubsub.c`**: Calls `pubsubPublishMessage()` to deliver notifications.
- **Uses `sds.c`**: Channel name construction.
- **Connected to `db.c`**: Called by data-modification functions throughout.
- **Connected to `config.c`**: The `notify-keyspace-events` config directive is parsed by `keyspaceEventsStringToFlags()`.
- **Connected to all data type modules**: `t_string.c`, `t_list.c`, `t_set.c`, `t_hash.c`, `t_zset.c`, `hyperloglog.c`, `geo.c`, `sort.c`, `bitops.c` all call `notifyKeyspaceEvent()` when modifying keys.

---

## 10. Partial Quicksort (`pqsort.h` + `pqsort.c`)

### 10.1 Purpose

Provides a modified version of the Bentley-McIlroy quicksort that supports
partial sorting of ranges. Unlike standard quicksort which sorts the entire
array, `pqsort` only guarantees that elements within a specified range
`[lrange, rrange]` are in their final sorted positions. Elements outside this
range are approximately partitioned but not fully sorted. This optimization
is used by the SORT command when both BY and LIMIT are specified: only the
requested page of results needs to be fully sorted.

### 10.2 Key Data Structures

No custom data structures. The function operates on a generic memory array with:
- `void *a` -- base pointer
- `size_t n` -- number of elements
- `size_t es` -- element size
- `int (*cmp)(const void *, const void *)` -- comparator
- `size_t lrange` -- left range index (inclusive)
- `size_t rrange` -- right range index (inclusive)

### 10.3 Key API Functions

| Function | Signature | Description |
|----------|-----------|-------------|
| `pqsort` | `void pqsort(void *a, size_t n, size_t es, int (*cmp)(const void *, const void *), size_t lrange, size_t rrange)` | Public entry point. Converts (lrange, rrange) from element indices to byte pointers and calls `_pqsort()`. |
| `_pqsort` (static) | `static void _pqsort(void *a, size_t n, size_t es, int (*cmp)(const void *, const void *), void *lrange, void *rrange)` | The recursive quicksort implementation with range-skipping optimization. |
| `med3` (static inline) | `static inline char *med3(char *a, char *b, char *c, int (*cmp)(const void *, const void *))` | Median-of-three selection for pivot. |
| `swapfunc` (static inline) | `static inline void swapfunc(char *a, char *b, size_t n, int swaptype)` | Swaps `n` bytes between two memory regions, using word-size swaps for aligned, element-size-aligned data, or byte-by-byte otherwise. |

### 10.4 Implementation Notes

- **Based on NetBSD libc qsort**: Derived from the Bentley-McIlroy quicksort implementation in NetBSD, which is known for its robustness. The modification adds the ability to skip sorting subranges that fall entirely outside the region of interest.
- **Range skipping**: After partitioning around the pivot, the algorithm checks if the left subrange or right subrange overlap with `[lrange, rrange]`:
  ```c
  void *_l = a, *_r = ((unsigned char*)a)+r-1;
  if (!((lrange < _l && rrange < _l) ||
        (lrange > _r && rrange > _r)))
      _pqsort(a, r / es, es, cmp, lrange, rrange);
  ```
  If the subrange is completely disjoint from the requested range, it is skipped entirely. This is the key optimization over standard qsort.
- **Pivot selection**: Uses median-of-three for n > 7. For n > 40, uses Tukey's ninther (median of three medians). The pivot is swapped to the start of the partition before scanning.
- **Three-way partitioning**: The algorithm partitions elements into: less than pivot, equal to pivot, and greater than pivot. Equal elements are moved to the edges during scanning and swapped to the middle afterward. This avoids quadratic behavior on arrays with many duplicates.
- **Tail recursion elimination**: The larger partition is processed recursively, and the smaller one is handled by adjusting `a` and `n` and jumping back to the top (`goto loop`), saving stack space.
- **Insertion sort fallback**: For n < 7, insertion sort is used directly.
- **In `sort.c`**: `pqsort()` is used instead of `qsort()` when a BY pattern AND a LIMIT are present. This prevents unnecessary full sorting of the entire vector when only the LIMIT range needs to be in order.

### 10.5 Relationships

- **Used by `sort.c`**: Called when both BY and LIMIT options are specified for the SORT command.
- **Uses standard `<sys/types.h>`, `<errno.h>`, `<stdlib.h>`**: No Redis-specific dependencies. This module is a general-purpose utility.

---

## Cross-Module Reference Table

| Module | Uses | Used By |
|--------|------|---------|
| `pubsub.c` | dict.c, adlist.c, object.c, sds.c | notify.c, networking.c |
| `multi.c` | adlist.c, dict.c, object.c | db.c, networking.c, scripting.c, aof.c, replication.c |
| `blocked.c` | ae.c, networking.c | t_list.c, replication.c, db.c |
| `sort.c` | pqsort.c, adlist.c, t_list.c, t_set.c, t_zset.c, t_hash.c | db.c, notify.c |
| `scripting.c` | sha1.c, rand.c, dict.c, sds.c, anet.c, lua | multi.c, networking.c, db.c, ae.c, cluster.c, replication.c |
| `hyperloglog.c` | sds.c | db.c, object.c, notify.c |
| `geo.c` | t_zset.c, deps/geohash-int/ | db.c, notify.c |
| `bitops.c` | sds.c | db.c, notify.c, t_string.c |
| `notify.c` | pubsub.c, sds.c | db.c, config.c, t_*.c, sort.c, hyperloglog.c, geo.c, bitops.c |
| `pqsort.c` | (stdlib only) | sort.c |
