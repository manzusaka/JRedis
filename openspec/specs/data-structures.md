# Redis 3.x Core Data Structures -- Architectural Documentation

This document describes the foundational data structures that underpin Redis 3.x. Each module is self-contained and designed for a specific purpose, but they interoperate to form the backbone of Redis's memory-efficient, high-performance design.

---

## Table of Contents

1. [Simple Dynamic Strings (SDS)](#1-simple-dynamic-strings-sds)
2. [zmalloc -- Memory Allocation Wrappers](#2-zmalloc----memory-allocation-wrappers)
3. [dict -- Hash Table](#3-dict----hash-table)
4. [adlist -- Doubly Linked List](#4-adlist----doubly-linked-list)
5. [ziplist -- Compressed List](#5-ziplist----compressed-list)
6. [quicklist -- Linked List of Ziplists](#6-quicklist----linked-list-of-ziplists)
7. [intset -- Sorted Integer Set](#7-intset----sorted-integer-set)
8. [zipmap -- Compressed Hash Map](#8-zipmap----compressed-hash-map)
9. [Cross-Cutting Relationships](#9-cross-cutting-relationships)

---

## 1. Simple Dynamic Strings (SDS)

**Files:** `sds.h`, `sds.c`

### Purpose

SDS is a C dynamic string library designed to replace `char*` for all string
usage inside Redis. It solves the following problems with raw C strings:

- **O(1) length retrieval**: C strings require O(n) `strlen()`. SDS stores the
  length in a header prepended to the character buffer.
- **Binary safety**: C strings are null-terminated and cannot contain `\0`.
  SDS is binary-safe because the length is explicitly stored; the embedded
  null terminator exists only for C library compatibility.
- **Pre-allocation for appends**: SDS uses an exponential pre-allocation
  strategy to amortize the cost of repeated concatenations (a frequent
  operation in Redis protocol handling).
- **No buffer overflows**: SDS functions check buffer capacity before writing.

SDS is used everywhere in Redis: keys, values, command arguments, client
buffers, script source, AOF buffers, replication streams, log lines, and
configuration strings all use SDS.

### Key Data Structures

The SDS string is defined as `typedef char *sds`. The actual character pointer
points to `buf[]` inside a header struct that lives immediately before the
pointer in memory. There are five header types, selected at creation time based
on the string length:

```
struct __attribute__ ((__packed__)) sdshdr5 {
    unsigned char flags;  // 3 lsb = type, 5 msb = string length (max 31)
    char buf[];
};
struct __attribute__ ((__packed__)) sdshdr8 {
    uint8_t len;          // current string length
    uint8_t alloc;        // total allocated capacity (excluding header and \0)
    unsigned char flags;  // 3 lsb = type, 5 unused bits
    char buf[];
};
```

`sdshdr16`, `sdshdr32`, and `sdshdr64` follow the same pattern with
`uint16_t`, `uint32_t`, and `uint64_t` for `len` and `alloc` respectively.

Type constants:
- `SDS_TYPE_5` (0): up to 31 bytes -- used only for small, static strings; has no `alloc` field.
- `SDS_TYPE_8` (1): up to 255 bytes.
- `SDS_TYPE_16` (2): up to 65,535 bytes.
- `SDS_TYPE_32` (3): up to 4,294,967,295 bytes.
- `SDS_TYPE_64` (4): up to 18 exabytes.

The `flags` byte is always at `s[-1]` (one byte before the user-facing
pointer). The lower 3 bits of `flags` encode the type; the remaining 5 bits
are unused for types 8-64, but for type 5 they encode the length directly.

**Critical memory layout invariant:** The header is stored *before* the
character buffer. Given `sds s` pointing to user data, `s[-1]` is the flags
byte, and `s - sizeof(sdshdrN)` is the start of the header. This allows
computation of the header address with:
```c
#define SDS_HDR(T,s) ((struct sdshdr##T *)((s)-(sizeof(struct sdshdr##T))))
```

All structs are `__attribute__((__packed__))` to ensure deterministic layout
across compilers and to avoid padding between fields.

### Key API Functions

| Function | Purpose |
|---|---|
| `sdsnewlen(const void *init, size_t initlen)` | Create SDS from binary-safe buffer |
| `sdsnew(const char *init)` | Create SDS from C string |
| `sdsempty()` | Create zero-length SDS |
| `sdsdup(const sds s)` | Duplicate an SDS |
| `sdsfree(sds s)` | Free SDS (no-op on NULL) |
| `sdslen(sds s)` | O(1) length via inline function dispatching on type |
| `sdsavail(sds s)` | Free space available = `alloc - len` |
| `sdsMakeRoomFor(sds s, size_t addlen)` | Ensure at least `addlen` free bytes; uses exponential growth |
| `sdsIncrLen(sds s, int incr)` | Update length after manual write (enables zero-copy I/O) |
| `sdscatlen(sds s, const void *t, size_t len)` | Append binary data |
| `sdscpylen(sds s, const char *t, size_t len)` | Overwrite with binary data |
| `sdstrim(sds s, const char *cset)` | Strip characters from both ends |
| `sdsrange(sds s, int start, int end)` | In-place substring extraction |
| `sdscmp(const sds s1, const sds s2)` | Binary comparison via `memcmp` |
| `sdssplitlen(const char *s, int len, const char *sep, int seplen, int *count)` | Split by separator |
| `sdssplitargs(const char *line, int *argc)` | Parse quoted command arguments (Redis protocol) |
| `sdscatprintf(sds s, const char *fmt, ...)` | Formatted append via `vsnprintf` |
| `sdscatfmt(sds s, const char *fmt, ...)` | Faster formatted append using custom format specifiers (`%s`, `%S`, `%i`, `%I`, `%u`, `%U`) |
| `sdsfromlonglong(long long value)` | Fast integer-to-SDS conversion |
| `sdsRemoveFreeSpace(sds s)` | Shrink allocation to exact length |
| `sdsAllocSize(sds s)` | Total allocation size including header, data, free space, and null terminator |

Inline accessors (macros/inline functions): `sdslen`, `sdsavail`, `sdssetlen`,
`sdsinclen`, `sdsalloc`, `sdssetalloc` -- all dispatch via `switch` on the
type bits to access the correct header width.

### Implementation Notes

**Pre-allocation strategy:** In `sdsMakeRoomFor()`, when the new required
length is less than `SDS_MAX_PREALLOC` (1 MB), the buffer size is doubled.
Above 1 MB, `SDS_MAX_PREALLOC` (1 MB) is added to avoid excessive waste. This
is the classic exponential-backoff-with-cap pattern.

**Type promotion on growth:** If a string grows beyond its type's capacity,
`sdshdr5` is explicitly avoided, and the string is promoted to type 8 or
higher. When the header type changes, a full `malloc + memcpy` is performed
(instead of `realloc`) because the header size differs.

**Zero-copy I/O:** `sdsMakeRoomFor()` + `sdsIncrLen()` enable reading from a
file descriptor directly into the SDS buffer without an intermediate buffer:
```c
oldlen = sdslen(s);
s = sdsMakeRoomFor(s, BUFFER_SIZE);
nread = read(fd, s + oldlen, BUFFER_SIZE);
sdsIncrLen(s, nread);
```

**Custom printf:** `sdscatfmt()` provides a custom format-specifier parser
that avoids the overhead of `libc`'s `vsnprintf` for common cases like string
concatenation (`%s`, `%S`) and integer formatting (`%i`, `%I`, `%u`, `%U`).
It writes directly into the SDS buffer, growing as needed.

**Allocator abstraction:** SDS uses macros `s_malloc`, `s_realloc`, `s_free`
defined in `sdsalloc.h`, which by default map to Redis's `zmalloc` wrappers.
This allows SDS to be used independently of Redis with a custom allocator.

### Relationships

- **Used by**: Every module in Redis that deals with strings (which is nearly
  all of them).
- **Uses**: `zmalloc` (via `sdsalloc.h`) for all memory operations.
- **SDS is what dict keys and values typically point to** when storing string
  data in Redis's main hash table.

---

## 2. zmalloc -- Memory Allocation Wrappers

**Files:** `zmalloc.h`, `zmalloc.c`

### Purpose

zmalloc provides wrappers around the system allocator (`malloc`, `calloc`,
`realloc`, `free`) with three critical additions:

1. **Total memory tracking**: A global `used_memory` counter tracks total
   bytes allocated through zmalloc. This powers the Redis `INFO memory`
   command and enables memory-based eviction policies (maxmemory).
2. **Pluggable allocator support**: Transparent support for `tcmalloc` and
   `jemalloc` as drop-in replacements for `libc malloc`. Both provide better
   fragmentation behavior and `malloc_size()` support.
3. **OOM (Out Of Memory) handling**: A configurable OOM handler (defaulting to
   `abort()`) is called when allocation fails. This gives Redis a chance to
   log or take emergency action before crashing.

### Key Data Structures

No public data structures. Key internal state:

- `static size_t used_memory` -- total bytes currently allocated.
- `static void (*zmalloc_oom_handler)(size_t)` -- function pointer for OOM.
- `static int zmalloc_thread_safe` -- whether to use atomic/mutex updates.
- `pthread_mutex_t used_memory_mutex` -- fallback for non-atomic platforms.

### Key API Functions

| Function | Purpose |
|---|---|
| `zmalloc(size_t size)` | Allocate `size` bytes, track usage, call OOM handler on failure |
| `zcalloc(size_t size)` | Allocate and zero-initialize |
| `zrealloc(void *ptr, size_t size)` | Resize allocation, update tracking |
| `zfree(void *ptr)` | Free allocation, subtract from tracking |
| `zstrdup(const char *s)` | Duplicate a C string using zmalloc |
| `zmalloc_used_memory()` | Return total tracked memory |
| `zmalloc_set_oom_handler(void (*h)(size_t))` | Set OOM handler |
| `zmalloc_enable_thread_safeness()` | Enable atomic/mutex-based counter updates |
| `zmalloc_get_fragmentation_ratio(size_t rss)` | RSS / used_memory ratio |
| `zmalloc_get_rss()` | OS-specific RSS retrieval (Linux via `/proc/self/stat`, macOS via Mach API) |
| `zmalloc_get_private_dirty()` | Private dirty pages from `/proc/self/smaps` |
| `zmalloc_get_memory_size()` | Total physical RAM (cross-platform) |
| `zmalloc_size(void *ptr)` | Size of an allocation (via `malloc_size`, `malloc_usable_size`, or header) |
| `zlibc_free(void *ptr)` | Escape hatch: call raw `libc free()` to avoid allocator shadows |

### Implementation Notes

**Prefix header fallback:** When `HAVE_MALLOC_SIZE` is not defined (e.g.,
plain `libc malloc` without `malloc_size()`), zmalloc prepends a `size_t`
before each allocation, storing the requested size. The pointer returned to
the caller is offset past this header. `zrealloc` and `zfree` must subtract
`PREFIX_SIZE` to recover the real pointer. On Sun/Sparc, the prefix is
`sizeof(long long)` for alignment.

**Allocator macros:** When `USE_TCMALLOC` or `USE_JEMALLOC` are defined, the
`malloc`, `calloc`, `realloc`, `free` symbols are `#define`d to their
tcmalloc/jemalloc equivalents so that any direct use of these functions
(including in third-party code compiled into Redis) routes through the chosen
allocator.

**Thread-safe accounting:** Three strategies, selected at compile time:
1. `__atomic_add_fetch` / `__atomic_sub_fetch` (C11 atomics).
2. `__sync_add_and_fetch` / `__sync_sub_and_fetch` (GCC legacy atomics).
3. `pthread_mutex` (fallback for platforms without atomics).

The `update_zmalloc_stat_alloc` macro rounds sizes up to `sizeof(long)`
alignment for consistency with allocator behavior.

**RSS retrieval:**
- Linux: Parses the 24th field of `/proc/<pid>/stat`.
- macOS: Uses `task_info` Mach API (`TASK_BASIC_INFO`).
- Other: Falls back to `zmalloc_used_memory()`.

**Fragmentation ratio:** Calculated as `RSS / used_memory`. A value close to
1 indicates low fragmentation; a high value indicates the allocator is holding
onto pages that are mostly empty.

### Relationships

- **Used by**: All modules that allocate memory (dict, adlist, ziplist,
  quicklist, intset, zipmap, SDS via sdsalloc.h, and all of Redis core).
- **Provides the `zfree`, `zmalloc`, `zrealloc`, `zcalloc` symbols** that the
  rest of the codebase depends on.
- **Supports**: `INFO memory` command in Redis server core.

---

## 3. dict -- Hash Table

**Files:** `dict.h`, `dict.c`

### Purpose

dict is a generic, type-safe hash table implementation for in-memory key-value
storage. It is the single most critical data structure in Redis -- the main
keyspace database is a `dict`. It is also used for hash-type objects (`HSET`,
`HGET`), sets (`SADD`, `SREM`), and in internal subsystems (client tracking,
expiry, watched keys, Lua scripting state, sorted sets via hash+skiplist).

Key design features:
- **Incremental rehashing**: Avoids latency spikes from large resize
  operations by spreading work across multiple operations.
- **Type polymorphism**: User-provided `dictType` struct with function
  pointers for hashing, key comparison, duplication, and destruction.
- **Power-of-two sizing**: Table sizes are always powers of two, enabling
  fast indexing via bitwise AND (`hash & sizemask`).
- **Chaining**: Collisions are resolved by linked list chains per bucket.
- **Cursor-based iteration (SCAN)**: Stateless cursor that survives resizes.

### Key Data Structures

```c
typedef struct dictEntry {
    void *key;
    union {
        void *val;
        uint64_t u64;
        int64_t s64;
        double d;
    } v;
    struct dictEntry *next;
} dictEntry;
```
- `key`: Pointer to the key (typically an SDS string).
- `v`: Union allowing pointer, unsigned/signed 64-bit integer, or double
  values to be stored inline without a separate allocation. This is critical
  for storing TTLs, reference counts, or scores directly.
- `next`: Pointer to next entry in the collision chain.

```c
typedef struct dictType {
    unsigned int (*hashFunction)(const void *key);
    void *(*keyDup)(void *privdata, const void *key);
    void *(*valDup)(void *privdata, const void *obj);
    int (*keyCompare)(void *privdata, const void *key1, const void *key2);
    void (*keyDestructor)(void *privdata, void *key);
    void (*valDestructor)(void *privdata, void *obj);
} dictType;
```
The `dictType` is a vtable that makes `dict` generic. Every hash table is
parameterized by one of these. Redis defines several built-in types:
`dictTypeHeapStringCopyKey`, `dictTypeHeapStrings`,
`dictTypeHeapStringCopyKeyValue`.

```c
typedef struct dictht {
    dictEntry **table;      // array of bucket pointers
    unsigned long size;     // number of buckets (power of 2)
    unsigned long sizemask; // size - 1, used for fast modulo
    unsigned long used;     // number of entries
} dictht;
```

```c
typedef struct dict {
    dictType *type;      // vtable for key/value operations
    void *privdata;      // opaque data passed to type callbacks
    dictht ht[2];        // two tables for incremental rehashing
    long rehashidx;      // -1 = no rehashing; >=0 = rehashing, index of next bucket to migrate
    int iterators;       // number of safe iterators currently active
} dict;
```

The `ht[0]` / `ht[1]` duality is the core of incremental rehashing. During
normal operation, only `ht[0]` is active. When a resize is triggered,
`ht[1]` is allocated and `rehashidx` is set to 0. Each subsequent insert,
delete, or lookup may migrate a few buckets from `ht[0]` to `ht[1]`.

```c
typedef struct dictIterator {
    dict *d;
    long index;
    int table, safe;
    dictEntry *entry, *nextEntry;
    long long fingerprint;   // for misuse detection on unsafe iterators
} dictIterator;
```

- Safe iterators (increment `d->iterators`): Allow modifications during
  iteration. They block rehashing (`_dictRehashStep` checks `iterators == 0`).
- Unsafe iterators: Use a 64-bit fingerprint that is checked on release to
  detect forbidden modifications.

### Key API Functions

| Function | Purpose |
|---|---|
| `dictCreate(dictType *type, void *privDataPtr)` | Allocate and initialize a new dict |
| `dictAdd(dict *d, void *key, void *val)` | Add key-value; returns error if key exists |
| `dictAddRaw(dict *d, void *key)` | Low-level add: returns dictEntry before value is set (for inline integer/double values) |
| `dictReplace(dict *d, void *key, void *val)` | Add or overwrite; safe for reference counting |
| `dictReplaceRaw(dict *d, void *key)` | Find existing entry or add new one |
| `dictDelete(dict *d, const void *key)` | Remove entry (calls destructors) |
| `dictDeleteNoFree(dict *d, const void *key)` | Remove entry without calling destructors (for moving entries) |
| `dictFind(dict *d, const void *key)` | Look up by key |
| `dictFetchValue(dict *d, const void *key)` | Convenience: look up and return value pointer |
| `dictRelease(dict *d)` | Free entire dict and all entries |
| `dictResize(dict *d)` | Shrink to minimal size (~used) |
| `dictExpand(dict *d, unsigned long size)` | Trigger rehashing to target size |
| `dictRehash(dict *d, int n)` | Migrate up to `n` buckets; returns 1 if more work remains |
| `dictRehashMilliseconds(dict *d, int ms)` | Rehash for a bounded time window (used in serverCron) |
| `dictGetIterator(dict *d)` | Create unsafe iterator |
| `dictGetSafeIterator(dict *d)` | Create safe iterator (blocks rehashing) |
| `dictNext(dictIterator *iter)` | Advance iterator, return next entry |
| `dictReleaseIterator(dictIterator *iter)` | Free iterator; for unsafe iterators, validates fingerprint |
| `dictGetRandomKey(dict *d)` | Return random entry (for sampling/eviction) |
| `dictGetSomeKeys(dict *d, dictEntry **des, unsigned int count)` | Sample up to `count` entries, faster than repeated random selection |
| `dictScan(dict *d, unsigned long v, dictScanFunction *fn, void *privdata)` | Cursor-based iteration (SCAN command) |
| `dictEmpty(dict *d, void(callback)(void*))` | Clear all entries |
| `dictEnableResize()` / `dictDisableResize()` | Global toggle to inhibit resizing during `fork()` (copy-on-write safety) |
| `dictGenHashFunction(const void *key, int len)` | MurmurHash2, 32-bit |
| `dictGenCaseHashFunction(const unsigned char *buf, int len)` | Case-insensitive djb2 variant |

### Implementation Notes

**Incremental rehashing:** When a resize is needed, `dictExpand` allocates
`ht[1]` and sets `rehashidx = 0`. On each subsequent operation, `_dictRehashStep`
calls `dictRehash(d, 1)` to migrate one non-empty bucket (or skip up to 10
empty buckets). This prevents any single operation from blocking on a full
O(n) migration. Background rehashing (up to 1ms per `serverCron` tick) is done
via `dictRehashMilliseconds`.

**Resize policy:** Controlled by the global `dict_can_resize`. During
`fork()` (BGSAVE/BGREWRITEAOF), resizing is disabled to avoid unnecessary
copy-on-write page faults. However, if the load factor exceeds
`dict_force_resize_ratio` (5), expansion is still allowed. The table expands
when `used >= size` (load factor >= 1) and shrinks when `used * 100 / size <
10` (via `htNeedsResize` in server code).

**MurmurHash2:** The default hash function. Seed is configurable via
`dictSetHashFunctionSeed`. The seed is initialized from `time()` and `getpid()`
at startup, mitigating hash-collision DoS attacks.

**dictAddRaw pattern:** For storing non-pointer values in the value union
(integers, doubles), `dictAddRaw` returns the entry before value assignment:
```c
entry = dictAddRaw(d, key);
if (entry) dictSetSignedIntegerVal(entry, 1000);
```

**SCAN algorithm (reverse-bit cursor):** `dictScan` uses a reverse-bit
increment cursor. This ensures that when the hash table resizes during
iteration, no elements are missed (some may be returned multiple times). The
algorithm:
1. Reverse the bits of the cursor.
2. Increment.
3. Reverse the bits back.

This causes iteration to proceed in higher-order bits first, which makes the
cursor robust against changes in table size. When two tables exist
(rehashing), the smaller table is iterated first, then the corresponding
expanded slots in the larger table.

### Relationships

- **Used by**: Redis core for the main keyspace database (`server.db[i].dict`
  and `server.db[i].expires`), hash-type objects, set-type objects (when the
  set is not an intset), sorted set dict, and many internal subsystems.
- **Uses**: `zmalloc` for all allocations.
- **Keys/values are typically**: `sds` strings, `robj*`, or raw pointers.
- **The dictType abstraction** allows the same hash table code to manage
  heterogeneous key/value types with appropriate semantics.

---

## 4. adlist -- Doubly Linked List

**Files:** `adlist.h`, `adlist.c`

### Purpose

adlist is a generic doubly linked list implementation. It is used in Redis
wherever order-preserving sequential access is needed, notably:

- **Lists**: The `LPUSH`/`RPUSH`/`LRANGE` commands when the list is small
  (before switching to quicklist in Redis 3.2+).
- **Publish/Subscribe**: Each channel's subscriber list is an adlist.
- **Client output buffers**: Pending replies are queued in adlists.
- **Event-driven hooks**: `beforeSleep` event handlers.
- **Monitoring**: `MONITOR` client list.
- **Slow log**: Ring-buffer implemented as an adlist.
- **Cluster gossip**: Known nodes in cluster bus.

### Key Data Structures

```c
typedef struct listNode {
    struct listNode *prev;
    struct listNode *next;
    void *value;
} listNode;
```
Simple doubly-linked node with opaque `void *value`.

```c
typedef struct list {
    listNode *head;
    listNode *tail;
    void *(*dup)(void *ptr);   // copy constructor
    void (*free)(void *ptr);   // destructor
    int (*match)(void *ptr, void *key);  // equality predicate
    unsigned long len;         // O(1) length
} list;
```
The three function pointers make the list type-aware. When set, `dup` is used
by `listDup()` to deep-copy values; `free` is used by `listRelease()` and
`listDelNode()` to free values; `match` is used by `listSearchKey()` to
compare values.

```c
typedef struct listIter {
    listNode *next;
    int direction;  // AL_START_HEAD (0) or AL_START_TAIL (1)
} listIter;
```
Very simple iterator: just a pointer to the next node and a direction.

### Key API Functions

| Function | Purpose |
|---|---|
| `listCreate()` | Allocate and initialize empty list |
| `listRelease(list *list)` | Free list and all nodes (calls `free` on values if set) |
| `listAddNodeHead(list *list, void *value)` | Prepend value |
| `listAddNodeTail(list *list, void *value)` | Append value |
| `listInsertNode(list *list, listNode *old, void *value, int after)` | Insert before or after existing node |
| `listDelNode(list *list, listNode *node)` | Remove and free node |
| `listGetIterator(list *list, int direction)` | Create forward or reverse iterator |
| `listNext(listIter *iter)` | Advance and return current node |
| `listReleaseIterator(listIter *iter)` | Free iterator |
| `listRewind(list *list, listIter *li)` | Reset iterator to head |
| `listRewindTail(list *list, listIter *li)` | Reset iterator to tail |
| `listDup(list *orig)` | Deep copy (uses `dup` function) |
| `listSearchKey(list *list, void *key)` | Linear search using `match` or pointer equality |
| `listIndex(list *list, long index)` | O(n) access by index (supports negative indices) |
| `listRotate(list *list)` | Move tail to head |

Accessor macros: `listLength`, `listFirst`, `listLast`, `listPrevNode`,
`listNextNode`, `listNodeValue`.

Setter macros: `listSetDupMethod`, `listSetFreeMethod`, `listSetMatchMethod`.

### Implementation Notes

**O(1) head/tail access:** Maintaining both `head` and `tail` pointers with
`len` counter enables O(1) push/pop at both ends and O(1) length queries.
This is essential for Redis list operations (`LPUSH`, `RPUSH`, `LPOP`,
`RPOP`, `LLEN`).

**No sentinel nodes:** Empty check is `len == 0`. All nodes are real data
nodes.

**Iterator deletion support:** `listNext` saves `iter->next` before returning
`current`, so the caller can safely `listDelNode` the returned node.

**Rotation:** `listRotate` is used by the Redis `RPOPLPUSH` command
implementation when source and destination are the same list.

### Relationships

- **Used by**: Redis list-type objects (legacy, before quicklist), pub/sub
  subscriber lists, client output buffers, event hooks, slow log, cluster,
  monitor, and many internal lists.
- **Uses**: `zmalloc` for all allocations.
- **ziplist test code (REDIS_TEST)**: Uses `adlist` as a reference
  implementation to verify ziplist correctness -- ziplist and list are
  populated identically and then compared element-by-element.

---

## 5. ziplist -- Compressed List

**Files:** `ziplist.h`, `ziplist.c`

### Purpose

The ziplist is a specialized doubly linked list encoded as a single contiguous
block of memory (a byte array). It is designed to be extremely memory
efficient for small lists and hashes. The entire structure is serialized as a
flat buffer, which makes it trivial to persist to RDB and transmit over the
wire.

ziplist is used behind the scenes for:
- **Small list objects** (before Redis 3.2 introduced quicklist).
- **Small hash objects** (fields < `hash-max-ziplist-entries`, each value <
  `hash-max-ziplist-value`).
- **Small sorted set objects** (elements < `zset-max-ziplist-entries`, each
  value < `zset-max-ziplist-value`).
- **As the internal container** for each node in a `quicklist` (Redis 3.2+).

The trade-off: memory efficiency at the cost of O(n) insertion/deletion
(requires `memmove`), with a cascade-update problem for certain sequences of
operations.

### Key Data Structures

There are no structs in the traditional sense -- a ziplist is a
`unsigned char *` (byte array) with a specific encoding:

```
<zlbytes> <zltail> <zllen> <entry> <entry> ... <entry> <zlend>
```

- `<zlbytes>` (4 bytes, uint32_t, little-endian): Total number of bytes the
  ziplist occupies, including the 4 bytes of zlbytes itself.
- `<zltail>` (4 bytes, uint32_t, little-endian): Offset from the start of the
  ziplist to the last entry. Enables O(1) pop from the tail.
- `<zllen>` (2 bytes, uint16_t, little-endian): Number of entries. If >=
  UINT16_MAX (65535), the real count must be computed by traversal, and this
  field is unreliable.
- `<zlend>` (1 byte): Single byte with value 255 (`ZIP_END`), marking the end.

**Entry encoding per element:**

Each entry starts with a "previous entry length" field, followed by an
encoding+length field, followed by the payload data:

**Previous entry length** (for reverse traversal):
- If previous entry length < 254 bytes: 1 byte storing the length directly.
- If previous entry length >= 254 bytes: 1 byte with value 254
  (`ZIP_BIGLEN`), followed by 4 bytes storing the length (little-endian).

**Encoding byte(s)** determine the entry type:

String encodings (first 2 bits determine the type):
- `00pppppp` (1 byte): String up to 63 bytes (6-bit length).
- `01pppppp qqqqqqqq` (2 bytes): String up to 16383 bytes (14-bit length).
- `10______ qqqqqqqq rrrrrrrr ssssssss tttttttt` (5 bytes): Large string up
  to 2^32-1 bytes.

Integer encodings (first 2 bits are `11`):
- `11000000` (1 byte + 2 bytes data): int16_t.
- `11010000` (1 byte + 4 bytes data): int32_t.
- `11100000` (1 byte + 8 bytes data): int64_t.
- `11110000` (1 byte + 3 bytes data): 24-bit signed integer.
- `11111110` (1 byte + 1 byte data): 8-bit signed integer.
- `1111xxxx` where `xxxx` is 0001-1101: 4-bit immediate unsigned integer
  (value 0-12, encoded as 1-13). This is the most compact encoding for small
  integers.

The tag `11111111` = `ZIP_END` (255), which is why 4-bit immediates cannot
use `11110000` or `11111111`.

**Helper struct** (NOT stored in memory; used only for decoding):
```c
typedef struct zlentry {
    unsigned int prevrawlensize;  // bytes used to encode previous entry length
    unsigned int prevrawlen;      // previous entry length
    unsigned int lensize;         // bytes used to encode this entry's length
    unsigned int len;             // payload length
    unsigned int headersize;      // prevrawlensize + lensize
    unsigned char encoding;       // entry encoding byte
    unsigned char *p;             // pointer to start of this entry
} zlentry;
```

### Key API Functions

| Function | Purpose |
|---|---|
| `ziplistNew()` | Create empty ziplist (header + ZIP_END) |
| `ziplistPush(unsigned char *zl, unsigned char *s, unsigned int slen, int where)` | Push to head or tail |
| `ziplistInsert(unsigned char *zl, unsigned char *p, unsigned char *s, unsigned int slen)` | Insert entry at position `p` |
| `ziplistDelete(unsigned char *zl, unsigned char **p)` | Delete entry at `*p`; updates `*p` for safe iteration |
| `ziplistDeleteRange(unsigned char *zl, int index, unsigned int num)` | Delete `num` entries starting at index |
| `ziplistIndex(unsigned char *zl, int index)` | O(n) access by index (supports negative) |
| `ziplistNext(unsigned char *zl, unsigned char *p)` | Get next entry (O(1)) |
| `ziplistPrev(unsigned char *zl, unsigned char *p)` | Get previous entry (O(1)) |
| `ziplistGet(unsigned char *p, unsigned char **sval, unsigned int *slen, long long *lval)` | Decode entry: set `*sval` for strings, `*lval` for integers |
| `ziplistCompare(unsigned char *p, unsigned char *s, unsigned int slen)` | Compare entry to string value |
| `ziplistFind(unsigned char *p, unsigned char *vstr, unsigned int vlen, unsigned int skip)` | Forward scan with skip (for LINDEX-like operations) |
| `ziplistLen(unsigned char *zl)` | Length (traverses if > UINT16_MAX) |
| `ziplistBlobLen(unsigned char *zl)` | Total size in bytes (from zlbytes field) |
| `ziplistMerge(unsigned char **first, unsigned char **second)` | Merge two ziplists; one is freed and set to NULL |

### Implementation Notes

**Integer auto-encoding:** `zipTryEncoding()` checks if a string value can be
represented as an integer and selects the most compact integer encoding. For
example, the string "1234" would be stored as a 2-byte integer rather than a
4-byte string. This is a significant space optimization for numeric data.

**Cascade update problem:** When an entry is inserted or deleted, its length
changes. This may change the number of bytes needed to encode the "previous
entry length" field in the *next* entry (1 byte vs. 5 bytes). If the next
entry grows or shrinks, it may trigger the same problem for the entry after
it, cascading through the entire ziplist. `__ziplistCascadeUpdate` handles
this by walking forward and adjusting prevlen fields as needed, stopping when
a prevlen field doesn't change size. **Key design decision:** The cascade only
propagates on *growth* (1-to-5 byte transition), not on *shrink* (5-to-1).
Shrinking is deliberately ignored to prevent "flapping" -- a cycle where
consecutive inserts grow and shrink the chain repeatedly.

**Endianness handling:** All multi-byte integer fields in the ziplist header
and entry encodings are stored in little-endian format. The `memrev` macros
(`intrev32ifbe`, `memrev16ifbe`, etc.) ensure correct byte order on
big-endian systems.

**Insert implementation detail:** When `__ziplistInsert` inserts at a
position, it:
1. Calculates the required size including prevlen and encoding bytes.
2. Determines if the next entry's prevlen field needs to change
   (`zipPrevLenByteDiff`).
3. Resizes the ziplist via `zrealloc`.
4. `memmove`s the tail to make room.
5. Writes the new entry.
6. Cascades the prevlen update if needed.

**Comparison semantics:** `ziplistCompare` can compare a string value against
an integer-encoded entry by converting the string to an integer and comparing
numerically, or it can do a raw `memcmp` for string entries. This allows
Redis commands like `LREM` to compare string arguments against
integer-encoded list elements.

### Relationships

- **Used by**: Legacy list-type objects, small hash objects, small sorted set
  objects (all before Redis 3.2), and RDB persistence format.
- **Is the container** inside each `quicklistNode` (Redis 3.2+).
- **Uses**: `zmalloc` / `zrealloc` for all allocations.
- **Related to**: `zipmap` (similar encoding philosophy, different data
  structure), `intset` (alternative compact data structure for sets).

---

## 6. quicklist -- Linked List of Ziplists

**Files:** `quicklist.h`, `quicklist.c`

### Purpose

quicklist is the standard list-type implementation in Redis 3.2+. It combines
the memory efficiency of ziplists with the O(1) push/pop performance of
doubly linked lists. The core idea: instead of storing each element as a
separate linked-list node (as adlist does), each node contains a ziplist of
multiple elements.

This hybrid approach solves the problems of both legacy implementations:
- **adlist**: O(1) push/pop but poor memory efficiency due to per-element
  node overhead (two pointers + allocation metadata per element).
- **ziplist**: O(1) amortized push/pop and excellent memory density, but O(n)
  update costs and the cascade-update problem become prohibitive for large
  lists.

The quicklist splits a large list into a chain of medium-sized ziplists,
each sized according to a configurable "fill" factor.

Additional features:
- **LZF compression**: Interior nodes (beyond configurable "compress depth"
  from each end) can be LZF-compressed to save memory at the cost of
  decompression on access.

### Key Data Structures

```c
typedef struct quicklistNode {
    struct quicklistNode *prev;
    struct quicklistNode *next;
    unsigned char *zl;              // pointer to the ziplist, or to quicklistLZF
    unsigned int sz;                // ziplist size in bytes
    unsigned int count : 16;        // number of entries in this ziplist
    unsigned int encoding : 2;      // RAW==1 or LZF==2
    unsigned int container : 2;     // NONE==1 or ZIPLIST==2
    unsigned int recompress : 1;    // true if node was temporarily decompressed
    unsigned int attempted_compress : 1; // compression was attempted (for testing)
    unsigned int extra : 10;        // reserved for future use
} quicklistNode;
```
Exactly 32 bytes on 64-bit systems (with bit fields). The `recompress` flag
is used to mark nodes that have been decompressed for modification and should
be re-compressed after use.

```c
typedef struct quicklistLZF {
    unsigned int sz;        // size of compressed data
    char compressed[];      // LZF compressed data
} quicklistLZF;
```
When `node->encoding == QUICKLIST_NODE_ENCODING_LZF`, `node->zl` points to a
`quicklistLZF`. The uncompressed size is stored in `node->sz`.

```c
typedef struct quicklist {
    quicklistNode *head;
    quicklistNode *tail;
    unsigned long count;           // total entries across all ziplists
    unsigned int len;              // number of quicklistNodes
    int fill : 16;                 // fill factor (see below)
    unsigned int compress : 16;    // depth of uncompressed end nodes; 0 = disabled
} quicklist;
```
32 bytes total. `fill` semantics:
- Positive values: Maximum number of entries per ziplist node.
- Negative values: Maximum ziplist node size in bytes.
  - -1: 4 KB, -2: 8 KB (default), -3: 16 KB, -4: 32 KB, -5: 64 KB.

```c
typedef struct quicklistIter {
    const quicklist *quicklist;
    quicklistNode *current;
    unsigned char *zi;       // current position within current ziplist
    long offset;             // offset within the current ziplist
    int direction;           // AL_START_HEAD or AL_START_TAIL
} quicklistIter;
```

```c
typedef struct quicklistEntry {
    const quicklist *quicklist;
    quicklistNode *node;
    unsigned char *zi;       // pointer within ziplist for this entry
    unsigned char *value;    // decoded string value (if string-encoded)
    long long longval;       // decoded integer value (if int-encoded)
    unsigned int sz;         // value size
    int offset;              // entry's offset in its ziplist
} quicklistEntry;
```

### Key API Functions

| Function | Purpose |
|---|---|
| `quicklistCreate()` | Allocate quicklist with default fill (-2) and no compression |
| `quicklistNew(int fill, int compress)` | Create with explicit settings |
| `quicklistSetOptions(quicklist, fill, depth)` | Configure fill and compress depth |
| `quicklistRelease(quicklist *ql)` | Free entire quicklist |
| `quicklistPushHead(ql, value, sz)` | Push to head; returns 1 if new node created |
| `quicklistPushTail(ql, value, sz)` | Push to tail; returns 1 if new node created |
| `quicklistInsertBefore(ql, entry, value, sz)` | Insert before given entry |
| `quicklistInsertAfter(ql, entry, value, sz)` | Insert after given entry |
| `quicklistReplaceAtIndex(ql, index, data, sz)` | Replace element at index |
| `quicklistDelEntry(quicklistIter *iter, quicklistEntry *entry)` | Delete element by iter/entry |
| `quicklistDelRange(ql, start, count)` | Delete range of elements |
| `quicklistGetIterator(ql, direction)` | Create iterator |
| `quicklistGetIteratorAtIdx(ql, direction, idx)` | Create iterator positioned at index |
| `quicklistNext(quicklistIter *iter, quicklistEntry *entry)` | Advance iterator, populate entry |
| `quicklistReleaseIterator(quicklistIter *iter)` | Free iterator (re-compresses node) |
| `quicklistIndex(ql, idx, quicklistEntry *entry)` | Look up element at index, populate entry |
| `quicklistPop(ql, where, &data, &sz, &slong)` | Pop from head or tail; malloc'd return |
| `quicklistPopCustom(ql, where, &data, &sz, &sval, saver)` | Pop with custom copy function |
| `quicklistDup(quicklist *orig)` | Deep copy |
| `quicklistRotate(ql)` | Move tail to head |
| `quicklistCount(ql)` | Return cached total count |
| `quicklistAppendZiplist(ql, unsigned char *zl)` | Append entire ziplist as a new node (RDB loading) |
| `quicklistAppendValuesFromZiplist(ql, zl)` | Iterate ziplist and push each element individually |
| `quicklistCreateFromZiplist(fill, compress, zl)` | Convert ziplist to quicklist |
| `quicklistGetLzf(const quicklistNode *node, void **data)` | Extract raw LZF compressed data |
| `quicklistCompare(unsigned char *p1, unsigned char *p2, int p2_len)` | Passthrough to `ziplistCompare` |

### Implementation Notes

**Fill factor and insertion:** When `quicklistPushHead/PushTail` is called,
`_quicklistNodeAllowInsert` checks whether the target node has room for the
new element. This considers the fill factor, the safety limit (8192 bytes
max for any individual ziplist), and the estimated overhead of the ziplist
entry encoding (prevlen + encoding bytes). If the node is full, a new node
is created.

**Insert strategy in `_quicklistInsert`:**
1. If the node has room and `after` is specified, insert at the appropriate
   position in the ziplist.
2. If the node is full and `at_tail` with the next node having room, insert at
   the head of the next node.
3. If the node is full and `at_head` with the previous node having room,
   insert at the tail of the previous node.
4. If the node is full and neighbors are also full, create a new node.
5. Intermediate case: split the current node at the insertion point, insert
   into the appropriate half.

**Node merging after split:** After a split insert, `_quicklistMergeNodes` is
called to rebalance. It attempts to merge up to two pairs of adjacent nodes
(prev_prev+prev, next+next_next, center+prev, center+next) using
`_quicklistZiplistMerge`, which calls `ziplistMerge` underneath.

**LZF compression strategy:** Interior nodes (beyond `compress` depth from
each end) are compressed by `__quicklistCompress`. The algorithm walks both
head and tail inward, decompressing nodes within the "keep uncompressed"
depth and compressing the node being accessed if it lies in the interior.
Compression is skipped for ziplists smaller than `MIN_COMPRESS_BYTES` (48
bytes) and when the compression ratio is less than
`MIN_COMPRESS_IMPROVE` (8 bytes).

**Decompress-for-use pattern:** When a node needs modification,
`quicklistDecompressNodeForUse` decompresses it and sets `recompress = 1`.
After the operation, `quicklistRecompressOnly` checks `recompress` and
re-compresses if needed.

**Deletion:** `quicklistDelRange` supports deleting spans that cross node
boundaries. It calculates how many elements to delete from the current node,
deletes them via `ziplistDeleteRange`, and if a node becomes empty, removes
it from the linked list entirely.

**Iterator behavior:** The iterator works at the quicklist level by tracking
the current quicklistNode and the current position (`zi`) within its ziplist.
When `zi` becomes NULL (end of ziplist reached), the iterator advances to the
next/prev node. Iterators auto-decompress nodes on entry.

### Relationships

- **Uses**: `ziplist` as the container inside every node. `zmalloc` for all
  allocations. `lzf.h` for compression.
- **Used by**: Redis list-type objects as the primary implementation (Redis
  3.2+). `t_list.c` calls quicklist for all list operations.
- **Replaces**: Both `adlist` (for large lists) and raw `ziplist` (for small
  lists) as the list-type backend.

---

## 7. intset -- Sorted Integer Set

**Files:** `intset.h`, `intset.c`

### Purpose

intset is a compact representation of a set of integers, stored as a sorted
array in a single contiguous memory block. It is used by Redis set-type
objects when all elements are integers and the set is small enough (controlled
by `set-max-intset-entries` configuration).

The intset provides:
- **Memory efficiency**: A single allocation for the entire set, with the
  smallest encoding that fits all current values.
- **Binary search**: O(log n) lookup.
- **Automatic encoding upgrade**: When a value exceeds the current encoding
  range, the entire intset is upgraded to a wider encoding.

### Key Data Structures

```c
typedef struct intset {
    uint32_t encoding;   // INTSET_ENC_INT16, INT32, or INT64
    uint32_t length;     // number of elements
    int8_t contents[];   // flexible array member; actual type depends on encoding
} intset;
```

The `contents` field is a contiguous sorted array of integers. Despite being
declared as `int8_t[]`, the actual element type is determined by `encoding`:
- `INTSET_ENC_INT16` (value 2): array of `int16_t`.
- `INTSET_ENC_INT32` (value 4): array of `int32_t`.
- `INTSET_ENC_INT64` (value 8): array of `int64_t`.

All integers are stored in little-endian byte order. The encoding values are
ordered (`2 < 4 < 8`), enabling the check `valenc > encoding` to detect when
an upgrade is needed.

### Key API Functions

| Function | Purpose |
|---|---|
| `intsetNew()` | Create empty intset (encoding = INT16) |
| `intsetAdd(intset *is, int64_t value, uint8_t *success)` | Insert value; `*success` = 1 if added, 0 if already present |
| `intsetRemove(intset *is, int64_t value, int *success)` | Remove value; `*success` = 1 if found |
| `intsetFind(intset *is, int64_t value)` | Binary search; returns 1 if found |
| `intsetGet(intset *is, uint32_t pos, int64_t *value)` | Random access by position |
| `intsetRandom(intset *is)` | Return random element |
| `intsetLen(intset *is)` | Number of elements |
| `intsetBlobLen(intset *is)` | Total size in bytes (for serialization) |

### Implementation Notes

**Binary search:** `intsetSearch` performs a classic binary search. It also
handles edge cases: empty set, value larger than max, value smaller than min.
When a value is not found, `pos` is set to the insertion index (maintaining
sort order).

**Encoding upgrade:** `intsetUpgradeAndAdd` is called when a new value
requires a wider encoding than the current one. The upgrade process:
1. Sets the new encoding and resizes the array.
2. Copies elements from back to front into the new wider encoding (to avoid
   overwriting source data during the memcpy).
3. The `prepend` flag (set when `value < 0`) determines whether the new
   element goes at the beginning or end. This is correct because an upgrade
   only happens when the new value is outside the range of existing values
   (either < min or > max).

**Insertion:** When no encoding upgrade is needed:
1. Binary search checks for duplicates.
2. The array is resized via `zrealloc` (+1 element).
3. `intsetMoveTail` shifts elements to make room at the insertion position.
4. The new value is written at `pos`.

**Deletion:** `intsetRemove` uses binary search to find the element, then
`intsetMoveTail` shifts elements to close the gap, and the array is resized
(-1 element). Note: the encoding never downgrades after deletions, even if
all large values are removed. This is a deliberate trade-off (simplicity over
optimal space usage).

**Endianness:** Like ziplist, all multi-byte values are stored in
little-endian format. `memrev16ifbe`, `memrev32ifbe`, `memrev64ifbe` are
no-ops on little-endian platforms.

**Serialization:** `intsetBlobLen()` returns the exact byte size of the
structure (`sizeof(intset) + length * encoding`), making it trivial to write
to RDB or transmit over the wire.

### Relationships

- **Used by**: Redis set-type objects (`SADD`, `SREM`, `SINTER`, etc.) when
  all elements are integers and the set size is below threshold.
- **Uses**: `zmalloc` / `zrealloc` for all allocations.
- **Conversion**: When a non-integer element is added, or when the set
  exceeds `set-max-intset-entries`, the intset is converted to a `dict`-based
  hash table (via `setTypeConvert`).
- **Related to**: `ziplist` -- both use header-based compaction and automatic
  encoding selection based on data range.

---

## 8. zipmap -- Compressed Hash Map

**Files:** `zipmap.h`, `zipmap.c`

### Purpose

zipmap is a compact memory representation for string-to-string maps. It was
historically used by the Redis Hash type for small hashes, but has since been
largely superseded by ziplist (which Redis 2.6+ uses for small hashes). It
remains in the codebase for backwards compatibility and as a reference
implementation.

The zipmap stores key-value pairs in a single contiguous buffer with
length-prefixed keys and values, providing O(n) lookup. The primary advantage
is extreme memory efficiency for very small maps (a few fields), which is
common when hashes represent objects.

### Memory Layout

```
<zmlen><len>"key"<len><free>"value"<len>"key"<len><free>"value"...<ZIPMAP_END>
```

- `<zmlen>` (1 byte): Number of entries. If >= 254, the real count must be
  computed by traversal.
- Each entry: `<len>` (encoded key length), `"key"` (key bytes), `<len>`
  (encoded value length), `<free>` (1 byte = unused trailing bytes after
  value), `"value"` (value bytes).
- `<ZIPMAP_END>` (1 byte, value 255): End marker.

**Length encoding:**
- 1 byte if length < 254 (`ZIPMAP_BIGLEN`).
- 5 bytes if length >= 254: 1 byte with value 254, followed by 4-byte
  unsigned integer (host byte order).

**Free byte:** When a value is updated with a shorter value, the difference
becomes "free" space. If the free space exceeds `ZIPMAP_VALUE_MAX_FREE` (4
bytes), the zipmap is compacted to reclaim the space. This allows in-place
value updates without reallocation as long as the new value fits in the old
slot.

### Key Data Structures

No structs. Everything is `unsigned char *` with the encoding described
above.

### Key API Functions

| Function | Purpose |
|---|---|
| `zipmapNew()` | Create empty zipmap (zmlen=0 + ZIPMAP_END) |
| `zipmapSet(zm, key, klen, val, vlen, int *update)` | Insert or update key-value |
| `zipmapDel(zm, key, klen, int *deleted)` | Remove key |
| `zipmapGet(zm, key, klen, &value, &vlen)` | Lookup by key (O(n)) |
| `zipmapExists(zm, key, klen)` | Test key existence |
| `zipmapLen(zm)` | Number of entries |
| `zipmapBlobLen(zm)` | Total size in bytes |
| `zipmapRewind(zm)` | Get pointer for iteration start |
| `zipmapNext(zm, &key, &klen, &value, &vlen)` | Iterate to next entry |

### Implementation Notes

**O(n) lookup:** `zipmapLookupRaw` performs a linear scan through the entire
buffer, comparing keys via `memcmp`. This is acceptable for very small hashes
(a handful of fields). The length-prefixed encoding means the scanner can
skip values efficiently without parsing their contents.

**Update-in-place strategy in `zipmapSet`:**
1. If the key is not found, the buffer is grown by the required size and the
   new entry is appended.
2. If the key is found:
   - Calculate the space occupied by the existing entry.
   - If the new entry fits (old space >= required space): write in-place and
     set the free byte.
   - If the new entry doesn't fit: resize the buffer, `memmove` the tail to
     make room.
   - If the resulting free space >= `ZIPMAP_VALUE_MAX_FREE`: compact by
     `memmove`ing the tail forward and shrinking the buffer.

**Deletion:** `zipmapDel` finds the entry, calculates its size, `memmove`s
the rest of the zipmap over it, then shrinks the buffer.

**Iteration:** `zipmapNext` advances by parsing the current entry's full
length (key + value + free byte) and returning a pointer to the next entry.
This is safe because entries are length-prefixed so the scanner never needs
to understand the contents.

### Relationships

- **Legacy:** Previously used by Redis Hash-type objects for small hashes.
- **Replaced by**: ziplist as the compact hash representation (Redis 2.6+).
- **Uses**: `zmalloc` / `zrealloc` for all allocations.
- **Encoding similarity**: Shares the `< BIGLEN` / `>= BIGLEN` length
  encoding pattern with ziplist's prevlen field and zipmap's own key/value
  lengths.

---

## 9. Cross-Cutting Relationships

### Memory Allocation Chain

All data structures depend on `zmalloc` for memory management:

```
zmalloc (zmalloc.h/c)
  |
  +---> dict (dict.h/c)
  +---> adlist (adlist.h/c)
  +---> ziplist (ziplist.h/c)
  +---> quicklist (quicklist.h/c) ---> ziplist
  +---> intset (intset.h/c)
  +---> zipmap (zipmap.h/c)
  +---> SDS (via sdsalloc.h) (sds.h/c)
```

### Data Structure Selection by Redis Type

Redis uses a multi-tier strategy for each data type, switching
representations based on size and element type:

**Lists (Redis 3.2+):**
```
quicklist
  |
  +-- quicklistNode
        |
        +-- ziplist (the actual container)
```

Before Redis 3.2: `ziplist` for small lists, `adlist` for large lists.

**Hashes:**
```
Small: ziplist (alternating key, value, key, value...)
Large: dict
```

(The `zipmap` is a legacy predecessor to ziplist for this use case.)

**Sets:**
```
All-integer + small: intset
Otherwise: dict (with NULL values)
```

**Sorted Sets:**
```
Small: ziplist (alternating member, score, member, score...)
Large: dict + skiplist (dual data structure)
```

### Shared Encoding Patterns

Several structures share encoding conventions:

1. **Length encoding with BIGLEN sentinel**: Both ziplist prevlen fields and
   zipmap key/value lengths use the < 254 = 1 byte, >= 254 = 1 + 4 bytes
   convention.

2. **End marker = 255**: Both ziplist (`ZIP_END`) and zipmap (`ZIPMAP_END`)
   use 255 as the terminator.

3. **Little-endian storage**: ziplist, intset, and zipmap all store multi-byte
   values in little-endian order, with `memrev` macros for big-endian
   compatibility.

4. **Compact header + payload**: ziplist, intset, and zipmap all use the
   pattern of a small fixed header followed by variable-length entries in a
   single allocation, optimized for serialization and low overhead.

5. **Integer encoding optimization**: Both ziplist and intset try to store
   integers in the smallest representation: ziplist uses its integer encodings
   (8/16/24/32/64-bit and 4-bit immediate), while intset uses per-array
   encoding upgrades.

### SCAN and Iteration

- `dictScan` provides cursor-based iteration with reverse-bit increment,
  resilient to hash table resizing.
- `ziplist`, `zipmap`, and `quicklist` support forward positional iteration
  with O(1) next-element access.
- `adlist` provides simple linked-list iteration.
- `intset` provides random access by index for sampling and iteration.

### Thread Safety

None of these data structures are internally thread-safe. Redis is
single-threaded for data access, with optional I/O threading in recent
versions. zmalloc's thread-safe memory counting is the only multi-threading
consideration, needed because modules (Redis 4.0+) and certain background
operations may allocate memory from different threads.
