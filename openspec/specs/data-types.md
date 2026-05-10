# Redis 3.x Data Types -- Architectural Documentation

This document describes the internal implementation of the five core Redis data types as found in `credis/src/t_*.c`. For each type we cover internal encodings, conversion thresholds, key command handlers, underlying data structures, and algorithmic complexity.

---

## 1. Strings (`t_string.c`)

### 1.1 Internal Encodings

Redis string values are represented by `robj` objects with `type = OBJ_STRING`. Three encodings exist:

| Encoding | Constant | When Used |
|----------|----------|-----------|
| **INT** | `OBJ_ENCODING_INT` (1) | The value is a C `long` that fits in pointer-sized storage and is outside the shared-integer range (0..9999). The numeric value is stored directly in `robj->ptr` cast to `(void*)`. |
| **EMBSTR** | `OBJ_ENCODING_EMBSTR` (8) | The value is a string <= 44 bytes. The `robj` and the embedded `sdshdr8` are allocated in a single `malloc`. This avoids a second allocation and improves cache locality. |
| **RAW** | `OBJ_ENCODING_RAW` (0) | The value is a string > 44 bytes or an EMBSTR that was modified (e.g. via `APPEND`, `SETRANGE`). The `robj` and backing SDS are allocated separately. |

**Threshold**: `OBJ_ENCODING_EMBSTR_SIZE_LIMIT = 44` (defined in `object.c`).

**Encoding transitions**: INT values that overflow beyond LONG_MIN..LONG_MAX are re-created as string objects. EMBSTR objects that undergo mutation (APPEND, SETRANGE) are converted to RAW by `dbUnshareStringValue()`, which calls `resetChild` -> `decrRefCount` on the old value and creates a new RAW object.

The function `tryObjectEncoding()` (in `object.c`) is called by SET and friends to attempt to encode a string as INT or EMBSTR before storing.

### 1.2 Key Command Handlers

#### `setGenericCommand()` -- the core SET implementation

```
SET key value [NX | XX] [EX seconds | PX milliseconds]
```

- Parses optional flags `NX`, `XX`, `EX`, `PX`.
- `NX` (`OBJ_SET_NX`): sets only if the key does **not** exist. If the key exists, replies with the abort-reply (null bulk by default).
- `XX` (`OBJ_SET_XX`): sets only if the key **does** exist. If absent, replies with the abort-reply.
- `EX` / `PX`: sets a TTL, delegated to `setExpire()`.
- Calls `setKey()` to store the value, increments `server.dirty`, notifies keyspace events.

#### `incrDecrCommand()` -- shared INCR/DECR/INCRBY/DECRBY

- Uses `getLongLongFromObjectOrReply` to extract the current value (a non-existent key is treated as 0).
- Checks for signed 64-bit overflow (`LLONG_MIN` / `LLONG_MAX`).
- **Optimization**: if the object is shared (refcount == 1) and already INT-encoded, the ptr is updated in-place (`o->ptr = (void*)((long)value)`). Otherwise a new string object is created and `dbOverwrite()` is called.
- Replication: the raw INCR/DECR command itself is replicated.

#### `getGenericCommand()` -- shared GET / GETSET

- Looks up the key via `lookupKeyReadOrReply`. If absent, returns null bulk.
- For GET, calls `addReplyBulk`. For GETSET, first replies with the old value, then encodes the new value via `tryObjectEncoding` and stores it.

#### `mgetCommand()`

- Iterates all requested keys. Each key lookup is `lookupKeyRead` (a read-only lookup). Non-string values return null bulk (not an error).

#### `msetGenericCommand(nx)` -- shared MSET / MSETNX

- `MSETNX` semantics: if **any** key already exists, the entire operation is a no-op (returns 0). This is implemented by a two-pass algorithm: first pass checks for existing keys, second pass sets all values.
- Regular `MSET` sets them unconditionally in a single pass.

#### `setrangeCommand()` / `getrangeCommand()`

- `SETRANGE key offset value`: overwrites part of the string starting at `offset`. If the key does not exist, a zero-padded buffer is created up to `offset + strlen(value)`. The resulting string must be <= 512 MB (`checkStringLength`).
- `GETRANGE key start end`: handles INT-encoded values by converting them to a string buffer first, then applies negative-index logic (Python-style).

#### `appendCommand()`

- If the key does not exist, creates it with the appended value.
- If the key exists, calls `dbUnshareStringValue` to get a mutable copy, then uses `sdscatlen` to append. Checks the 512 MB limit.

#### `incrbyfloatCommand()`

- Operates on 64-bit `long double`. Checks for NaN/Inf results.
- Always rewrites the command as `SET key <final_value>` for deterministic replication (avoids floating-point precision differences across platforms).

### 1.3 Data Structures

- **SDS** (Simple Dynamic Strings): a length-prefixed C string with `len`, `alloc`, and `flags` fields. Used for both RAW and EMBSTR encodings.
- **Shared integers**: integers 0..9999 are pre-allocated as shared objects to reduce memory.

### 1.4 Complexity

| Command | Complexity |
|---------|-----------|
| GET | O(1) |
| SET | O(1) |
| INCR / DECR / INCRBY | O(1) |
| APPEND | O(1) amortized (SDS reallocation) |
| GETRANGE | O(N) where N is length of returned substring |
| SETRANGE | O(N) where N is new string length (memcpy) |
| MGET | O(N) where N is number of keys |
| MSET | O(N) where N is number of keys |
| STRLEN | O(1) |

---

## 2. Lists (`t_list.c`)

### 2.1 Internal Encodings

In Redis 3.2+, lists use a single encoding:

| Encoding | Constant | Description |
|----------|----------|-------------|
| **QUICKLIST** | `OBJ_ENCODING_QUICKLIST` (9) | A linked list of ziplists. This replaces the old dual-encoding scheme (ziplist for small lists, linkedlist for large lists). |

There is still a `listTypeConvert()` function that can convert an old `OBJ_ENCODING_ZIPLIST` list object to the newer `OBJ_ENCODING_QUICKLIST` format, for backward compatibility with RDB files.

**Quicklist configuration:**
- `list-max-ziplist-size` (server.list_max_ziplist_size): default **-2** (8 KB per ziplist node). Negative values set a size limit in KB; positive values set a maximum entry count.
- `list-compress-depth` (server.list_compress_depth): default **0** (no compression). Controls LZF compression of interior ziplist nodes (head and tail are left uncompressed for fast push/pop).

### 2.2 Key Command Handlers

#### `pushGenericCommand(where)` -- LPUSH / RPUSH

- Looks up or creates the key. If the key does not exist, creates a `createQuicklistObject()` and configures it with `quicklistSetOptions`.
- Encodes each value via `tryObjectEncoding`, then calls `listTypePush`.
- Returns the new list length.
- **Blocking client notification**: PUSH operations (via `signalModifiedKey`) can signal blocked BLPOP/BRPOP clients.

#### `popGenericCommand(where)` -- LPOP / RPOP

- Pops an element from the head or tail using `listTypePop` -> `quicklistPopCustom`.
- If the list becomes empty after popping, the key is deleted from the database.
- A `listPopSaver` callback converts raw bytes back into a `robj`.

#### `lrangeCommand()`

- Sanitizes negative indices.
- Uses `listTypeInitIterator` to create a quicklist iterator starting at `start`, then iterates `rangelen` times.
- Each element may be either a string value or a long long packed directly in the quicklist entry.

#### `ltrimCommand()`

- Converts negative indices, computes `ltrim` (elements to remove from head) and `rtrim` (elements to remove from tail).
- Calls `quicklistDelRange` twice: once from the head, once from the tail.

#### `lremCommand()`

- `count > 0`: removes `count` elements matching value, scanning from head to tail.
- `count < 0`: removes `|count|` elements matching value, scanning from tail to head.
- `count = 0`: removes all matching elements.
- Uses `listTypeIterator` and `listTypeDelete`.

#### `linsertCommand()`

- Supports `BEFORE` and `AFTER` pivot insertion.
- Delegates to `pushxGenericCommand` which seeks the pivot element using a linear scan (`listTypeInitIterator` from head to tail).

#### `rpoplpushCommand()`

- Atomic: RPOP from source list, LPUSH to destination list.
- If the source becomes empty, it is deleted.
- Used internally by `brpoplpushCommand` for the BRPOPLPUSH blocking command.

### 2.3 Blocking POP Operations

The blocking variants (BLPOP, BRPOP, BRPOPLPUSH) follow this mechanism:

1. **`blockForKeys()`**: registers the client in `db->blocking_keys` (a dict mapping key -> list of waiting clients). The client's `bpop` state is set with a timeout and optional target key (for BRPOPLPUSH).
2. **`signalListAsReady()`**: called when a PUSH operation adds data to a key that has blocked clients. The key is added to `server.ready_keys` (deduplicated via `db->ready_keys` dict).
3. **`handleClientsBlockedOnLists()`**: called after every command execution. Iterates `server.ready_keys`, pops elements, and serves blocked clients in order (FIFO among blocked clients for a given key).
4. **`serveClientBlockedOnList()`**: propagates the appropriate LPOP/RPOP/LPUSH commands for AOF/replication.

### 2.4 Data Structures

- **quicklist**: a doubly-linked list where each node contains a **ziplist**. This hybrid approach balances memory efficiency (ziplist for contiguous storage) with update performance (linked list avoids large memmoves).
- **ziplist**: a serialized doubly-linked list stored in a single contiguous memory block. Encodes each entry with a variable-length header (prevlen, encoding, data). All entries are stored back-to-back.

### 2.5 Complexity

| Command | Complexity |
|---------|-----------|
| LPUSH / RPUSH | O(1) (amortized -- may trigger quicklist node split) |
| LPOP / RPOP | O(1) |
| LLEN | O(1) |
| LINDEX | O(N) where N is the index (span of quicklist nodes) |
| LSET | O(N) where N is the index |
| LRANGE | O(S + N) where S is distance to `start` offset, N is range length |
| LTRIM | O(N) where N is number of trimmed elements |
| LREM | O(N) where N is list length |
| LINSERT | O(N) where N is list length (linear scan for pivot) |
| RPOPLPUSH | O(1) |
| BLPOP / BRPOP | O(1) for the pop itself; blocking time is unbounded |

---

## 3. Sets (`t_set.c`)

### 3.1 Internal Encodings

| Encoding | Constant | When Used |
|----------|----------|-----------|
| **INTSET** | `OBJ_ENCODING_INTSET` (6) | All members are integers and the set has <= **512** elements (`set_max_intset_entries`). |
| **HT (Hash Table)** | `OBJ_ENCODING_HT` (2) | Any member is non-integer (string) OR the set exceeds 512 elements. Uses a `dict` where keys are the set members and values are NULL. |

### 3.2 Conversion Logic

Conversions happen inside `setTypeAdd()`:

1. If encoding is INTSET and the new value is integer-encodable:
   - Insert into the intset.
   - If `intsetLen > server.set_max_intset_entries` (default 512), convert to HT via `setTypeConvert(OBJ_ENCODING_HT)`.
2. If encoding is INTSET and the new value is **not** integer-encodable:
   - Convert to HT immediately, then insert.
3. Conversion from INTSET to HT is done by `setTypeConvert()`:
   - Creates a new `dict`, pre-sized with `dictExpand` to avoid rehashing.
   - Iterates the intset, creates string objects for each integer, inserts into the dict.
   - Frees the old intset, swaps the encoding.

**There is no conversion back from HT to INTSET** once the threshold is crossed.

### 3.3 Key Command Handlers

#### `saddCommand()`

- Creates the set on demand via `setTypeCreate`, which chooses INTSET or HT based on whether the first element is integer-encodable.
- Iterates all arguments, calling `setTypeAdd` for each.

#### `sremCommand()`

- If the set becomes empty after removal, the key is deleted.

#### `spopCommand()` -- single and count variants

- Single SPOP: gets a random element via `setTypeRandomElement`, removes it from the set, and rewrites the command as `SREM` for replication (deterministic).
- `SPOP key count` (`spopWithCountCommand`):
  - **Case 1** (count >= size): returns the whole set and deletes the key. Propagated as DEL.
  - **Case 2** (small count, `remaining * 5 > count`): extracts random elements one-by-one, propagating each as SREM.
  - **Case 3** (large count): creates a new set containing the `remaining` elements that will stay, then returns the old set to the client. This avoids O(N*M) random selection.

#### `srandmemberCommand()` / `srandmemberWithCountCommand()`

- Negative count: returns `|count|` random elements **with replacement** (elements can repeat).
- Positive count, `count >= size`: returns the entire set.
- Positive count, `count * 3 > size`: builds a temporary dict with all elements, randomly deletes excess elements (subtractive strategy).
- Positive count, small: builds a temporary dict with randomly selected elements, retrying on duplicates (additive strategy).

#### `sinterGenericCommand()` -- SINTER / SINTERSTORE

- Collects all sets, returns early with empty if any set is missing.
- **Sorts sets by cardinality** (smallest first) for efficiency.
- Iterates the smallest set; for each element, checks membership in all other sets.
- Optimizations: intset-vs-intset uses `intsetFind` (O(log N)); intset-vs-HT checks are done by creating temporary objects.

#### `sunionDiffGenericCommand()` -- SUNION, SDIFF, and their STORE variants

- Union (`SET_OP_UNION`): iterates all sets, adding every element to a temporary dict-backed set. O(N) where N is sum of all set sizes.
- Diff (`SET_OP_DIFF`): two algorithms chosen dynamically:
  - **Algorithm 1** (O(N * M)): iterate the first set, check absence in all other sets. Best when the first set is small.
  - **Algorithm 2** (O(N)): add all elements of the first set to a temp set, then remove elements found in subsequent sets. Best when the total element count is moderate.
  - The cost of each algorithm is estimated, then the cheaper is chosen.

### 3.4 Data Structures

- **intset**: a sorted array of integers with configurable encoding width (16-bit, 32-bit, or 64-bit). Upgraded automatically when a larger integer is inserted. Provides O(log N) find via binary search, but O(N) insert/delete due to memmove.
- **dict**: a chained hash table with incremental rehashing (two hash tables `ht[0]` and `ht[1]`). Uses `dictExpand` for pre-sizing.

### 3.5 Complexity

| Command | Complexity |
|---------|-----------|
| SADD | O(1) amortized (may trigger intset upgrade or HT conversion) |
| SREM | O(1) average |
| SISMEMBER | O(1) HT / O(log N) intset |
| SCARD | O(1) |
| SPOP | O(1) average |
| SRANDMEMBER | O(1) average |
| SINTER | O(N * M) worst case, N = size of smallest set, M = number of sets |
| SUNION | O(N) where N = sum of all set sizes |
| SDIFF | O(N) or O(N * M) depending on chosen algorithm |
| SMOVE | O(1) |
| SSCAN | O(1) per call, O(N) full iteration |

---

## 4. Hashes (`t_hash.c`)

### 4.1 Internal Encodings

| Encoding | Constant | When Used |
|----------|----------|-----------|
| **ZIPLIST** | `OBJ_ENCODING_ZIPLIST` (5) | Number of fields <= **512** AND every field and value is <= **64 bytes**. |
| **HT (Hash Table)** | `OBJ_ENCODING_HT` (2) | Either the field count exceeds 512, or any field/value exceeds 64 bytes. |

**Defaults** (defined in `server.h`):
- `OBJ_HASH_MAX_ZIPLIST_ENTRIES = 512`
- `OBJ_HASH_MAX_ZIPLIST_VALUE = 64` (bytes)

These serve as initial defaults; they can be overridden at runtime via `hash-max-ziplist-entries` and `hash-max-ziplist-value` config directives.

### 4.2 Ziplist Layout for Hashes

A hash stored as a ziplist interleaves field-value pairs:

```
[field1] [value1] [field2] [value2] ... [fieldN] [valueN]
```

The total number of ziplist entries is always `2 * N`. `hashTypeLength()` returns `ziplistLen(o->ptr) / 2`.

### 4.3 Conversion Logic

**Ziplist -> HT conversion** is checked in two places:

1. **Before insertion** (`hashTypeTryConversion`): scans the arguments being inserted. If any field or value string exceeds `server.hash_max_ziplist_value`, the ziplist is immediately converted to HT before the insert.
2. **After insertion** (`hashTypeSet`): if `hashTypeLength(o) > server.hash_max_ziplist_entries`, the hash is converted to HT.

The actual conversion (`hashTypeConvertZiplist`) iterates all field-value pairs and inserts them into a newly created `dict`. Integer-encodable fields and values are converted via `tryObjectEncoding` to save memory.

**There is no HT -> Ziplist conversion** -- once a hash is promoted to a hash table, it stays there until deleted.

### 4.4 Key Command Handlers

#### `hsetCommand()`

- Looks up or creates the hash via `hashTypeLookupWriteOrCreate`.
- Calls `hashTypeTryConversion` to check if conversion is needed before insert.
- `hashTypeSet` handles both ZIPLIST and HT encodings:
  - **ZIPLIST**: linear scan to find an existing field. If found, deletes the old value and inserts the new one. If not found, pushes both field and value to the tail.
  - **HT**: uses `dictReplace` (insert or update).
- Returns 1 if a new field was added (insert), 0 if an existing field was updated.

#### `hmsetCommand()` (deprecated, but still implemented)

- Same logic as HSET but for multiple field-value pairs, checking conversion across all arguments.

#### `hgetCommand()`

- Dispatches to `addHashFieldToReply`, which handles:
  - **ZIPLIST**: `hashTypeGetFromZiplist` does a linear scan (via `ziplistFind`) for the field.
  - **HT**: direct `dictFind` lookup.

#### `hdelCommand()`

- Deletes fields one by one. If the hash becomes empty, the key is removed.

#### `genericHgetallCommand(flags)` -- shared HGETALL, HKEYS, HVALS

- Uses `hashTypeIterator` to walk all fields. The `flags` parameter controls which components are returned:
  - `OBJ_HASH_KEY`: keys only (HKEYS)
  - `OBJ_HASH_VALUE`: values only (HVALS)
  - `OBJ_HASH_KEY | OBJ_HASH_VALUE`: both (HGETALL)

#### `hincrbyCommand()` / `hincrbyfloatCommand()`

- Retrieves the current value via `hashTypeGetObject`. If the field does not exist, treats the current value as 0.
- Performs the increment, creates a new string object, and sets it via `hashTypeSet`.
- `HINCRBYFLOAT` rewrites itself as `HSET key field <result>` for deterministic replication (same pattern as `INCRBYFLOAT`).

### 4.5 Data Structures

- **ziplist**: a contiguous memory structure storing variable-length entries. Each entry has a `prevlen` field (for bidirectional traversal), an encoding byte, and data bytes. All operations (insert, delete, find) are O(N) linear scans because the ziplist is not indexed.
- **dict**: same chained hash table used by sets (keys = field names, values = field values). Incremental rehashing is triggered when the load factor grows beyond thresholds.

### 4.6 Complexity

| Command | Complexity |
|---------|-----------|
| HSET | O(1) average (HT) / O(N) (ziplist, N = field count) |
| HGET | O(1) average (HT) / O(N) (ziplist) |
| HDEL | O(1) average (HT) / O(N) (ziplist) |
| HLEN | O(1) |
| HGETALL / HKEYS / HVALS | O(N) where N = field count |
| HEXISTS | O(1) average (HT) / O(N) (ziplist) |
| HINCRBY | O(1) average (HT) / O(N) (ziplist) |
| HMSET | O(K) where K = number of fields (O(K*N) if ziplist) |
| HSCAN | O(1) per call, O(N) full iteration |

---

## 5. Sorted Sets (`t_zset.c`)

### 5.1 Internal Encodings

| Encoding | Constant | When Used |
|----------|----------|-----------|
| **ZIPLIST** | `OBJ_ENCODING_ZIPLIST` (5) | Number of elements <= **128** AND every element is <= **64 bytes**. |
| **SKIPLIST** | `OBJ_ENCODING_SKIPLIST` (7) | Either the element count exceeds 128, or any element exceeds 64 bytes. |

**Defaults** (defined in `server.h`):
- `OBJ_ZSET_MAX_ZIPLIST_ENTRIES = 128`
- `OBJ_ZSET_MAX_ZIPLIST_VALUE = 64` (bytes)

Configurable via `zset-max-ziplist-entries` and `zset-max-ziplist-value`.

### 5.2 Ziplist Layout for Sorted Sets

The ziplist encoding for sorted sets interleaves **element** and **score**:

```
[element1] [score1] [element2] [score2] ... [elementN] [scoreN]
```

Entries are ordered by score ascending, with lexicographic ordering of elements to break ties. The number of ziplist entries is `2 * N`. `zzlLength()` returns `ziplistLen(zl) / 2`.

### 5.3 Skiplist Encoding: Dual Data Structure

The `OBJ_ENCODING_SKIPLIST` encoding uses a composite `zset` structure:

```c
typedef struct zset {
    dict *dict;         // maps element (robj*) -> score (double*)
    zskiplist *zsl;     // ordered by score, with elements to break ties
} zset;
```

The **dict** provides O(1) element lookup by value (e.g., ZSCORE, ZRANK). The **skiplist** provides O(log N) ordered traversal (e.g., ZRANGE, ZRANGEBYSCORE). Both structures reference the **same** `robj` elements (shared refcounts), so the memory overhead is the dict entry + skiplist node perils, not a full second copy.

**Skiplist parameters:**
- `ZSKIPLIST_MAXLEVEL = 32` (supports up to 2^32 elements)
- `ZSKIPLIST_P = 0.25` (probability of each additional level: 1/4 per level)

**Node structure** (`zskiplistNode`):
- `score` (double): the sort key.
- `obj` (robj*): the member.
- `backward`: pointer to previous node (level-0 back-link for reverse traversal).
- `level[]`: array of forward pointers, each with a `span` count (number of nodes skipped by this forward pointer, used for O(log N) rank calculations).

### 5.4 Conversion Logic

#### ZIPLIST -> SKIPLIST conversion:
Checked in `zaddGenericCommand` after each insert:
1. If `zzlLength > server.zset_max_ziplist_entries` (128): convert.
2. If `sdslen(element) > server.zset_max_ziplist_value` (64): convert.

`zsetConvert(OBJ_ENCODING_SKIPLIST)`:
- Creates a new `zset` with empty dict and skiplist.
- Iterates the ziplist, creates string objects for each element, inserts into both dict and skiplist.
- Frees the old ziplist.

#### SKIPLIST -> ZIPLIST conversion:
This is a **downward** conversion. It happens after `ZUNIONSTORE` or `ZINTERSTORE` via `zsetConvertToZiplistIfNeeded()`:
- If the resulting zset has `zsl->length <= zset_max_ziplist_entries` AND the longest element is `<= zset_max_ziplist_value`, the skiplist is converted back to a ziplist.
- `zsetConvert(OBJ_ENCODING_ZIPLIST)` does the reverse: iterates the skiplist, inserts into a newly created ziplist, frees the dict and skiplist.

### 5.5 Key Command Handlers

#### `zaddGenericCommand(flags)` -- ZADD / ZINCRBY

Flags: `NX` (only add new), `XX` (only update existing), `CH` (return count of changed elements), `INCR` (increment mode).

**Algorithm:**
1. Parse all scores upfront (to fail early on syntax errors).
2. Look up or create the sorted set. Creation encoding: if either `zset_max_ziplist_entries == 0` or the first element is larger than `zset_max_ziplist_value`, create as SKIPLIST; otherwise, create as ZIPLIST.
3. For each score-element pair:
   - **ZIPLIST path**: search for existing element via `zzlFind` (linear scan). If found, delete and re-insert if score changed (to maintain ordering). If not found, insert in sorted position via `zzlInsert`.
   - **SKIPLIST path**: lookup in dict, then `zslDelete` + `zslInsert` if score changed, or `zslInsert` + `dictAdd` for new elements.

#### `zremCommand()`

- **ZIPLIST**: `zzlFind` + `zzlDelete` (two `ziplistDelete` calls -- one for element, one for score).
- **SKIPLIST**: dict lookup -> `zslDelete` -> `dictDelete`.

#### `zrangeGenericCommand(reverse)` -- ZRANGE / ZREVRANGE

- Sanitizes indices (negative index support).
- **ZIPLIST**: direct positional access via `ziplistIndex(zl, 2*start)`. For reverse, starts from `-2-(2*start)` and walks backward.
- **SKIPLIST**: if offset is 0, starts from head->forward or tail. Otherwise uses `zslGetElementByRank` for O(log N) positioning, then walks forward/backward.

#### `genericZrangebyscoreCommand(reverse)` -- ZRANGEBYSCORE / ZREVRANGEBYSCORE

- Parses score range (supports exclusive bounds via `(` prefix).
- Uses `zzlFirstInRange` / `zzlLastInRange` (ziplist) or `zslFirstInRange` / `zslLastInRange` (skiplist) for O(log N) range location.
- Supports LIMIT (offset + count) for pagination.
- Uses deferred reply length because the result size is not known in advance.

#### `genericZrangebylexCommand(reverse)` -- ZRANGEBYLEX / ZREVRANGEBYLEX

- Same pattern as ZRANGEBYSCORE but uses lexicographic ranges.
- Range items: `[` for inclusive, `(` for exclusive, `-` for -inf, `+` for +inf.
- Filtered by element name only (all scores must be equal -- typically all set to 0).

#### `zremrangeGenericCommand(rangetype)` -- ZREMRANGEBYRANK / ZREMRANGEBYSCORE / ZREMRANGEBYLEX

- ZIPLIST: delegates to `zzlDeleteRangeByRank`, `zzlDeleteRangeByScore`, or `zzlDeleteRangeByLex`.
- SKIPLIST: delegates to `zslDeleteRangeByRank`, `zslDeleteRangeByScore`, or `zslDeleteRangeByLex`. Each removes from both the skiplist and the dict.

#### `zrankGenericCommand(reverse)` -- ZRANK / ZREVRANK

- **ZIPLIST**: linear scan from the first entry, counting position until the element is found.
- **SKIPLIST**: O(log N) via `zslGetRank` which uses span counts.

#### `zunionInterGenericCommand(op)` -- ZUNIONSTORE / ZINTERSTORE

Accepts multiple sets/zsets, weights, and an aggregate function (SUM, MIN, MAX).

**Intersection algorithm:**
1. Sort inputs by size (smallest first).
2. Iterate the smallest input. For each element, check if it exists in all other inputs (via `zuiFind`).
3. For each surviving element, compute the aggregated score (weighted and combined via SUM/MIN/MAX), then insert into the result.

**Union algorithm:**
1. Create an accumulator dictionary (`setDictType`) mapping element -> aggregated score.
2. Pre-size the accumulator to the largest input to avoid rehashing.
3. Iterate each input, adding or updating entries in the accumulator.
4. Convert the accumulator to the result zset by inserting into dict + skiplist.
5. After construction, `zsetConvertToZiplistIfNeeded()` attempts to compress the result to a ziplist.

### 5.6 Data Structures

- **skiplist** (`zskiplist`): a probabilistic data structure with O(log N) search, insert, delete. Uses `span` fields for O(log N) rank operations. Level generation uses `ZSKIPLIST_P = 0.25`: level 1 (always), level 2 (25%), level 3 (6.25%), etc.
- **dict**: maps element to a pointer to the skiplist node's `score` field. This ensures the dict always has the canonical score (important when score updates happen -- the dict value is a pointer, so it stays current).
- **ziplist**: for small sorted sets (< 128 elements, all short strings), the contiguous storage of the ziplist provides much better memory efficiency than the dict+skiplist dual structure.

### 5.7 Complexity

| Command | Complexity |
|---------|-----------|
| ZADD | O(log N) per element (skiplist) / O(N) (ziplist) |
| ZREM | O(log N) per element (skiplist) / O(N) (ziplist) |
| ZSCORE | O(1) (dict lookup) / O(N) (ziplist linear scan) |
| ZCARD | O(1) |
| ZRANK / ZREVRANK | O(log N) (skiplist) / O(N) (ziplist) |
| ZRANGE | O(log N + M) where M is range length |
| ZRANGEBYSCORE | O(log N + M) where M is range length |
| ZRANGEBYLEX | O(log N + M) where M is range length |
| ZCOUNT | O(log N) (skiplist via rank) / O(M) (ziplist linear scan) |
| ZREMRANGEBYRANK | O(log N + M) |
| ZREMRANGEBYSCORE | O(log N + M) |
| ZUNIONSTORE | O(N) + O(K log K) where N = sum of all input sizes, K = result size |
| ZINTERSTORE | O(N * M) worst case, N = smallest input, M = number of inputs |
| ZSCAN | O(1) per call, O(N) full iteration |

---

## Summary of Encoding Thresholds

| Data Type | Small Encoding | Large Encoding | Threshold 1 (count) | Threshold 2 (size) |
|-----------|---------------|----------------|---------------------|---------------------|
| String | EMBSTR (<= 44 B) / INT | RAW | N/A | 44 bytes |
| List | QUICKLIST (always) | -- | N/A | `list-max-ziplist-size` = -2 (8KB/ziplist) |
| Set | INTSET | HT (dict) | 512 entries | N/A (any non-integer triggers conversion) |
| Hash | ZIPLIST | HT (dict) | 512 fields | 64 bytes per field/value |
| Sorted Set | ZIPLIST | SKIPLIST + dict | 128 elements | 64 bytes per element |

**Key design principle**: All encoding choices trade CPU time for memory. The compact encodings (EMBSTR, ZIPLIST, INTSET) reduce per-element overhead at the cost of O(N) operations. When collections grow, Redis converts to more CPU-efficient encodings (dict, skiplist) that add per-element overhead but provide O(1) or O(log N) access.
