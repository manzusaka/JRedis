# Redis 3.x Distributed Systems Architecture

This document provides a comprehensive architectural analysis of the four distributed-systems modules in the Redis 3.x codebase: Replication, Redis Cluster, Redis Sentinel, and CRC16 hash slot calculation. Each module is documented with its purpose, key data structures, API functions, protocols/algorithms, and inter-module relationships.

---

## 1. CRC16 Hash Slot Calculation (`crc16.c`)

### 1.1 Purpose

The CRC16 module provides the hash function used by Redis Cluster to map keys to hash slots. Every key in a Redis Cluster is assigned to one of 16,384 slots via a CRC16 checksum. This module implements the XMODEM/CRC-16/ACORN variant of CRC-16-CCITT.

### 1.2 Key Data Structures

**Lookup table `crc16tab[256]`** -- A pre-computed 256-entry table of 16-bit values for fast CRC computation using the polynomial `x^16 + x^12 + x^5 + 1` (0x1021).

### 1.3 Key API Functions

- **`uint16_t crc16(const char *buf, int len)`** -- Computes the 16-bit CRC of a buffer. Starts with CRC=0x0000, iterates byte-by-byte shifting and XOR-ing against the lookup table (`crc = (crc << 8) ^ crc16tab[((crc >> 8) ^ byte) & 0x00FF]`).

### 1.4 Algorithm Details

- **Polynomial**: 0x1021 (`x^16 + x^12 + x^5 + 1`)
- **Initial value**: 0x0000
- **No input/output reflection** (unlike typical CRC-CCITT)
- **No XOR-out** applied to the final CRC
- **Test vector**: CRC of "123456789" = 0x31C3

### 1.5 Relationship to Other Modules

- **cluster.h / cluster.c**: The `keyHashSlot()` function in `cluster.c` calls `crc16()` and masks the result with `0x3FFF` (14 bits) to produce a hash slot number in [0, 16383]. This is the sole consumer of crc16 in the cluster module.
- **Hash tag support**: Handled in `keyHashSlot()` (cluster.c) by searching for `{...}` patterns in the key name, not in crc16 itself.

---

## 2. Replication (`replication.c`)

### 2.1 Purpose

Implements asynchronous master-slave replication for Redis. The module handles:
- **Full resynchronization**: RDB snapshot transfer (disk-based or diskless/socket-based)
- **Partial resynchronization (PSYNC)**: Incremental sync using a replication backlog buffer
- **Replication backlog**: Circular buffer storing recent write commands
- **Synchronous replication via WAIT command**: Ensures a minimum number of replicas have acknowledged writes
- **Script cache management**: Optimizes EVALSHA replication

### 2.2 Key Data Structures

#### Replication Backlog (in `server` struct)

| Field | Type | Description |
|---|---|---|
| `repl_backlog` | `char*` | Circular buffer storing recent replication stream data |
| `repl_backlog_size` | `long long` | Size of the backlog buffer (bytes) |
| `repl_backlog_idx` | `long long` | Current write position in the circular buffer |
| `repl_backlog_off` | `long long` | Global offset of the first byte in the backlog |
| `repl_backlog_histlen` | `long long` | Amount of valid data currently in the backlog |

#### Replication State (`server` struct fields)

| Field | Type | Description |
|---|---|---|
| `masterhost` | `char*` | Master host address (NULL if this instance is a master) |
| `masterport` | `int` | Master port |
| `master` | `client*` | Client struct representing the connection to the master |
| `cached_master` | `client*` | Cached master client for PSYNC after transient disconnection |
| `repl_state` | `int` | Replication state machine position |
| `master_repl_offset` | `long long` | Global replication offset (as master) or last known offset |
| `repl_down_since` | `time_t` | When the master connection was lost |
| `repl_transfer_s` | `int` | FD for reading from master during sync |
| `repl_transfer_fd` | `int` | FD for writing temp RDB file during sync |
| `repl_transfer_size` | `long long` | Expected size of bulk transfer (-1 before size is known) |
| `repl_transfer_read` | `long long` | Bytes read so far during transfer |
| `repl_transfer_tmpfile` | `char*` | Temp file path for RDB transfer |
| `repl_transfer_lastio` | `time_t` | Last I/O activity timestamp |
| `repl_master_initial_offset` | `long long` | Offset reported by master during full resync |
| `repl_master_runid` | `char[CONFIG_RUN_ID_SIZE+1]` | Master's run ID |
| `slaves` | `list*` | Linked list of connected slave clients |
| `slaveseldb` | `int` | Current DB number for the replication stream |
| `repl_ping_slave_period` | `int` | Seconds between PINGs to slaves |
| `repl_timeout` | `int` | Replication timeout in seconds |
| `repl_diskless_sync` | `int` | Use diskless (socket-based) replication |
| `repl_diskless_sync_delay` | `int` | Delay before starting diskless sync (to batch slaves) |
| `repl_min_slaves_to_write` | `int` | Min slaves required to accept writes |
| `repl_min_slaves_max_lag` | `int` | Max acceptable slave lag for min-slaves-to-write |
| `repl_good_slaves_count` | `int` | Number of slaves within acceptable lag |
| `repl_backlog_time_limit` | `time_t` | How long to keep the backlog with no slaves attached |
| `repl_no_slaves_since` | `time_t` | When the last slave disconnected |
| `repl_disable_tcp_nodelay` | `int` | Disable TCP_NODELAY for slave connections |

**Replication state enum values** (in `server.repl_state`):

| State | Value | Description |
|---|---|---|
| `REPL_STATE_NONE` | - | Not replicating |
| `REPL_STATE_CONNECT` | - | Scheduled to connect |
| `REPL_STATE_CONNECTING` | - | Non-blocking connect in progress |
| `REPL_STATE_RECEIVE_PONG` | - | Waiting for PONG after connect |
| `REPL_STATE_SEND_AUTH` | - | Sending AUTH |
| `REPL_STATE_RECEIVE_AUTH` | - | Waiting for AUTH reply |
| `REPL_STATE_SEND_PORT` | - | Sending REPLCONF listening-port |
| `REPL_STATE_RECEIVE_PORT` | - | Waiting for REPLCONF reply |
| `REPL_STATE_SEND_IP` | - | Sending REPLCONF ip-address |
| `REPL_STATE_RECEIVE_IP` | - | Waiting for REPLCONF reply |
| `REPL_STATE_SEND_CAPA` | - | Sending REPLCONF capa (eof) |
| `REPL_STATE_RECEIVE_CAPA` | - | Waiting for REPLCONF reply |
| `REPL_STATE_SEND_PSYNC` | - | Sending PSYNC command |
| `REPL_STATE_RECEIVE_PSYNC` | - | Waiting for PSYNC reply |
| `REPL_STATE_TRANSFER` | - | Receiving RDB file |
| `REPL_STATE_CONNECTED` | - | Replication active |

**Slave state values** (in `client->replstate`):

| State | Description |
|---|---|
| `SLAVE_STATE_WAIT_BGSAVE_START` | Slave waiting for BGSAVE to begin |
| `SLAVE_STATE_WAIT_BGSAVE_END` | Slave waiting for BGSAVE to complete |
| `SLAVE_STATE_SEND_BULK` | Sending RDB data to slave |
| `SLAVE_STATE_ONLINE` | Slave online and receiving updates |

**Client fields for replication**:

| Field | Type | Description |
|---|---|---|
| `replstate` | `int` | Slave state |
| `repl_ack_off` | `long long` | Offset the slave has acknowledged |
| `repl_ack_time` | `time_t` | Last ACK received time |
| `repl_put_online_on_ack` | `int` | Used for diskless sync finalization |
| `psync_initial_offset` | `long long` | Offset set at full resync start |
| `slave_listening_port` | `int` | Slave's listening port |
| `slave_ip` | `char[NET_IP_STR_LEN]` | Slave's IP address |
| `slave_capa` | `int` | Slave capabilities bitmask |
| `repldbfd` | `int` | FD for reading RDB file from disk |
| `repldboff` | `off_t` | Current offset in RDB file transfer |
| `repldbsize` | `off_t` | Total RDB file size |
| `replpreamble` | `sds`` | Bulk length preamble for RDB transfer |
| `replrunid` | `char[CONFIG_RUN_ID_SIZE+1]` | Master runid (cached for PSYNC) |
| `reploff` | `long long` | Replication offset from master's POV |

**Slave capability flags**:
- `SLAVE_CAPA_EOF` (1): Slave supports diskless replication with EOF marker

**PSYNC return codes**:
| Code | Value | Meaning |
|---|---|---|
| `PSYNC_WRITE_ERROR` | 0 | Error writing PSYNC command |
| `PSYNC_WAIT_REPLY` | 1 | Waiting for master reply |
| `PSYNC_CONTINUE` | 2 | Partial resync accepted |
| `PSYNC_FULLRESYNC` | 3 | Full resync needed |
| `PSYNC_NOT_SUPPORTED` | 4 | Master does not support PSYNC |

#### Replication Script Cache (`server` struct fields)

| Field | Type | Description |
|---|---|---|
| `repl_scriptcache_dict` | `dict*` | Hash table for fast SHA1 lookup |
| `repl_scriptcache_fifo` | `list*` | FIFO list for LRU eviction |
| `repl_scriptcache_size` | `int` | Max entries (default 10000) |

### 2.3 Key API Functions

#### Master-side Functions

- **`void createReplicationBacklog(void)`** -- Allocates the replication backlog buffer, increments `master_repl_offset` by 1. Called when the first slave connects.

- **`void resizeReplicationBacklog(long long newsize)`** -- Resizes the backlog at runtime. Destroys the old buffer (does not copy data) and creates a new empty one.

- **`void freeReplicationBacklog(void)`** -- Frees the backlog. Only allowed when no slaves are connected.

- **`void feedReplicationBacklog(void *ptr, size_t len)`** -- Writes raw data to the circular backlog buffer and increments `master_repl_offset`. Handles wrap-around for circular buffer semantics.

- **`void feedReplicationBacklogWithObject(robj *o)`** -- Wrapper that converts a Redis string/int object to raw bytes and feeds the backlog.

- **`void replicationFeedSlaves(list *slaves, int dictid, robj **argv, int argc)`** -- Propagates a write command to all connected slaves and the replication backlog. Handles emitting SELECT when the DB changes, and formats the command in Redis wire protocol.

- **`void replicationFeedMonitors(client *c, list *monitors, int dictid, robj **argv, int argc)`** -- Propagates command info to MONITOR clients.

- **`long long addReplyReplicationBacklog(client *c, long long offset)`** -- Sends backlog data to a slave starting from a given offset. Handles circular buffer wrap for the reply split. Returns number of bytes sent. Used during PSYNC.

- **`long long getPsyncInitialOffset(void)`** -- Returns the replication offset to use when starting a full resync. Incremented by 1 if no backlog exists (to prevent future PSYNC mismatches).

- **`int masterTryPartialResynchronization(client *c)`** -- The master side of PSYNC. Checks:
  1. Runid matches (rejects on mismatch, unless slave sent "?")
  2. Requested offset is within the backlog range
  3. If successful: sends `+CONTINUE\r\n`, then pushes backlog data, adds slave to `server.slaves`

- **`int replicationSetupSlaveForFullResync(client *slave, long long offset)`** -- Prepares a slave for full sync. Sets replstate to `WAIT_BGSAVE_END`, sends `+FULLRESYNC <runid> <offset>\r\n`. Does NOT send FULLRESYNC to pre-PSYNC slaves.

- **`int startBgsaveForReplication(int mincapa)`** -- Starts a BGSAVE for replication. Chooses disk target (`rdbSaveBackground`) or socket target (`rdbSaveToSlavesSockets`) based on `server.repl_diskless_sync` and the slave's `SLAVE_CAPA_EOF` capability.

- **`void syncCommand(client *c)`** -- Handles the SYNC and PSYNC commands from slaves. Orchestrates full and partial resynchronization by calling `masterTryPartialResynchronization()` for PSYNC, then managing BGSAVE state.

- **`void replconfCommand(client *c)`** -- Handles REPLCONF options: `listening-port`, `ip-address`, `capa` (capabilities negotiation, e.g., `eof` for diskless sync), `ack` (slave offset acknowledgement), `getack` (master requests an ACK).

- **`void putSlaveOnline(client *slave)`** -- Marks a slave as ONLINE, installs the writable event handler. Used after RDB transfer completes.

- **`void sendBulkToSlave(aeEventLoop *el, int fd, void *privdata, int mask)`** -- Sends the RDB file from disk to a slave in chunks. Writes the preamble (bulk length) first, then the RDB data.

- **`void updateSlavesWaitingBgsave(int bgsaveerr, int type)`** -- Called after a BGSAVE completes. For disk-based saves, opens the RDB file and transitions slaves to `SLAVE_STATE_SEND_BULK`. For socket-based saves, sets `repl_put_online_on_ack = 1` to wait for a REPLCONF ACK before going online. Starts a new BGSAVE if more slaves are waiting.

#### Slave-side Functions

- **`int connectWithMaster(void)`** -- Initiates non-blocking connect to master. Registers `syncWithMaster` as the event handler. Sets `repl_state = REPL_STATE_CONNECTING`.

- **`void syncWithMaster(aeEventLoop *el, int fd, void *privdata, int mask)`** -- Primary slave-side replication state machine. Steps:
  1. `CONNECTING`: Delete writable event, send PING
  2. `RECEIVE_PONG`: Read PONG reply
  3. `SEND_AUTH` / `RECEIVE_AUTH`: AUTH exchange
  4. `SEND_PORT` / `RECEIVE_PORT`: REPLCONF listening-port exchange
  5. `SEND_IP` / `RECEIVE_IP`: REPLCONF ip-address exchange
  6. `SEND_CAPA` / `RECEIVE_CAPA`: REPLCONF capa exchange
  7. `SEND_PSYNC` / `RECEIVE_PSYNC`: PSYNC attempt
  8. Falls back to SYNC if PSYNC not supported
  9. Creates temp RDB file, starts `readSyncBulkPayload` for bulk transfer

- **`int slaveTryPartialResynchronization(int fd, int read_reply)`** -- The slave side of PSYNC. Two-phase (write/read) design:
  - Write phase: Sends `PSYNC <runid> <offset>` (uses `cached_master` info or "? -1")
  - Read phase: Parses response: `+FULLRESYNC` stores new master runid/offset, `+CONTINUE` calls `replicationResurrectCachedMaster()`, error falls back to SYNC
  - Returns PSYNC_WRITE_ERROR, PSYNC_WAIT_REPLY, PSYNC_CONTINUE, PSYNC_FULLRESYNC, or PSYNC_NOT_SUPPORTED

- **`void readSyncBulkPayload(aeEventLoop *el, int fd, void *privdata, int mask)`** -- Reads the RDB stream from master. Supports two modes:
  - **Size-prefixed bulk**: Reads `$<size>\r\n` then exactly `<size>` bytes
  - **EOF-marker (diskless)**: Reads `$EOF:<40-byte-delimiter>` then data until the delimiter is matched; removes the delimiter from the end of the file. Flushes old data, loads new RDB, creates master client.

- **`char* sendSynchronousCommand(int flags, int fd, ...)`** -- Sends a command to master and optionally reads the reply. Uses inline Redis protocol. The `flags` bitmask controls read/write: `SYNC_CMD_READ`, `SYNC_CMD_WRITE`, `SYNC_CMD_FULL`.

- **`void replicationSendNewlineToMaster(void)`** -- Sends a newline to master once per second to prevent timeout during RDB loading.

#### Cached Master (PSYNC Support)

- **`void replicationCacheMaster(client *c)`** -- Called when a master connection is lost. Unlinks the client and stores it in `server.cached_master` for potential PSYNC reuse.

- **`void replicationDiscardCachedMaster(void)`** -- Frees the cached master. Called when full resync is needed.

- **`void replicationResurrectCachedMaster(int newfd)`** -- Restores the cached master with a new socket FD after a successful PSYNC. Re-adds to the client list and re-registers event handlers.

#### Synchronous Replication

- **`void waitCommand(client *c)`** -- Implements `WAIT <numreplicas> <timeout>`. Blocks the client until enough replicas acknowledge the write offset or timeout expires.

- **`void replicationRequestAckFromSlaves(void)`** -- Sets `get_ack_from_slaves = 1` to broadcast a GETACK to all slaves.

- **`int replicationCountAcksByOffset(long long offset)`** -- Counts how many online slaves have acknowledged at least the given offset.

- **`void processClientsWaitingReplicas(void)`** -- Iterates clients blocked on WAIT, unblocking those whose replication condition is met.

#### Lifecycle and Control

- **`void replicationCron(void)`** -- Called once per second. Handles: connection timeouts, bulk transfer timeouts, master timeout, reconnection attempts, ACK sending, slave pinging, slave child timeout pings (newlines), slave disconnection for timeouts, idle backlog reclamation, BGSAVE initiation for waiting slaves, min-slaves-to-write refresh.

- **`void replicationSetMaster(char *ip, int port)`** -- Configures this instance as a slave of the given master. Disconnects existing slaves, discards cached master, resets the replication state.

- **`void replicationUnsetMaster(void)`** -- Turns this instance into a standalone master.

- **`void replicationHandleMasterDisconnection(void)`** -- Invoked when the master connection is lost unexpectedly. Sets `repl_state = REPL_STATE_CONNECT` for automatic reconnection.

- **`int slaveIsInHandshakeState(void)`** -- Returns 1 if the instance is in a replication handshake state.

#### Script Cache

- **`void replicationScriptCacheInit(void)`** -- Initializes the script cache data structures (dict + FIFO list).

- **`void replicationScriptCacheFlush(void)`** -- Empties the script cache. Called on full SYNC, AOF rewrite, or when all slaves disconnect.

- **`void replicationScriptCacheAdd(sds sha1)`** -- Adds a script SHA1 to the cache. Evicts the oldest entry if the cache hits the size limit.

- **`int replicationScriptCacheExists(sds sha1)`** -- Checks if a script SHA1 is known to all slaves.

- **`void refreshGoodSlavesCount(void)`** -- Counts slaves with lag <= `min-slaves-max-lag` and updates `server.repl_good_slaves_count`.

- **`char* replicationGetSlaveName(client *c)`** -- Returns a formatted string representing the slave's identity for logging.

- **`long long replicationGetSlaveOffset(void)`** -- Returns the current replication offset from a slave's perspective.

### 2.4 Protocols and Algorithms

#### Full Resynchronization Protocol

```
Slave                               Master
  |                                    |
  |--- SYNC / PSYNC ? -1 ------------>|
  |                                    | (if BGSAVE needed, fork child)
  |<-- +FULLRESYNC <runid> <offset> ---|
  |                                    |
  |    (Master writes RDB to disk)     |
  |    (Master accumulates diffs)      |
  |                                    |
  |    (RDB file sent as bulk data)    |
  |<-- $<size>\r\n<rdb_data> ---------|
  |                                    |
  |    (Slave loads RDB, empties DB)   |
  |    (Master replays accumulated     |
  |     command stream)                |
  |<-- <command stream> --------------|
```

The master forks an RDB child process. Commands arriving during the RDB save are accumulated in the client output buffer. After the RDB is sent, these accumulated commands are replayed. The `server.slaveseldb` field tracks the current DB to emit SELECT when needed.

**Disk-based vs Diskless sync:**

- **Disk-based**: The child writes RDB to `dump.rdb`, master reads it back and sends to slave.
- **Diskless (socket)**: The child writes RDB directly to connected slave sockets. Uses EOF marker format (`$EOF:<40-byte-delimiter>`) since file size is unknown in advance. Master sends `SLAVE_CAPA_EOF` to confirm compatibility. After socket RDB transfer, the slave sends REPLCONF ACK to confirm readiness before the master starts streaming commands.

#### Partial Resynchronization (PSYNC) Protocol

```
Slave                               Master
  |                                    |
  |--- PSYNC <runid> <offset> ------>|
  |                                    | (Check: runid match? offset in backlog?)
  |<-- +CONTINUE ---------------------|
  |<-- <backlog data from offset> ----|
  |    (Slave applies incremental     |
  |     backlog data, normal repl     |
  |     stream resumes)               |
```

If the master runid does not match or the requested offset falls outside the backlog:
```
  |<-- +FULLRESYNC <new_runid> <new_offset> --|
  |    (Fallback to full resync)               |
```

The PSYNC slave reconnection handshake state machine:

1. **First connection or no cached master**: Slave sends `PSYNC ? -1` to request the master's runid and current offset even for a full resync. This populates `repl_master_runid` and `repl_master_initial_offset` so the next disconnection can attempt PSYNC.

2. **Reconnection with cached master**: Slave sends `PSYNC <cached_runid> <cached_offset+1>`. If successful, `replicationResurrectCachedMaster()` restores the cached client structure with the new socket FD. The master sends the backlog from the requested offset and continues normal command streaming.

3. **PSYNC fallback**: If PSYNC is not supported by the master, the slave sends the old-style `SYNC` command and does a full resync.

Master grants PSYNC if:
- The slave's `runid` matches `server.runid`
- The requested `offset` is within `[repl_backlog_off, repl_backlog_off + repl_backlog_histlen]`

#### Replication Backlog Algorithm

- **Circular buffer**: `repl_backlog_idx` is the write position, wrapping at `repl_backlog_size`.
- **Virtual offsets**: `repl_backlog_off` = `master_repl_offset - repl_backlog_histlen + 1`. This maps backlog positions to the global replication offset space.
- **Oldest byte position**: `j = (repl_backlog_idx + (repl_backlog_size - repl_backlog_histlen)) % repl_backlog_size`.
- **Seeking to offset**: `skip = offset - repl_backlog_off`, then `j = (j + skip) % repl_backlog_size`.
- **Split reply**: If the data spans the wrap point, the reply is split into two parts.

The backlog is created on first slave connection, and freed when no slaves remain for `repl_backlog_time_limit` seconds. Creating a new backlog increments `master_repl_offset` by 1 to invalidate any previous PSYNC state.

#### WAIT Command Algorithm

1. When any client calls WAIT, `replicationRequestAckFromSlaves()` sets a flag.
2. In `beforeSleep()`, the server sends `REPLCONF GETACK` to all slaves.
3. Slaves reply with `REPLCONF ACK <offset>` indicating how much they've processed.
4. The blocked client is unblocked when enough slaves have acknowledged the target offset.

#### Slave Election Rank (for cluster failover context)

`clusterGetSlaveRank()` computes how many sibling slaves have a greater replication offset. This rank is used to add a progressive delay before each slave starts its election, so the most up-to-date slave attempts failover first.

### 2.5 Relationships to Other Modules

- **cluster.c**: Cluster failover (`clusterHandleSlaveFailover()`) calls `replicationGetSlaveOffset()` for rank computation. Cluster node discovery triggers `replicationSetMaster()` when a slave learns its master's address. Manual failover uses `replicationGetSlaveOffset()` to check alignment.
- **rdb.c**: `startBgsaveForReplication()` calls `rdbSaveToSlavesSockets()` or `rdbSaveBackground()`. `readSyncBulkPayload()` calls `rdbLoad()`.
- **networking.c / ae.c**: Uses event loop for non-blocking connect, read, and write during sync.
- **scripting.c**: `replicationScriptCacheFlush()` is called when scripts change to ensure EVALSHA can be safely replicated.
- **server.h**: Replication state fields are embedded in the global `server` struct and `client` struct.

---

## 3. Redis Cluster (`cluster.h` and `cluster.c`)

### 3.1 Purpose

Redis Cluster provides a distributed, sharded implementation of Redis with:
- **Automatic data sharding** across 16,384 hash slots
- **Master-slave replication** per shard
- **Automatic failover** when master nodes fail
- **Gossip-based cluster state management**
- **Key migration** between nodes (resharding)
- **Client redirection** (MOVED/ASK) for transparent access

### 3.2 Key Data Structures

#### Constants and Configuration (cluster.h)

| Constant | Value | Description |
|---|---|---|
| `CLUSTER_SLOTS` | 16384 | Total hash slots |
| `CLUSTER_PORT_INCR` | 10000 | Cluster bus = data port + 10000 |
| `CLUSTER_NAMELEN` | 40 | Node name length (SHA1 hex) |
| `CLUSTER_DEFAULT_NODE_TIMEOUT` | 15000 | Default node timeout (ms) |
| `CLUSTER_DEFAULT_SLAVE_VALIDITY` | 10 | Slave data age factor |
| `CLUSTER_DEFAULT_REQUIRE_FULL_COVERAGE` | 1 | Require all slots covered |
| `CLUSTER_FAIL_REPORT_VALIDITY_MULT` | 2 | Fail report validity multiplier |
| `CLUSTER_FAIL_UNDO_TIME_MULT` | 2 | Undo FAIL time multiplier |
| `CLUSTER_FAILOVER_DELAY` | 5 | Failover delay (seconds) |
| `CLUSTER_DEFAULT_MIGRATION_BARRIER` | 1 | Keep at least this many slaves |
| `CLUSTER_MF_TIMEOUT` | 5000 | Manual failover timeout (ms) |
| `CLUSTER_MF_PAUSE_MULT` | 2 | Master pause for manual failover multiplier |
| `CLUSTER_SLAVE_MIGRATION_DELAY` | 5000 | Delay before slave migration (ms) |

#### `clusterLink` -- Connection to a remote node

| Field | Type | Description |
|---|---|---|
| `ctime` | `mstime_t` | Link creation timestamp |
| `fd` | `int` | TCP socket file descriptor |
| `sndbuf` | `sds` | Send buffer for outgoing messages |
| `rcvbuf` | `sds` | Receive buffer for incoming messages |
| `node` | `clusterNode*` | Associated node (may be NULL during handshake) |

#### `clusterNode` -- A node in the cluster

| Field | Type | Description |
|---|---|---|
| `ctime` | `mstime_t` | Node creation time |
| `name[CLUSTER_NAMELEN]` | `char` | 40-byte node identifier (SHA1 hex) |
| `flags` | `int` | Bitmask of CLUSTER_NODE_* flags |
| `configEpoch` | `uint64_t` | Last known configuration epoch |
| `slots[CLUSTER_SLOTS/8]` | `unsigned char` | Bitmap of slots served by this node |
| `numslots` | `int` | Number of slots served |
| `numslaves` | `int` | Number of slave nodes |
| `slaves` | `clusterNode**` | Array of pointers to slave nodes |
| `slaveof` | `clusterNode*` | Master node (NULL if master or unknown) |
| `ping_sent` | `mstime_t` | Timestamp of last PING sent |
| `pong_received` | `mstime_t` | Timestamp of last PONG received |
| `fail_time` | `mstime_t` | When FAIL flag was set |
| `voted_time` | `mstime_t` | Last time voted for a slave of this master |
| `repl_offset_time` | `mstime_t` | Last time replication offset was received |
| `orphaned_time` | `mstime_t` | When this master became orphaned |
| `repl_offset` | `long long` | Last known replication offset |
| `ip[NET_IP_STR_LEN]` | `char` | IP address |
| `port` | `int` | TCP data port |
| `link` | `clusterLink*` | TCP/IP link to this node |
| `fail_reports` | `list*` | List of `clusterNodeFailReport` |

**Node flags**:

| Flag | Value | Meaning |
|---|---|---|
| `CLUSTER_NODE_MASTER` | 1 | Node is a master |
| `CLUSTER_NODE_SLAVE` | 2 | Node is a slave |
| `CLUSTER_NODE_PFAIL` | 4 | Possibly failing (subjective) |
| `CLUSTER_NODE_FAIL` | 8 | Definitely failing (objective) |
| `CLUSTER_NODE_MYSELF` | 16 | This is ourself |
| `CLUSTER_NODE_HANDSHAKE` | 32 | First PING/PONG not yet exchanged |
| `CLUSTER_NODE_NOADDR` | 64 | Address unknown |
| `CLUSTER_NODE_MEET` | 128 | Send MEET message to this node |
| `CLUSTER_NODE_MIGRATE_TO` | 256 | Master eligible for slave migration |

#### `clusterNodeFailReport` -- Failure report from another node

| Field | Type | Description |
|---|---|---|
| `node` | `clusterNode*` | Node reporting the failure |
| `time` | `mstime_t` | Time of the report |

#### `clusterState` -- Global cluster state

| Field | Type | Description |
|---|---|---|
| `myself` | `clusterNode*` | Pointer to our own node |
| `currentEpoch` | `uint64_t` | Current cluster epoch |
| `state` | `int` | CLUSTER_OK or CLUSTER_FAIL |
| `size` | `int` | Number of master nodes with at least one slot |
| `nodes` | `dict*` | name -> clusterNode hash table |
| `nodes_black_list` | `dict*` | Blacklisted node IDs with expiration |
| `migrating_slots_to[CLUSTER_SLOTS]` | `clusterNode*` | Slots being migrated out |
| `importing_slots_from[CLUSTER_SLOTS]` | `clusterNode*` | Slots being imported |
| `slots[CLUSTER_SLOTS]` | `clusterNode*` | Current slot -> node mapping |
| `slots_to_keys` | `zskiplist*` | Sorted set for slot-based key enumeration |

Slave election fields:

| Field | Type | Description |
|---|---|---|
| `failover_auth_time` | `mstime_t` | Scheduled election time |
| `failover_auth_count` | `int` | Votes received for current election |
| `failover_auth_sent` | `int` | Have we sent our vote request? |
| `failover_auth_rank` | `int` | Rank among sibling slaves |
| `failover_auth_epoch` | `uint64_t` | Epoch for current election |
| `cant_failover_reason` | `int` | Why we can't failover |

Manual failover fields:

| Field | Type | Description |
|---|---|---|
| `mf_end` | `mstime_t` | Manual failover deadline (0 = none) |
| `mf_slave` | `clusterNode*` | Slave performing manual failover (master-side) |
| `mf_master_offset` | `long long` | Master offset for MF alignment |
| `mf_can_start` | `int` | Manual failover can begin |

Voting and misc fields:

| Field | Type | Description |
|---|---|---|
| `lastVoteEpoch` | `uint64_t` | Epoch of last vote granted |
| `todo_before_sleep` | `int` | Deferred operation flags |
| `stats_bus_messages_sent` | `long long` | Total messages sent on cluster bus |
| `stats_bus_messages_received` | `long long` | Total messages received |

#### Cluster Message Protocol (wire format)

**`clusterMsg`** -- The cluster bus message header:

| Field | Type | Description |
|---|---|---|
| `sig[4]` | `char` | Signature "RCmb" |
| `totlen` | `uint32_t` | Total message length |
| `ver` | `uint16_t` | Protocol version (0) |
| `type` | `uint16_t` | Message type |
| `count` | `uint16_t` | Gossip entry count (PING/PONG/MEET) |
| `currentEpoch` | `uint64_t` | Sender's current epoch |
| `configEpoch` | `uint64_t` | Config epoch |
| `offset` | `uint64_t` | Replication offset |
| `sender[CLUSTER_NAMELEN]` | `char` | Sender node name |
| `myslots[CLUSTER_SLOTS/8]` | `unsigned char` | Sender's slot bitmap |
| `slaveof[CLUSTER_NAMELEN]` | `char` | Master node name (zeroed if master) |
| `port` | `uint16_t` | Sender's TCP data port |
| `flags` | `uint16_t` | Sender's node flags |
| `state` | `unsigned char` | Cluster state from sender's POV |
| `mflags[3]` | `unsigned char` | Message flags |
| `data` | `union clusterMsgData` | Message payload |

**Message types**:

| Type | Value | Description |
|---|---|---|
| `CLUSTERMSG_TYPE_PING` | 0 | Ping (also heartbeat, carries gossip) |
| `CLUSTERMSG_TYPE_PONG` | 1 | Pong (reply to ping) |
| `CLUSTERMSG_TYPE_MEET` | 2 | Meet (join cluster) |
| `CLUSTERMSG_TYPE_FAIL` | 3 | Node failure announcement |
| `CLUSTERMSG_TYPE_PUBLISH` | 4 | Pub/Sub message propagation |
| `CLUSTERMSG_TYPE_FAILOVER_AUTH_REQUEST` | 5 | Request vote for failover |
| `CLUSTERMSG_TYPE_FAILOVER_AUTH_ACK` | 6 | Grant vote for failover |
| `CLUSTERMSG_TYPE_UPDATE` | 7 | Slot configuration update notification |
| `CLUSTERMSG_TYPE_MFSTART` | 8 | Manual failover start (pause clients) |

**Message flags**:
- `CLUSTERMSG_FLAG0_PAUSED` (1<<0): Master paused for manual failover
- `CLUSTERMSG_FLAG0_FORCEACK` (1<<1): Force vote even if master is up

**Message data types**:
- `clusterMsgDataGossip`: Used in PING/PONG/MEET (array of gossip entries: nodename, ping_sent, pong_received, ip, port, flags)
- `clusterMsgDataFail`: Node name of the failing node
- `clusterMsgDataPublish`: channel_len, message_len, bulk_data[]
- `clusterMsgDataUpdate`: configEpoch, nodename, slots bitmap

**Client redirection error codes**:

| Code | Value | Meaning |
|---|---|---|
| `CLUSTER_REDIR_NONE` | 0 | Local node can serve |
| `CLUSTER_REDIR_CROSS_SLOT` | 1 | Keys span multiple slots |
| `CLUSTER_REDIR_UNSTABLE` | 2 | Slot in migration, try again |
| `CLUSTER_REDIR_ASK` | 3 | ASK redirection |
| `CLUSTER_REDIR_MOVED` | 4 | MOVED redirection |
| `CLUSTER_REDIR_DOWN_STATE` | 5 | Cluster is globally down |
| `CLUSTER_REDIR_DOWN_UNBOUND` | 6 | Slot not bound to any node |

### 3.3 Key API Functions

#### Node Management

- **`clusterNode* createClusterNode(char *nodename, int flags)`** -- Creates a new node with random name if nodename is NULL. Initializes all fields to defaults. Does NOT add to the nodes table.

- **`int clusterAddNode(clusterNode *node)`** -- Adds a node to `server.cluster->nodes` hash table keyed by node name.

- **`void clusterDelNode(clusterNode *delnode)`** -- Removes a node: (1) unassigns its slots, (2) removes all failure reports referencing it, (3) calls `freeClusterNode()`.

- **`void freeClusterNode(clusterNode *n)`** -- Low-level cleanup: clears slaves' master pointers, removes from master's slave list, deletes from nodes dict, frees link and memory.

- **`clusterNode* clusterLookupNode(char *name)`** -- Looks up a node by its 40-byte name in the nodes dictionary.

- **`void clusterRenameNode(clusterNode *node, char *newname)`** -- Renames a node (used during handshake when the real name is discovered).

#### Cluster Initialization and Configuration

- **`void clusterInit(void)`** -- Initializes the `clusterState` structure, loads/creates nodes.conf, locks the config file, starts listening on port+10000 for the cluster bus, initializes `slots_to_keys` skiplist.

- **`int clusterLoadConfig(char *filename)`** -- Parses the nodes.conf config file, reconstructing the cluster topology.

- **`int clusterSaveConfig(int do_fsync)`** -- Writes cluster configuration to nodes.conf. Uses write-padding and ftruncate for atomic replacement.

- **`void clusterReset(int hard)`** -- Soft reset: clears slots, forgets other nodes, turns the node into a master. Hard reset additionally generates a new node ID and resets epochs to 0.

#### Node State and Flags

- **`void markNodeAsFailingIfNeeded(clusterNode *node)`** -- Promotes PFAIL -> FAIL if majority of masters report the node as failing (`clusterNodeFailureReportsCount(node) >= (cluster->size / 2) + 1`). Broadcasts FAIL message.

- **`void clearNodeFailureIfNeeded(clusterNode *node)`** -- Clears FAIL flag: (a) always cleared for slaves/masters without slots if reachable, (b) cleared for masters with slots after `CLUSTER_FAIL_UNDO_TIME_MULT * node_timeout` if no one has taken over.

- **`int clusterNodeAddFailureReport(clusterNode *failing, clusterNode *sender)`** -- Records a failure report from a sender. Returns 1 if new, 0 if existing was updated.

- **`int clusterNodeDelFailureReport(clusterNode *node, clusterNode *sender)`** -- Removes a failure report when the reporting node signals the node is OK again.

- **`int clusterNodeFailureReportsCount(clusterNode *node)`** -- Returns the number of valid external failure reports about this node.

- **`void clusterNodeCleanupFailureReports(clusterNode *node)`** -- Removes reports older than `node_timeout * CLUSTER_FAIL_REPORT_VALIDITY_MULT`.

#### Slot Management

- **`unsigned int keyHashSlot(char *key, int keylen)`** -- Computes hash slot for a key. Uses `crc16` masked to 14 bits. Supports hash tags: if key contains `{...}`, only the content between braces is hashed.

- **`int clusterAddSlot(clusterNode *n, int slot)`** -- Assigns a slot to node `n`. Fails if slot already assigned.

- **`int clusterDelSlot(int slot)`** -- Marks a slot as unassigned. Returns C_OK if the slot was assigned.

- **`int clusterDelNodeSlots(clusterNode *node)`** -- Removes all slots from the given node. Returns count of deleted slots.

- **`void clusterCloseAllSlots(void)`** -- Clears all migrating/importing state for all slots.

- **`int bitmapTestBit(unsigned char *bitmap, int pos)`** -- Tests a bit in a bitmap (used for slot bitmaps).

- **`int clusterNodeGetSlotBit(clusterNode *n, int slot)`** -- Tests if node `n` serves a specific slot.

#### Cluster Bus Messaging

- **`void clusterSendPing(clusterLink *link, int type)`** -- Builds and sends a PING/PONG/MEET packet with gossip sections. Gossip size = max(3, N/10) where N is the number of nodes. Randomly selects gossip entries with bias toward FAIL/PFAIL nodes in the first 2/3 of sampling iterations.

- **`void clusterSendPong(int target)`** -- Broadcasts PONG to all nodes (`CLUSTER_BROADCAST_ALL`) or only local master-slave ring (`CLUSTER_BROADCAST_LOCAL_SLAVES`).

- **`void clusterSendFail(char *nodename)`** -- Broadcasts a FAIL message to all connected nodes.

- **`void clusterSendUpdate(clusterLink *link, clusterNode *node)`** -- Sends an UPDATE message with a node's slot configuration.

- **`void clusterSendPublish(clusterLink *link, robj *channel, robj *message)`** -- Sends a PUBLISH message (broadcast to all nodes if link is NULL).

- **`void clusterBroadcastMessage(void *buf, size_t len)`** -- Broadcasts a raw message buffer to all connected nodes (excluding self and handshake nodes).

- **`void clusterBuildMessageHdr(clusterMsg *hdr, int type)`** -- Fills in the standard cluster message header fields.

- **`void clusterSendMessage(clusterLink *link, unsigned char *msg, size_t msglen)`** -- Queues a message for sending via the link's send buffer.

#### Packet Processing

- **`int clusterProcessPacket(clusterLink *link)`** -- Main packet dispatcher. Validates message format, updates epochs and replication offsets, then dispatches by message type:
  - **PING/MEET**: Updates own IP from socket, replies with PONG, processes gossip
  - **PING/PONG/MEET**: Updates node address, handles handshake completion, detects role changes (master->slave, slave->master), processes slot configuration, checks for config epoch collisions, processes gossip section
  - **FAIL**: Marks the reported node as FAIL
  - **PUBLISH**: Delivers pub/sub message to local subscribers
  - **FAILOVER_AUTH_REQUEST**: Calls `clusterSendFailoverAuthIfNeeded()`
  - **FAILOVER_AUTH_ACK**: Increments vote counter, triggers failover check
  - **MFSTART**: Initiates manual failover on the master side
  - **UPDATE**: Updates slot configuration from the update message

- **`void clusterProcessGossipSection(clusterMsg *hdr, clusterLink *link)`** -- Processes each gossip entry: adds failure reports from master senders, updates node addresses if the node was unreachable, and starts handshakes with unknown nodes.

#### Failover

- **`void clusterHandleSlaveFailover(void)`** -- Slave-side failover logic:
  1. Checks preconditions (is slave, master is FAIL or manual failover, master has slots)
  2. Validates data age against `cluster_slave_validity_factor`
  3. If retry time elapsed, schedules election with delay proportional to slave rank
  4. Sends `FAILOVER_AUTH_REQUEST` to all nodes
  5. If quorum reached, calls `clusterFailoverReplaceYourMaster()`
  6. If not enough votes, logs the reason

- **`void clusterRequestFailoverAuth(void)`** -- Broadcasts a failover authorization request. Sets `CLUSTERMSG_FLAG0_FORCEACK` for manual failovers.

- **`void clusterSendFailoverAuthIfNeeded(clusterNode *node, clusterMsg *request)`** -- Master-side vote grant logic. Grants vote if:
  1. Voter is a master with at least one slot
  2. Request epoch >= current epoch
  3. Has not already voted this epoch
  4. Node is a slave with a FAIL-ing master (or force_ack for manual failover)
  5. Not voted for this master within 2 * node_timeout
  6. Requesting slave's configEpoch >= current slot owner's configEpoch

- **`void clusterFailoverReplaceYourMaster(void)`** -- Executes failover: turns self into master, claims the old master's slots, updates state, broadcasts PONG to alert the cluster.

- **`int clusterGetSlaveRank(void)`** -- Returns the number of sibling slaves with better replication offsets. Rank 0 = most up-to-date slave.

- **`void clusterLogCantFailover(int reason)`** -- Logs why a failover cannot proceed (rate-limited logging).

#### Slave Migration

- **`void clusterHandleSlaveMigration(int max_slaves)`** -- Migrates a slave from a highly-replicated master to an orphaned master. Conditions:
  1. Cluster is OK
  2. Leaving at least `migration-barrier` working slaves behind
  3. This slave has the smallest node ID among slaves of the most-replicated master (candidate)
  4. Target master has been orphaned for > `CLUSTER_SLAVE_MIGRATION_DELAY` (5s)

#### Manual Failover

- **`void resetManualFailover(void)`** -- Clears all manual failover state.

- **`void manualFailoverCheckTimeout(void)`** -- Aborts manual failover if `mf_end` has passed.

- **`void clusterHandleManualFailover(void)`** -- Advances the manual failover state machine on the slave side. When master offset matches slave offset (`mf_master_offset == replicationGetSlaveOffset()`), sets `mf_can_start = 1`.

#### Configuration Epoch Management

- **`uint64_t clusterGetMaxEpoch(void)`** -- Returns the greatest configEpoch across all nodes.

- **`int clusterBumpConfigEpochWithoutConsensus(void)`** -- Generates a new config epoch without cluster agreement. Used when closing imported slots after resharding and for forced failovers.

- **`void clusterHandleConfigEpochCollision(clusterNode *sender)`** -- Resolves config epoch collisions: the node with the lexicographically smaller node ID increments its epoch.

#### Cluster State Management

- **`void clusterUpdateState(void)`** -- Evaluates cluster health: checks if all slots are covered (when `require_full_coverage` is set), computes reachable master count vs. quorum. Sets `CLUSTER_OK` or `CLUSTER_FAIL`. Implements a delay before a master rejoins as writable after being partitioned.

#### Client-Serving Functions

- **`clusterNode* getNodeByQuery(client *c, struct redisCommand *cmd, robj **argv, int argc, int *hashslot, int *error_code)`** -- Determines which node should serve a command. Checks hash slot consistency, migrating/importing state, cluster health. Handles MULTI/EXEC contexts, read-only clients on slaves, ASKING clients.

- **`void clusterRedirectClient(client *c, clusterNode *n, int hashslot, int error_code)`** -- Sends the appropriate error/redirection reply: CROSSSLOT, TRYAGAIN, CLUSTERDOWN, MOVED, or ASK.

- **`int clusterRedirectBlockedClientIfNeeded(client *c)`** -- Unblocks clients waiting on keys whose slots are no longer served by this node.

#### Cron and Housekeeping

- **`void clusterCron(void)`** -- Called 10 times/second. Reconnects disconnected nodes, pings nodes needing contact, marks nodes as PFAIL if PING timeout exceeds `node_timeout`, handles slave failover/migration/manual-failover logic, updates cluster state.

- **`void clusterBeforeSleep(void)`** -- Processes deferred operations flagged via `todo_before_sleep`: failover handling, state update, config save with optional fsync.

- **`void clusterDoBeforeSleep(int flags)`** -- Sets bits in `todo_before_sleep` to defer operations.

#### Blacklist

- **`void clusterBlacklistAddNode(clusterNode *node)`** -- Adds a node ID to the blacklist for 60 seconds, preventing it from being re-added (used by CLUSTER FORGET).

- **`int clusterBlacklistExists(char *nodeid)`** -- Checks if a node ID is currently blacklisted.

#### Commands

- **`void clusterCommand(client *c)`** -- Dispatches all CLUSTER subcommands: MEET, NODES, MYID, SLOTS, FLUSHSLOTS, ADDSLOTS, DELSLOTS, SETSLOT (MIGRATING/IMPORTING/STABLE/NODE), BUMPEPOCH, INFO, SAVECONFIG, KEYSLOT, COUNTKEYSINSLOT, GETKEYSINSLOT, FORGET, REPLICATE, SLAVES, COUNT-FAILURE-REPORTS, FAILOVER (with FORCE/TAKEOVER), SET-CONFIG-EPOCH, RESET (SOFT/HARD).

- **`void askingCommand(client *c)`** -- Sets the CLIENT_ASKING flag for redirect handling during resharding.

- **`void readonlyCommand(client *c)` / `readwriteCommand(client *c)`** -- Controls read-only mode for slave nodes.

- **`void dumpCommand(client *c)`** -- Serializes a value to the DUMP format (RDB-like).

- **`void restoreCommand(client *c)`** -- Deserializes a DUMP payload and stores the key.

- **`void migrateCommand(client *c)`** -- Atomically transfers keys between Redis instances using the DUMP/RESTORE protocol. Supports caching of TCP connections.

### 3.4 Protocols and Algorithms

#### Cluster Bus Protocol

All cluster nodes communicate via a separate TCP connection on `data_port + 10000`. Messages are binary, prefixed with the "RCmb" signature. The header contains the sender's identity, cluster configuration information (slot bitmap, epochs, replication offset), and gossip entries for failure detection.

**Message processing flow**:
1. Data arrives on the cluster bus socket
2. `clusterReadHandler()` accumulates data into `link->rcvbuf`
3. When a complete message is assembled (determined by the `totlen` field), `clusterProcessPacket()` is called
4. The packet is validated and dispatched by type

#### Gossip Protocol

**Purpose**: Nodes discover each other's state (liveness, slots, epoch, role) through periodic gossip messages piggybacked on PING/PONG/MEET packets.

**How it works**:
1. Each PING/PONG packet includes `count` gossip entries (at least 3, ideally `N/10` where N is the total number of nodes).
2. Gossip entries are selected randomly from the known nodes dictionary, with bias toward PFAIL/FAIL nodes in the first 2/3 of the sampling iterations.
3. Each gossip entry contains: node name, ping_sent, pong_received, IP, port, flags.
4. Upon receiving gossip, each node:
   - Updates failure reports (only trusts reports from master nodes about other nodes)
   - Checks for unreachable nodes and tries to update their address
   - Discovers unknown nodes and starts handshake

**Probability analysis** (from source comments): With 1/10 node count as gossip entries and ~8 packets exchanged per `node_timeout*2` window, the probability of a PFAIL node being gossiped to enough masters to reach FAIL quorum is ~80% of the cluster size, ensuring reliable failure detection.

#### Failure Detection

**PFAIL (Possible Failure)**: Set when a node does not reply to a PING within `node_timeout` milliseconds. This is a local, subjective decision.

**FAIL (Confirmed Failure)**: Set when the majority of masters (including self, if a master) have reported the node as failing. Requires `(cluster->size / 2) + 1` failure reports. The FAIL state is broadcast to all nodes via a FAIL message for fast propagation.

**Failure reports**: Valid for `node_timeout * CLUSTER_FAIL_REPORT_VALIDITY_MULT` (2x). Expired reports are cleaned up by `clusterNodeCleanupFailureReports()`.

**PFAIL reversal**: Cleared automatically when a PONG is received from the node. FAIL reversal: Always cleared for slaves and slot-less masters if reachable. For masters with slots, cleared after `node_timeout * CLUSTER_FAIL_UNDO_TIME_MULT` (2x) if no one has claimed the slots.

#### Handshake Protocol

When a node discovers an unknown node via gossip:
1. Creates a `clusterNode` with a random temporary name, flags = HANDSHAKE|MEET
2. On connection, sends a MEET message (special PING that forces the receiver to add the sender)
3. Receiver replies with PONG containing its real node name
4. Sender renames the node to the real name and removes HANDSHAKE flag
5. Handshake nodes are garbage-collected if they don't complete within `node_timeout` (min 1 second)

The `CLUSTER NODES MEET <ip> <port>` command initiates handshake with a given address.

#### Failover Algorithm (Automatic)

1. **Detection**: A slave detects its master is in FAIL state and the master served at least one slot.
2. **Data age check**: The slave must have been disconnected from its master for no more than `cluster_node_timeout * cluster_slave_validity_factor + repl_ping_slave_period`. If the data is too old, failover is aborted.
3. **Rank computation**: `clusterGetSlaveRank()` counts how many sibling slaves have a better replication offset.
4. **Election scheduling**: The slave schedules its election attempt at time `now + 500ms + random(0,500ms) + rank * 1000ms`. Slaves with better replication offsets start elections earlier.
5. **Offset broadcasting**: Before the election, the slave broadcasts a PONG to local siblings so they can update their rank information.
6. **Epoch increment**: When the scheduled time arrives, the slave increments `currentEpoch`, sets `failover_auth_epoch`, and broadcasts `FAILOVER_AUTH_REQUEST`.
7. **Vote collection**: Masters vote by sending `FAILOVER_AUTH_ACK`. A master votes only if:
   - It is a master serving at least one slot
   - Request epoch >= its current epoch
   - It hasn't voted in this epoch
   - The requesting node is a slave whose master is FAIL (or force_ack for manual failover)
   - The requesting slave's configEpoch >= current slot owner's configEpoch
   - It hasn't voted for this master within 2 * node_timeout
8. **Quorum check**: When `failover_auth_count >= (cluster->size / 2) + 1`, the slave wins.
9. **Promotion**: `clusterFailoverReplaceYourMaster()` turns the slave into a master, claims the old master's slots, and broadcasts a PONG so all nodes learn of the change.
10. **Election timeout**: If the election is not won within `MIN(node_timeout*2, 2000)` ms, it expires and a new election can be scheduled.

#### Slot Configuration Update Algorithm

When a node receives a PING/PONG/MEET or UPDATE message with slot information:
1. For each slot claimed by the sender or the reported node:
   - If the slot is currently unassigned: bind it to the new owner
   - If the new owner has a greater `configEpoch` than the current owner: reassign the slot
   - If the slot was importing from the new owner: skip (manual resharding in progress)
2. If slots were reassigned from `curmaster` to a new master and `curmaster` now has 0 slots, reconfigure as a slave of the new master (failover detected).
3. If slots were reassigned from this node to another, delete all keys in those slots (dirty slots).

#### Manual Failover Protocol

1. Slave sends `MFSTART` message to its master
2. Master pauses clients for `2 * CLUSTER_MF_TIMEOUT` (10 seconds) and starts flagging PING packets with `CLUSTERMSG_FLAG0_PAUSED`
3. Master also sends its current replication offset with the PAUSED flag
4. Slave waits until its replication offset matches the master's offset (all data replicated)
5. Slave sets `mf_can_start = 1` and normal failover logic takes over, with `CLUSTERMSG_FLAG0_FORCEACK` set so masters vote even though the master is technically up
6. `CLUSTER FAILOVER FORCE` skips the offset alignment check and force-fails over immediately
7. `CLUSTER FAILOVER TAKEOVER` also generates a new config epoch without consensus and claims the slots immediately

#### Slave Migration Algorithm

1. Identify orphaned masters: masters with > 0 slots, `MIGRATE_TO` flag set, but 0 non-failing slaves.
2. Identify the candidate: the slave with the smallest node ID among the most-replicated master's slaves.
3. If the candidate is this node, the current master has > `migration-barrier` working slaves, and the orphaned master has been orphaned for > `CLUSTER_SLAVE_MIGRATION_DELAY` (5 seconds): execute the migration by calling `clusterSetMaster(target)`.

#### Hash Slot Calculation

```
keyHashSlot(key, keylen):
  if key contains '{':
    find matching '}'
    if found and contents non-empty:
      return crc16(contents, content_len) & 0x3FFF
  return crc16(key, keylen) & 0x3FFF
```

#### Client Redirection

1. `getNodeByQuery()` analyzes each command's keys to determine the responsible node.
2. If keys span multiple slots: return `-CROSSSLOT` error
3. If the slot is migrating away and keys are missing: return `-ASK <slot> <target_ip>:<target_port>`
4. If the slot is not served locally: return `-MOVED <slot> <target_ip>:<target_port>`
5. After receiving ASK, the client sends `ASKING` then retries the command. The target node processes the ASK if the slot is in importing state.
6. For read-only clients on slaves, commands with `CMD_READONLY` flag are served locally if the slave's master owns the slot.

### 3.5 Relationships to Other Modules

- **replication.c**: Cluster failover calls `replicationSetMaster()`, `replicationUnsetMaster()`, `replicationGetSlaveOffset()`. Node role changes (master->slave) propagate to replication state.
- **crc16.c**: `keyHashSlot()` calls `crc16()` for hash slot computation.
- **pubsub.c**: `clusterSendPublish()` and `clusterProcessPacket()` (PUBLISH type) propagate pub/sub messages across the cluster.
- **db.c**: Slot management uses `countKeysInSlot()`, `delKeysInSlot()`, `getKeysInSlot()` for key enumeration.
- **server.h**: Cluster state is embedded in the global `server` struct as `server.cluster`. The `server.cluster_enabled` flag gates all cluster functionality.
- **config.c**: `clusterSaveConfig()` and `clusterLoadConfig()` persist and restore the cluster topology.
- **networking.c / ae.c**: Cluster bus uses event loop for non-blocking I/O.

---

## 4. Redis Sentinel (`sentinel.c`)

### 4.1 Purpose

Redis Sentinel provides high availability for Redis master-slave setups. It monitors master and slave instances, detects failures, performs automatic failover, and notifies clients and administrators of configuration changes. Key capabilities:

- **Monitoring**: Continuously checks if master and slave instances are reachable
- **Notification**: Alerts administrators via Pub/Sub and external scripts
- **Automatic failover**: Elects a leader, promotes a slave, reconfigures other slaves
- **Configuration provider**: Acts as a source of truth for the current master address
- **Distributed coordination**: Multiple Sentinels collaborate via Pub/Sub and direct commands

### 4.2 Key Data Structures

#### Constants

| Constant | Value | Description |
|---|---|---|
| `REDIS_SENTINEL_PORT` | 26379 | Default Sentinel port |
| `SENTINEL_INFO_PERIOD` | 10000 | INFO command period (ms) |
| `SENTINEL_PING_PERIOD` | 1000 | PING command period (ms) |
| `SENTINEL_ASK_PERIOD` | 1000 | IS-MASTER-DOWN-BY-ADDR period (ms) |
| `SENTINEL_PUBLISH_PERIOD` | 2000 | Hello message period (ms) |
| `SENTINEL_DEFAULT_DOWN_AFTER` | 30000 | Default down_after_period (ms) |
| `SENTINEL_TILT_TRIGGER` | 2000 | Time delta to enter TILT mode (ms) |
| `SENTINEL_TILT_PERIOD` | 30000 | TILT mode duration (ms) |
| `SENTINEL_ELECTION_TIMEOUT` | 10000 | Failover election timeout (ms) |
| `SENTINEL_MAX_DESYNC` | 1000 | Random desync for election (ms) |
| `SENTINEL_DEFAULT_FAILOVER_TIMEOUT` | 180000 | Overall failover timeout (3 min) |
| `SENTINEL_DEFAULT_PARALLEL_SYNCS` | 1 | Default parallel syncs |
| `SENTINEL_DEFAULT_SLAVE_PRIORITY` | 100 | Default slave priority |
| `SENTINEL_SLAVE_RECONF_TIMEOUT` | 10000 | Slave reconfiguration timeout (ms) |
| `SENTINEL_HELLO_CHANNEL` | `__sentinel__:hello` | Pub/Sub channel for Sentinel discovery |

#### `sentinelAddr` -- IP/port pair

| Field | Type | Description |
|---|---|---|
| `ip` | `char*` | IP address string |
| `port` | `int` | Port number |

#### `instanceLink` -- Shared connection to a Redis instance

| Field | Type | Description |
|---|---|---|
| `refcount` | `int` | Reference count (shared among sentinelRedisInstances) |
| `disconnected` | `int` | Non-zero if either connection (cc or pc) is down |
| `pending_commands` | `int` | Commands sent but not yet replied |
| `cc` | `redisAsyncContext*` | Hiredis async context for commands |
| `pc` | `redisAsyncContext*` | Hiredis async context for Pub/Sub |
| `cc_conn_time` | `mstime_t` | Command connection establishment time |
| `pc_conn_time` | `mstime_t` | Pub/Sub connection establishment time |
| `pc_last_activity` | `mstime_t` | Last Pub/Sub activity timestamp |
| `last_avail_time` | `mstime_t` | Last valid ping/pong reply time |
| `act_ping_time` | `mstime_t` | Time of pending ping (0 if pong received) |
| `last_ping_time` | `mstime_t` | Time of last ping sent |
| `last_pong_time` | `mstime_t` | Time of last pong reply (any reply) |
| `last_reconn_time` | `mstime_t` | Last reconnection attempt time |

**Key design choice**: `instanceLink` is reference-counted and shared among multiple `sentinelRedisInstance` objects that refer to the same physical Sentinel. This avoids having N*M connections for N Sentinels monitoring M masters.

#### `sentinelRedisInstance` -- Monitored Redis/Sentinel instance

**Instance flags (`SRI_*`)**:

| Flag | Value | Description |
|---|---|---|
| `SRI_MASTER` | (1<<0) | Instance is a master |
| `SRI_SLAVE` | (1<<1) | Instance is a slave |
| `SRI_SENTINEL` | (1<<2) | Instance is a sentinel |
| `SRI_S_DOWN` | (1<<3) | Subjectively down |
| `SRI_O_DOWN` | (1<<4) | Objectively down |
| `SRI_MASTER_DOWN` | (1<<5) | Sentinel believes its master is down |
| `SRI_FAILOVER_IN_PROGRESS` | (1<<6) | Failover in progress |
| `SRI_PROMOTED` | (1<<7) | Slave selected for promotion |
| `SRI_RECONF_SENT` | (1<<8) | SLAVEOF <newmaster> sent |
| `SRI_RECONF_INPROG` | (1<<9) | Slave sync in progress |
| `SRI_RECONF_DONE` | (1<<10) | Slave sync completed |
| `SRI_FORCE_FAILOVER` | (1<<11) | Force failover even without election |
| `SRI_SCRIPT_KILL_SENT` | (1<<12) | SCRIPT KILL already sent |

**Core fields**:

| Field | Type | Description |
|---|---|---|
| `flags` | `int` | SRI_* bitmask |
| `name` | `char*` | Master name (or ip:port for slaves/sentinels) |
| `runid` | `char*` | Redis run ID (or Sentinel ID) |
| `config_epoch` | `uint64_t` | Configuration epoch |
| `addr` | `sentinelAddr*` | IP and port |
| `link` | `instanceLink*` | Async hiredis connection (may be shared) |
| `last_pub_time` | `mstime_t` | Last hello message publish time |
| `last_hello_time` | `mstime_t` | Last hello from this Sentinel (Sentinels only) |
| `last_master_down_reply_time` | `mstime_t` | Last is-master-down reply time |
| `s_down_since_time` | `mstime_t` | When SDOWN was set |
| `o_down_since_time` | `mstime_t` | When ODOWN was set |
| `down_after_period` | `mstime_t` | Milliseconds before considering the instance down |
| `info_refresh` | `mstime_t` | Last INFO command response time |

**Role tracking**:

| Field | Type | Description |
|---|---|---|
| `role_reported` | `int` | Role reported in INFO (SRI_MASTER or SRI_SLAVE) |
| `role_reported_time` | `mstime_t` | When the role was last confirmed |
| `slave_conf_change_time` | `mstime_t` | Last slave master address change |

**Master-specific fields**:

| Field | Type | Description |
|---|---|---|
| `sentinels` | `dict*` | Other Sentinels monitoring this master |
| `slaves` | `dict*` | Slaves of this master |
| `quorum` | `unsigned int` | Number of Sentinels needed for ODOWN/failover |
| `parallel_syncs` | `int` | Max concurrent SLAVEOF reconfigurations |
| `auth_pass` | `char*` | Password for AUTH |

**Slave-specific fields**:

| Field | Type | Description |
|---|---|---|
| `master_link_down_time` | `mstime_t` | How long master link has been down |
| `slave_priority` | `int` | Slave priority (0 = never promote) |
| `slave_reconf_sent_time` | `mstime_t` | When SLAVEOF was sent to this slave |
| `master` | `sentinelRedisInstance*` | Parent master instance |
| `slave_master_host` | `char*` | Master host reported by slave's INFO |
| `slave_master_port` | `int` | Master port reported by slave's INFO |
| `slave_master_link_status` | `int` | UP or DOWN |
| `slave_repl_offset` | `unsigned long long` | Slave replication offset |

**Failover state fields**:

| Field | Type | Description |
|---|---|---|
| `leader` | `char*` | Runid of the voted-for leader |
| `leader_epoch` | `uint64_t` | Epoch of the leader vote |
| `failover_epoch` | `uint64_t` | Epoch at failover start |
| `failover_state` | `int` | Current failover state machine position |
| `failover_state_change_time` | `mstime_t` | When failover state changed |
| `failover_start_time` | `mstime_t` | When the last failover started |
| `failover_timeout` | `mstime_t` | Max failover duration |
| `failover_delay_logged` | `mstime_t` | For rate-limiting delay logging |
| `promoted_slave` | `sentinelRedisInstance*` | The slave being promoted |
| `notification_script` | `char*` | Path to notification script |
| `client_reconfig_script` | `char*` | Path to client reconfiguration script |
| `info` | `sds` | Cached INFO output |

**Failover state machine values**:

| State | Value | Description |
|---|---|---|
| `SENTINEL_FAILOVER_STATE_NONE` | 0 | No failover in progress |
| `SENTINEL_FAILOVER_STATE_WAIT_START` | 1 | Waiting election |
| `SENTINEL_FAILOVER_STATE_SELECT_SLAVE` | 2 | Selecting slave to promote |
| `SENTINEL_FAILOVER_STATE_SEND_SLAVEOF_NOONE` | 3 | Sending SLAVEOF NO ONE |
| `SENTINEL_FAILOVER_STATE_WAIT_PROMOTION` | 4 | Waiting for slave->master promotion |
| `SENTINEL_FAILOVER_STATE_RECONF_SLAVES` | 5 | Reconfiguring remaining slaves |
| `SENTINEL_FAILOVER_STATE_UPDATE_CONFIG` | 6 | Final config update |

#### `sentinelState` -- Global Sentinel state

| Field | Type | Description |
|---|---|---|
| `myid` | `char[CONFIG_RUN_ID_SIZE+1]` | This Sentinel's unique ID |
| `current_epoch` | `uint64_t` | Current epoch (incremented on failover) |
| `masters` | `dict*` | name -> sentinelRedisInstance (monitored masters) |
| `tilt` | `int` | TILT mode flag |
| `running_scripts` | `int` | Currently executing script count |
| `tilt_start_time` | `mstime_t` | When TILT mode started |
| `previous_time` | `mstime_t` | Last timer invocation time |
| `scripts_queue` | `list*` | Queue of script jobs |
| `announce_ip` | `char*` | Announced IP for NAT/port forwarding |
| `announce_port` | `int` | Announced port |
| `simfailure_flags` | `unsigned long` | Failure simulation flags |
| `deny_scripts_reconfig` | `int` | Whether to deny script path reconfiguration |

#### `sentinelScriptJob` -- Queued script execution

| Field | Type | Description |
|---|---|---|
| `flags` | `int` | SENTINEL_SCRIPT_* |
| `retry_num` | `int` | Retry attempt count |
| `argv` | `char**` | Script arguments |
| `start_time` | `mstime_t` | Execution start (or 0 if allowed to run, or future time for retry) |
| `pid` | `pid_t` | Child process PID |

### 4.3 Key API Functions

#### Initialization and Configuration

- **`void initSentinel(void)`** -- Replaces Redis commands with the Sentinel command set (ping, sentinel, subscribe, unsubscribe, psubscribe, punsubscribe, publish, info, role, client, shutdown). Initializes `sentinelState`.

- **`void sentinelIsRunning(void)`** -- Validates the config file is writable, generates and persists a random Sentinel ID if not already set.

- **`char* sentinelHandleConfiguration(char **argv, int argc)`** -- Parses Sentinel configuration directives: `monitor`, `down-after-milliseconds`, `failover-timeout`, `parallel-syncs`, `notification-script`, `client-reconfig-script`, `auth-pass`, `current-epoch`, `myid`, `config-epoch`, `leader-epoch`, `known-slave`, `known-sentinel`, `announce-ip`, `announce-port`, `deny-scripts-reconfig`.

- **`void sentinelFlushConfig(void)`** -- Persists the current Sentinel configuration (monitored masters, known slaves/sentinels, epochs, etc.) to the config file with fsync. Uses the config rewriting engine.

#### Instance Management

- **`sentinelRedisInstance* createSentinelRedisInstance(char *name, int flags, char *hostname, int port, int quorum, sentinelRedisInstance *master)`** -- Creates a monitored instance. Adds to the appropriate dictionary (sentinel.masters, master->slaves, or master->sentinels). For slaves, auto-generates name as `ip:port`. Initializes all failover state to defaults.

- **`void releaseSentinelRedisInstance(sentinelRedisInstance *ri)`** -- Frees an instance and its connections, slaves, and sentinels.

- **`sentinelRedisInstance* sentinelGetMasterByName(char *name)`** -- Looks up a master by name in `sentinel.masters`.

- **`void sentinelResetMaster(sentinelRedisInstance *ri, int flags)`** -- Resets master state: removes slaves and sentinels, disconnects, clears failover flags. Optionally preserves known sentinels.

- **`int sentinelResetMasterAndChangeAddress(sentinelRedisInstance *master, char *ip, int port)`** -- Resets a master and switches its address. Preserves existing slaves (asides from the one at the new address, which becomes the master). The old master address is added as a slave.

#### Monitoring

- **`void sentinelSendPeriodicCommands(sentinelRedisInstance *ri)`** -- Sends periodic INFO, PING, and PUBLISH hello messages. INFO is sent to masters and slaves at the configured period (faster for slaves of ODOWN masters). PING is sent to all instances when the last pong is older than the down_after_period. Hello messages are published every `SENTINEL_PUBLISH_PERIOD` ms.

- **`int sentinelSendPing(sentinelRedisInstance *ri)`** -- Sends a PING command. Updates `act_ping_time` if no pending ping (i.e., previous pong received).

- **`void sentinelReconnectInstance(sentinelRedisInstance *ri)`** -- Reconnects the command connection and Pub/Sub connection. Subscribes to `__sentinel__:hello` for master and slave Pub/Sub connections. Sends AUTH if needed, sets CLIENT SETNAME. Rate-limited to one attempt per second.

- **`int sentinelTryConnectionSharing(sentinelRedisInstance *ri)`** -- Shares the `instanceLink` with another sentinel monitoring the same physical Sentinel but under a different master. Only applicable to SRI_SENTINEL instances. Reduces connection and PING count.

- **`int sentinelUpdateSentinelAddressInAllMasters(sentinelRedisInstance *ri)`** -- Updates a Sentinel's address across all masters that know it (triggered by address change in hello messages).

#### INFO Processing

- **`void sentinelRefreshInstanceInfo(sentinelRedisInstance *ri, const char *info)`** -- Parses the Redis INFO output. Extracts: `run_id`, slave list (old and new format), `master_link_down_since_seconds`, `role`, `master_host`, `master_port`, `master_link_status`, `slave_priority`, `slave_repl_offset`. Handles role change detection and triggers failover state machine transitions.

- **`void sentinelInfoReplyCallback(redisAsyncContext *c, void *reply, void *privdata)`** -- INFO reply callback; calls `sentinelRefreshInstanceInfo()`.

- **`void sentinelPingReplyCallback(redisAsyncContext *c, void *reply, void *privdata)`** -- PING reply callback. Accepts PONG, LOADING, MASTERDOWN as valid responses. If BUSY and SDOWN, sends SCRIPT KILL. Updates `last_avail_time` and `act_ping_time`.

#### Subjective and Objective Down Detection

- **`void sentinelCheckSubjectivelyDown(sentinelRedisInstance *ri)`** -- Sets SRI_S_DOWN if:
  - Pending ping has been unacknowledged for > `down_after_period`
  - OR the instance is a master reporting itself as a slave for > `down_after_period + 2*INFO_PERIOD`
  - Also reconnects if ping is pending for > `down_after_period/2` or Pub/Sub has been silent for > `3*PUBLISH_PERIOD`

- **`void sentinelCheckObjectivelyDown(sentinelRedisInstance *master)`** -- Sets SRI_O_DOWN if `quorum` Sentinels (including self, if SDOWN) have the SRI_MASTER_DOWN flag set. Counts self + Sentinels with SRI_MASTER_DOWN.

#### Hello Messages (Sentinel Discovery)

- **`void sentinelProcessHelloMessage(char *hello, int hello_len)`** -- Parses a hello message: `ip,port,runid,current_epoch,master_name,master_ip,master_port,master_config_epoch`. Discovers new Sentinels, detects address switches, updates `current_epoch` if a newer one is reported, applies master configuration updates if `config_epoch` in the message is newer.

- **`int sentinelSendHello(sentinelRedisInstance *ri)`** -- Publishes a hello message via Pub/Sub containing this Sentinel's IP, port, runid, current_epoch, and the master's name, IP, port, config_epoch. Handles announce_ip/announce_port for NAT support.

- **`int sentinelForceHelloUpdateForMaster(sentinelRedisInstance *master)`** -- Forces delivery of hello messages by resetting `last_pub_time` for the master and all its Sentinels/slaves.

#### Leader Election and Voting

- **`void sentinelAskMasterStateToOtherSentinels(sentinelRedisInstance *master, int flags)`** -- Sends `SENTINEL IS-MASTER-DOWN-BY-ADDR` to all known Sentinels. When a failover is in progress (state > NONE), appends this Sentinel's runid to request votes. Clears stale `SRI_MASTER_DOWN` flags after `5*ASK_PERIOD`.

- **`char* sentinelVoteLeader(sentinelRedisInstance *master, uint64_t req_epoch, char *req_runid, uint64_t *leader_epoch)`** -- Casts a vote for the specified runid if:
  1. `req_epoch > current_epoch` (updates current_epoch)
  2. `master->leader_epoch < req_epoch` and `current_epoch <= req_epoch`
  Records the vote and persists config. If voting for someone else, adds a random delay to the local `failover_start_time` for desynchronization.

- **`char* sentinelGetLeader(sentinelRedisInstance *master, uint64_t epoch)`** -- Determines the failover leader by tallying votes from all Sentinels (including self, who votes for the current frontrunner or self). Winner must have both:
  1. Absolute majority: > (voters / 2) votes
  2. Quorum: >= master->quorum votes

#### Failover State Machine

- **`void sentinelStartFailover(sentinelRedisInstance *master)`** -- Initializes failover: sets state to WAIT_START, increments `current_epoch`, sets `failover_epoch`, flags `SRI_FAILOVER_IN_PROGRESS`.

- **`int sentinelStartFailoverIfNeeded(sentinelRedisInstance *master)`** -- Starts failover if: master is ODOWN, no failover already in progress, last failover was more than `2*failover_timeout` ago.

- **`void sentinelFailoverWaitStart(sentinelRedisInstance *ri)`** -- First failover state. Checks if this Sentinel is the leader via `sentinelGetLeader()`. If leader (or user-forced), transitions to SELECT_SLAVE. If not leader, aborts after `MIN(ELECTION_TIMEOUT, failover_timeout)`.

- **`void sentinelFailoverSelectSlave(sentinelRedisInstance *ri)`** -- Second failover state. Calls `sentinelSelectSlave()` and transitions to SEND_SLAVEOF_NOONE. Aborts if no suitable slave found.

- **`void sentinelFailoverSendSlaveOfNoOne(sentinelRedisInstance *ri)`** -- Sends `SLAVEOF NO ONE` (via MULTI/EXEC transaction also including CONFIG REWRITE, CLIENT KILL TYPE normal, EXEC) to the chosen slave. Transitions to WAIT_PROMOTION.

- **`void sentinelFailoverWaitPromotion(sentinelRedisInstance *ri)`** -- Monitors the slave's INFO output for role change to master. Timeout aborts the failover.

- **`void sentinelFailoverReconfNextSlave(sentinelRedisInstance *master)`** -- Reconfigures remaining slaves to replicate from the new master. Respects `parallel_syncs` limit. Tracks SRI_RECONF_SENT, SRI_RECONF_INPROG, SRI_RECONF_DONE states. Timeout on SRI_RECONF_SENT transitions to SRI_RECONF_DONE.

- **`void sentinelFailoverDetectEnd(sentinelRedisInstance *master)`** -- Checks if all reachable slaves have been reconfigured. On timeout, sends best-effort SLAVEOF commands to remaining slaves. Transitions to UPDATE_CONFIG state.

- **`void sentinelFailoverSwitchToPromotedSlave(sentinelRedisInstance *master)`** -- Final failover step. Calls `sentinelResetMasterAndChangeAddress()` to swap the master address with the promoted slave's address.

- **`void sentinelAbortFailover(sentinelRedisInstance *ri)`** -- Aborts failover (only before WAIT_PROMOTION completes). Clears failover flags and promoted slave status.

- **`void sentinelFailoverStateMachine(sentinelRedisInstance *ri)`** -- Dispatches based on `failover_state` to the appropriate handler function.

#### Slave Selection

- **`sentinelRedisInstance* sentinelSelectSlave(sentinelRedisInstance *master)`** -- Selects the best slave for promotion. Excludes slaves that are: SDOWN, ODOWN, disconnected, no recent ping (within 5*PING_PERIOD), priority 0, stale INFO, master_link_down too long. Sorts remaining slaves by:
  1. Lower `slave_priority` (primary)
  2. Greater `slave_repl_offset` (more up-to-date data)
  3. Lexicographically smaller `runid` (deterministic tie-breaker)

#### Slave Reconfiguration

- **`int sentinelSendSlaveOf(sentinelRedisInstance *ri, char *host, int port)`** -- Sends a MULTI/EXEC transaction containing: SLAVEOF, CONFIG REWRITE, CLIENT KILL TYPE normal, EXEC. This ensures atomic application and persistence.

#### Script Execution

- **`void sentinelScheduleScriptExecution(char *path, ...)`** -- Queues a script for execution. Enforces a max queue size (256).

- **`void sentinelRunPendingScripts(void)`** -- Forks and executes up to `SENTINEL_SCRIPT_MAX_RUNNING` (16) scripts concurrently.

- **`void sentinelCollectTerminatedScripts(void)`** -- Collects terminated scripts via `wait3()`. Retries scripts that were killed by signal or exited with code 1, with exponential backoff and a max of 10 retries.

- **`void sentinelKillTimedoutScripts(void)`** -- Kills scripts that have been running for > 60 seconds.

#### TILT Mode

- **`void sentinelCheckTiltCondition(void)`** -- Enters TILT mode if the time between timer invocations is negative or > 2000ms (process was blocked, system clock changed). During TILT mode (30 seconds), monitoring continues but acting (failover, reconfiguration) is suspended.

#### Event Notification

- **`void sentinelEvent(int level, char *type, sentinelRedisInstance *ri, const char *fmt, ...)`** -- Logs an event, publishes it via Pub/Sub, and optionally runs the notification script (for LL_WARNING events). The `%@` format specifier is replaced with instance identification.

- **`void sentinelCallClientReconfScript(sentinelRedisInstance *master, int role, char *state, sentinelAddr *from, sentinelAddr *to)`** -- Calls the client reconfiguration script with master name, role (leader/observer), state, and old/new addresses.

#### Timer

- **`void sentinelTimer(void)`** -- Main Sentinel tick function. Checks TILT condition, processes all masters/slaves/sentinels, runs pending scripts, collects terminated scripts, kills timed-out scripts. Randomizes `server.hz` to desynchronize Sentinels.

- **`void sentinelHandleRedisInstance(sentinelRedisInstance *ri)`** -- Per-instance monitoring and acting: reconnects, sends periodic commands, checks SDOWN, checks ODOWN (masters only), starts/advances failover, asks other Sentinels for master state.

- **`void sentinelHandleDictOfRedisInstances(dict *instances)`** -- Recursively processes masters, their slaves, and their sentinels.

#### Commands

- **`void sentinelCommand(client *c)`** -- Dispatches SENTINEL subcommands: MASTERS, MASTER, SLAVES, SENTINELS, IS-MASTER-DOWN-BY-ADDR, RESET, GET-MASTER-ADDR-BY-NAME, FAILOVER, PENDING-SCRIPTS, MONITOR, FLUSHCONFIG, REMOVE, CKQUORUM, SET, INFO-CACHE, SIMULATE-FAILURE.

- **`void sentinelPublishCommand(client *c)`** -- Intercepts PUBLISH commands. Only the `__sentinel__:hello` channel is accepted; all other channels are rejected. Processes the hello message.

### 4.4 Protocols and Algorithms

#### Sentinel Discovery via Hello Messages

Sentinel instances discover each other by publishing hello messages on the `__sentinel__:hello` Pub/Sub channel of each monitored master (and its slaves). The hello message format:

```
<sentinel_ip>,<sentinel_port>,<sentinel_runid>,<current_epoch>,
<master_name>,<master_ip>,<master_port>,<master_config_epoch>
```

Each Sentinel subscribes to `__sentinel__:hello` on every master and slave it monitors. When it receives a hello message:
1. It identifies the master context from the master_name field
2. If the runid is unknown, it creates a new `sentinelRedisInstance` for the sentinel
3. If the runid is known but has a new address, it updates the address across all masters
4. Updates `current_epoch` if a greater one is reported
5. Updates master configuration if `config_epoch` is newer (handles switch-master)

Sentinel also sends its own hello messages every 2 seconds to all monitored instances.

#### Failure Detection Protocol

**Subjective Down (SDOWN)**: Each Sentinel independently decides if an instance is down:
- **PING-based**: If `act_ping_time` is non-zero (meaning a PING was sent but no pong received yet) and the elapsed time exceeds `down_after_period`, mark as SDOWN.
- **Role-based** (masters only): If the instance is configured as a master but reports itself as a slave in INFO for more than `down_after_period + 2*INFO_PERIOD`, mark as SDOWN (a master reporting as slave is considered unreachable because it may have been demoted by another Sentinel).
- **Disconnected**: If the link is disconnected, elapsed time is computed from `last_avail_time`.

**Objective Down (ODOWN)**: A master is ODOWN when at least `quorum` Sentinels (including self) report it as down. The SRI_MASTER_DOWN flag is set on other Sentinels via `SENTINEL IS-MASTER-DOWN-BY-ADDR` queries.

**Propagation**: When a local Sentinel detects SDOWN on a master, it asks all other known Sentinels: `SENTINEL IS-MASTER-DOWN-BY-ADDR <ip> <port> <current_epoch> <runid_or_*>`. If `runid` is "*", no vote is requested; if runid is provided, the receiving Sentinel may vote for that leader.

#### Leader Election Algorithm

1. **Eligibility**: Any Sentinel that detects ODOWN on a master and no failover is already in progress can start one.

2. **Epoch management**: `sentinelStartFailover()` increments `sentinel.current_epoch` and sets `master->failover_epoch`. This epoch identifies the failover attempt and is used by other Sentinels to decide whether to vote or update their own epoch.

3. **Vote request**: When a failover is in progress (state > NONE), `sentinelAskMasterStateToOtherSentinels()` appends the Sentinel's own runid to the `IS-MASTER-DOWN-BY-ADDR` query, effectively asking for a vote.

4. **Vote casting**: `sentinelVoteLeader()` grants a vote if:
   - `req_epoch > current_epoch` (updates local current_epoch)
   - `master->leader_epoch < req_epoch` (hasn't voted for a greater epoch)
   - `current_epoch <= req_epoch`
   A Sentinel votes once per epoch per master. If voting for another Sentinel, it adds a random delay (`rand() % SENTINEL_MAX_DESYNC`) to its own `failover_start_time` to avoid competing.

5. **Vote collection**: Each Sentinel's `leader` and `leader_epoch` fields track the vote received from `IS-MASTER-DOWN-BY-ADDR` replies.

6. **Winner determination**: `sentinelGetLeader()` tallies votes including self (who votes for the current frontrunner or self). Winner must have:
   - Absolute majority: `> (total_voters / 2)`
   - Quorum: `>= master->quorum`

7. **Election timeout**: If no leader is elected within `MIN(ELECTION_TIMEOUT(10s), failover_timeout)`, the failover is aborted and can be retried.

8. **Desynchronization**: The `server.hz` is randomized every timer tick (`CONFIG_DEFAULT_HZ + rand() % CONFIG_DEFAULT_HZ`) so Sentinels don't stay in lockstep.

#### Failover Algorithm

**State machine**:

```
WAIT_START
    | (leader elected OR forced failover)
    v
SELECT_SLAVE
    | (suitable slave found)
    v
SEND_SLAVEOF_NOONE
    | (command sent)
    v
WAIT_PROMOTION
    | (slave reports as master in INFO)
    v
RECONF_SLAVES
    | (all slaves reconfigured or timeout)
    v
UPDATE_CONFIG
    | (master address swapped in config)
    v
Complete
```

**Detail**:
1. **WAIT_START**: After `sentinelStartFailover()` is called, the Sentinel waits to see if it is elected leader via `sentinelGetLeader()`. If not the leader and not a forced failover, it aborts after `ELECTION_TIMEOUT` (10s or failover_timeout, whichever is smaller).

2. **SELECT_SLAVE**: `sentinelSelectSlave()` ranks eligible slaves by priority, replication offset, and runid. The best slave is flagged `SRI_PROMOTED`.

3. **SEND_SLAVEOF_NOONE**: The promoted slave is sent `SLAVEOF NO ONE` via a MULTI transaction that also runs `CONFIG REWRITE` (to persist the new role) and `CLIENT KILL TYPE normal` (to force clients to rediscover the master).

4. **WAIT_PROMOTION**: The Sentinel monitors the promoted slave's INFO output for a role change to master. This transition is detected in `sentinelRefreshInstanceInfo()`: when a slave with SRI_PROMOTED reports role:master, the master's `config_epoch` is set to the `failover_epoch`, the client reconfiguration script is called ("start"), and failover advances to RECONF_SLAVES. Timeout aborts.

5. **RECONF_SLAVES**: `sentinelFailoverReconfNextSlave()` sends SLAVEOF to remaining slaves (respecting `parallel_syncs` limit). Each slave transitions: RECONF_SENT -> RECONF_INPROG -> RECONF_DONE. Detection is via INFO parsing: master_host/master_port matching the promoted slave's address, and master_link_status = UP.

6. **UPDATE_CONFIG**: `sentinelFailoverSwitchToPromotedSlave()` calls `sentinelResetMasterAndChangeAddress()` to swap the master's address. The old master's address is added as a known slave, and the promoted slave becomes the new master.

**Failover abort**: Can only happen before WAIT_PROMOTION completes (before the promoted slave acknowledges the master role switch).

**Forced failover** (`SENTINEL FAILOVER`): Bypasses the ODOWN check and leader election; starts failover immediately with `SRI_FORCE_FAILOVER`. The initiating Sentinel acts as leader.

#### Slave Reconfiguration Protocol

When `sentinelSendSlaveOf()` is called, it sends a MULTI transaction:
```
MULTI
SLAVEOF <host> <port>
CONFIG REWRITE
CLIENT KILL TYPE normal
EXEC
```

This ensures:
- The slave reconnects to the new master
- The new configuration is persisted on disk
- Connected clients are disconnected so they re-discover the master

The Sentinel does not wait for reply; it observes the effects via subsequent INFO output.

#### TILT Mode

TILT mode is a safety mechanism that prevents Sentinel from making decisions when its internal clock is unreliable. It triggers when `mstime() - previous_time` is negative or > 2000ms between timer ticks.

During TILT (30 seconds):
- Monitoring continues (INFO, PING, hello messages are still sent/received)
- Acting is suspended (no SDOWN/ODOWN assessments, no failover initiation or advancement)
- After `SENTINEL_TILT_PERIOD`, TILT exits and normal operation resumes

#### Connection Sharing

When the same physical Sentinel instance monitors multiple masters, multiple `sentinelRedisInstance` objects exist for that Sentinel (one per master context). To avoid redundant connections:

1. When discovering a Sentinel, `sentinelTryConnectionSharing()` searches all other masters for a matching runid.
2. If found, the new instance shares the `instanceLink` of the existing instance (increments refcount).
3. The `pending_commands` limit is scaled by refcount (`SENTINEL_MAX_PENDING_COMMANDS * refcount`) to prevent one misbehaving link from starving others.
4. When a Sentinel's address changes, `sentinelUpdateSentinelAddressInAllMasters()` disconnects and reconnects all shared links.

### 4.5 Relationships to Other Modules

- **replication.c**: Sentinel uses `SLAVEOF` commands to reconfigure replication topology. Failover leverages the existing master-slave replication mechanism.
- **hiredis + async.h**: Sentinel uses hiredis's async API for non-blocking connections to monitored instances.
- **pubsub.c**: Sentinel uses Pub/Sub for Hello messages (the `__sentinel__:hello` channel) and for event notification.
- **config.c**: Sentinel's `sentinelFlushConfig()` uses the config rewriting engine to persist state. Configuration is loaded via `sentinelHandleConfiguration()`.
- **networking.c**: Sentinel's command set is a subset of Redis commands with added SENTINEL subcommands.
- **ae.c**: Sentinel uses the Redis event loop via hiredis adapters for async I/O.
- **server.h**: Sentinel global state is in the `sentinel` struct. Sentinel modifies `server.port` to 26379 and `server.hz` for desynchronization.

---

## 5. Cross-Module Relationships and System Architecture

### 5.1 How the Modules Connect

```
                        +-----------+
                        |  crc16.c  |
                        +-----+-----+
                              |
                   keyHashSlot() call
                              |
    +-----------+      +------v------+      +-----------+
    | sentinel.c|      |  cluster.c  |      |replication.c|
    +-----+-----+      +------+------+      +------+------+
         |                     |                     |
         | SLAVEOF commands    | failover/migration  | PSYNC/WAIT
         | for reconfig        | use replication     | master-slave
         |                     | offset, SetMaster   | stream
         |                     |                     |
         v                     v                     v
    +--------------------------------------------------+
    |              Redis Core (server.h)                |
    |  - Config loading, event loop, networking,        |
    |    Pub/Sub, RDB, commands                         |
    +--------------------------------------------------+
```

### 5.2 Key Interaction Points

1. **Cluster + Replication**:
   - `clusterHandleSlaveFailover()` calls `replicationGetSlaveOffset()` to compute slave rank
   - `clusterFailoverReplaceYourMaster()` calls `replicationUnsetMaster()` to turn the slave into a master
   - `clusterSetMaster()` calls `replicationSetMaster()` to configure replication
   - Cluster nodes exchange `repl_offset` in gossip messages

2. **Cluster + CRC16**:
   - `keyHashSlot()` in cluster.c calls `crc16()` and masks the result to 14 bits
   - Hash tags (`{...}`) are handled by `keyHashSlot()`, not by crc16 itself

3. **Sentinel + Replication**:
   - Sentinel sends `SLAVEOF NO ONE` to promote a slave to master
   - Sentinel sends `SLAVEOF <newmaster>` to reconfigure remaining slaves
   - Sentinel monitors `slave_repl_offset` from INFO to select the most up-to-date slave

4. **Sentinel + Pub/Sub**:
   - Sentinel uses `__sentinel__:hello` channel for inter-Sentinel discovery
   - Sentinel emits events via Pub/Sub channels named after event types (e.g., `+sdown`, `+odown`, `+switch-master`)

### 5.3 Module Independence

- **crc16.c** is completely self-contained with no dependencies beyond a lookup table.
- **replication.c** operates independently of cluster.c and sentinel.c. It provides generic master-slave replication that all other modules can use.
- **cluster.c** depends on replication.c for failover and replication.c for `replicationGetSlaveOffset()`. It depends on crc16.c for hash slot calculation.
- **sentinel.c** is largely self-contained. It uses Redis's replication commands (SLAVEOF) but does not directly call replication.c functions. It uses hiredis for connections rather than the Redis server's internal networking.

### 5.4 Configuration Persistence

- **Cluster**: Persists topology in `nodes.conf` via `clusterSaveConfig()` / `clusterLoadConfig()`
- **Sentinel**: Persists state in its config file via `sentinelFlushConfig()` / `sentinelHandleConfiguration()`, which leverages Redis's `rewriteConfig()` engine
- **Replication**: State is transient; master address is set via `SLAVEOF` command or cluster node discovery

### 5.5 Failure Detection Comparison

| Aspect | Redis Cluster | Redis Sentinel |
|---|---|---|
| Failure detection mechanism | PING/PONG on cluster bus (separate TCP port) | PING commands on main Redis connection |
| Subjective failure | PFAIL (node_timeout with no PONG reply) | SDOWN (down_after_period with no PONG reply, or role mismatch for masters) |
| Objective failure | FAIL (majority of master nodes report PFAIL) | ODOWN (quorum of Sentinels report SRI_MASTER_DOWN) |
| Consensus mechanism | Gossip-based failure reports (weak agreement) | Direct queries (IS-MASTER-DOWN-BY-ADDR) |
| Leader election | Slaves compete via configEpoch, masters vote | Sentinels vote via Raft-like epoch mechanism |
| Promoted instance | Winning slave claims dead master's slots | Sentinel sends SLAVEOF NO ONE to chosen slave |
| Reconfiguration | Automatic via gossip/PONG broadcasting | Sentinel sends SLAVEOF commands to all remaining slaves |
