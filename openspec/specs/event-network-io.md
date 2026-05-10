# Redis 3.x Event Loop and Network I/O Architecture

This document provides a detailed architectural analysis of the event-driven I/O subsystem in Redis 3.x. The subsystem consists of six tightly integrated modules that together form the foundation for Redis's single-threaded, event-driven request processing model as well as its background I/O capabilities.

---

## Table of Contents

1. [AE -- Async Event Library](#ae---async-event-library)
   - [ae.h / ae.c -- Core Event Loop](#aeh--aec------core-event-loop)
   - [ae_epoll.c -- Linux epoll Backend](#ae_epollc------linux-epoll-backend)
   - [ae_evport.c -- Solaris/Illumos Event Ports Backend](#ae_evportc------solarisillumos-event-ports-backend)
   - [ae_kqueue.c -- BSD/macOS Kqueue Backend](#ae_kqueuec------bsdmacos-kqueue-backend)
   - [ae_select.c -- POSIX select(2) Fallback](#ae_selectc------posix-select2-fallback)
2. [ANET -- Networking Wrappers](#anet---networking-wrappers)
3. [Networking -- Client Networking Layer](#networking---client-networking-layer)
4. [RIO -- Redis I/O Abstraction Layer](#rio---redis-io-abstraction-layer)
5. [BIO -- Background I/O Thread Pool](#bio---background-io-thread-pool)
6. [Syncio -- Synchronous I/O with Timeout](#syncio---synchronous-io-with-timeout)
7. [Cross-Module Relationships and Data Flow](#cross-module-relationships-and-data-flow)

---

## AE -- Async Event Library

### Overview

The `ae` (async events) module is a self-contained, platform-portable event-driven programming library originally written by Salvatore Sanfilippo for the Jim Tcl interpreter, then extracted into a reusable library for Redis. It provides a unified event loop abstraction over multiple OS-level I/O multiplexing mechanisms, plus timer-based time events. The library is the beating heart of Redis: every TCP connection, Unix socket, timer-based task (like `serverCron`), and asynchronous I/O operation is managed through this event loop.

### File Composition

| File | Role |
|------|------|
| `ae.h` | Public API declarations and core data structures |
| `ae.c` | Core event loop logic: event registration, polling dispatch, time event management |
| `ae_epoll.c` | Linux epoll(2) backend (highest performance, highest priority) |
| `ae_evport.c` | Solaris/Illumos Event Ports backend |
| `ae_kqueue.c` | BSD/macOS kqueue(2) backend |
| `ae_select.c` | POSIX select(2) fallback (lowest priority) |

The backend selection is done at compile time via preprocessor conditionals in `ae.c`:

1. `HAVE_EVPORT` -- Solaris Event Ports
2. `HAVE_EPOLL` -- Linux epoll
3. `HAVE_KQUEUE` -- BSD/macOS kqueue
4. (fallback) -- POSIX select

The backends are ordered by performance from best to worst. Exactly one is compiled into the binary. Each backend is a `.c` file that is `#include`-d directly into `ae.c` (not separately compiled), making all backend functions `static` and providing a clean, zero-overhead abstraction.

---

### ae.h / ae.c -- Core Event Loop

#### Purpose

The core event loop module provides:

- A **file event** abstraction (I/O readiness on file descriptors)
- A **time event** abstraction (scheduled callbacks)
- A unified **event dispatch loop** that interleaves both types of events
- Backend-independent **polling timeout calculation** based on the nearest pending time event

Used by every part of Redis that needs I/O or timer-driven execution: client networking, replication, AOF rewrite, RDB saving, cluster bus, Sentinel, and `serverCron` periodic tasks.

#### Key Data Structures

**`aeFileEvent`** -- Represents a single file descriptor's I/O event registrations:

```c
typedef struct aeFileEvent {
    int mask;                    // AE_READABLE | AE_WRITABLE | AE_BARRIER
    aeFileProc *rfileProc;     // Callback when fd is readable
    aeFileProc *wfileProc;     // Callback when fd is writable
    void *clientData;           // User data passed to callbacks
} aeFileEvent;
```

- `mask`: Bitmask of event types. `AE_BARRIER` is a special flag that inverts the normal fire order: writable is fired before readable. This is used by the AOF fsync-always policy so that replies are sent only after data is persisted to disk.
- `rfileProc` and `wfileProc` can point to the same function. When they are the same and both events fire in the same iteration, the callback is invoked only once (deduplication).

**`aeTimeEvent`** -- Represents a scheduled timer callback:

```c
typedef struct aeTimeEvent {
    long long id;                     // Unique identifier (monotonically increasing)
    long when_sec;                    // Absolute fire time, seconds part
    long when_ms;                     // Absolute fire time, milliseconds part
    aeTimeProc *timeProc;            // Callback, returns milliseconds until next fire (or AE_NOMORE)
    aeEventFinalizerProc *finalizerProc; // Called when the time event is deleted
    void *clientData;                 // User data
    struct aeTimeEvent *next;        // Singly-linked list (LIFO insertion, O(N) search)
} aeTimeEvent;
```

- Time events are stored in an **unsorted singly-linked list** (LIFO insertion at head, O(N) linear scan to find the nearest timer). The comments note that a skiplist would give O(log N) insertion and O(1) nearest-find, but Redis's small number of time events does not justify the complexity.
- Each time event callback returns either a positive number (milliseconds until the next fire, for periodic events) or `AE_NOMORE` (-1) to schedule deletion.

**`aeFiredEvent`** -- Represents a single event that the polling backend reported as ready:

```c
typedef struct aeFiredEvent {
    int fd;     // File descriptor that is ready
    int mask;   // AE_READABLE | AE_WRITABLE (what operations are ready)
} aeFiredEvent;
```

**`aeEventLoop`** -- The central state object:

```c
typedef struct aeEventLoop {
    int maxfd;                        // Highest fd currently registered (-1 if none)
    int setsize;                      // Max number of fds tracked (size of events array)
    long long timeEventNextId;        // Monotonic ID counter for new time events
    time_t lastTime;                  // Used to detect system clock skew
    aeFileEvent *events;             // Array of size setsize, indexed by fd
    aeFiredEvent *fired;            // Array of fired events, populated by aeApiPoll
    aeTimeEvent *timeEventHead;      // Head of time event linked list
    int stop;                         // Set to 1 to exit aeMain loop
    void *apidata;                   // Opaque backend-specific state (aeApiState*)
    aeBeforeSleepProc *beforesleep;  // Hook called before each aeProcessEvents sleep
} aeEventLoop;
```

- `events` is a flat array indexed by file descriptor for O(1) lookup. The `setsize` determines the maximum fd that can be registered (same constraint as `select`).
- `fired` is pre-allocated to `setsize` entries and filled by `aeApiPoll`.
- `beforesleep` is a crucial hook used by Redis to flush pending writes, handle expired keys, and perform AOF fsyncs before blocking in the poll call.

#### Key API Functions

**Lifecycle:**

| Function | Description |
|----------|-------------|
| `aeCreateEventLoop(int setsize)` | Allocates and initializes an event loop. Allocates `events` and `fired` arrays, initializes time events to empty, calls `aeApiCreate`. Returns NULL on failure. |
| `aeDeleteEventLoop(aeEventLoop *el)` | Calls `aeApiFree`, then frees `events`, `fired`, and the loop itself. |
| `aeStop(aeEventLoop *el)` | Sets `el->stop = 1`, causing `aeMain` to exit after the current iteration. |
| `aeSetBeforeSleepProc(aeEventLoop *el, aeBeforeSleepProc *proc)` | Sets the before-sleep hook. |

**File Events:**

| Function | Description |
|----------|-------------|
| `aeCreateFileEvent(aeEventLoop *el, int fd, int mask, aeFileProc *proc, void *clientData)` | Registers `proc` as the callback for the given `mask` on `fd`. Calls `aeApiAddEvent`. Updates `maxfd`. Both readable and writable callbacks are set to the same `proc`; use separate calls with different masks to set different callbacks. |
| `aeDeleteFileEvent(aeEventLoop *el, int fd, int mask)` | Removes the given event mask from `fd`. When removing `AE_WRITABLE`, `AE_BARRIER` is also automatically removed. If the fd was the `maxfd` and its mask becomes `AE_NONE`, scans backward to find the new `maxfd`. |
| `aeGetFileEvents(aeEventLoop *el, int fd)` | Returns the current mask for `fd` (0 if none). Used by `CLIENT LIST` to display event state. |

**Time Events:**

| Function | Description |
|----------|-------------|
| `aeCreateTimeEvent(aeEventLoop *el, long long ms, aeTimeProc *proc, void *clientData, aeEventFinalizerProc *finalizerProc)` | Creates a time event that fires after `ms` milliseconds. Returns a unique ID. The event is inserted at the **head** of the linked list. |
| `aeDeleteTimeEvent(aeEventLoop *el, long long id)` | Marks the time event with the given ID as `AE_DELETED_EVENT_ID`. The actual removal happens lazily during the next `processTimeEvents` call. The finalizer callback is invoked at removal time. |

**Event Loop Execution:**

| Function | Description |
|----------|-------------|
| `aeMain(aeEventLoop *el)` | The infinite event loop. Calls `beforesleep`, then `aeProcessEvents(AE_ALL_EVENTS)`. Exits when `el->stop` is set. |
| `aeProcessEvents(aeEventLoop *el, int flags)` | The core dispatch function. See Implementation Notes below. |
| `aeWait(int fd, int mask, long long ms)` | A synchronous wait using `poll(2)`. Used by `syncio.c` for blocking I/O with timeout. Returns the ready mask. |
| `aeGetApiName()` | Returns the backend name ("epoll", "kqueue", "evport", "select") -- used in `INFO` command output. |
| `aeGetSetSize(aeEventLoop *el)` | Returns the current `setsize`. |
| `aeResizeSetSize(aeEventLoop *el, int setsize)` | Resizes the event loop capacity. Fails if any fd >= the new size is currently registered. Calls `aeApiResize`. |

#### Implementation Notes

**Event Dispatch Algorithm (`aeProcessEvents`):**

1. **Time event timeout calculation**: If time events and waiting are requested, `aeSearchNearestTimer` scans the time event linked list (O(N)) to find the nearest pending timer, then calculates how many milliseconds to sleep by comparing the current time to the timer's `when_sec`/`when_ms`.

2. **Poll**: Calls `aeApiPoll` with the computed timeout. This blocks until either a file event fires or the timeout expires.

3. **File event dispatch**: Iterates over the fired events array. For each fired fd:
   - If `AE_BARRIER` is NOT set: fire readable first, then writable. This is the normal order -- process the query, then reply.
   - If `AE_BARRIER` IS set: fire writable first, then readable. Used when `AOF_FSYNC_ALWAYS` is enabled, so that `beforesleep` can fsync between the query-read and reply-write phases.
   - Deduplication: if `rfileProc == wfileProc` and both events fired, the callback is called only once for that fd.

4. **Time event dispatch**: Calls `processTimeEvents`, which:
   - Detects **system clock skew**: if `time(NULL)` jumps backward, all time events' `when_sec` are set to 0 to fire them ASAP.
   - Iterates the time event list. Deleted events (marked `AE_DELETED_EVENT_ID`) are unlinked and freed, with their finalizer called.
   - Events with `id > maxId` are skipped -- these are time events created by time events in the current iteration, to avoid infinite loops.
   - Each ready time event's `timeProc` is called. If it returns a positive number, the event is rescheduled to fire again after that many milliseconds. If it returns `AE_NOMORE`, it is marked for deletion.

**`beforesleep` Hook:** Redis installs a `beforeSleep` function that is called at the top of `aeMain` before each `aeProcessEvents` call. This function:
- Runs `handleClientsWithPendingWrites()` to flush output buffers
- Processes unblocked clients
- Handles expired keys
- Performs AOF fsync if needed
- Flushes slave output buffers
- Sends replication ACKs

This design ensures these tasks are always executed in batch just before the poll, minimizing syscall overhead.

#### Relationships

- **Called by**: `server.c` (main loop), `syncio.c` (blocking I/O), `replication.c` (SYNC)
- **Calls into**: Platform-specific backend (epoll/kqueue/evport/select)
- **Integrates with**: `networking.c` (registers client fd events), `server.c` (registers time events for cron jobs)
- **Depends on**: `zmalloc` (memory allocation)

---

### ae_epoll.c -- Linux epoll Backend

#### Purpose

Implements the ae backend using Linux's `epoll(2)` family of system calls. This is the preferred backend on Linux due to its O(1) scaling with the number of file descriptors.

#### Key Data Structure

```c
typedef struct aeApiState {
    int epfd;                       // epoll file descriptor
    struct epoll_event *events;    // Pre-allocated event array for epoll_wait
} aeApiState;
```

#### Key API Functions (all static, called from ae.c)

| Function | Implementation Details |
|----------|----------------------|
| `aeApiCreate` | Creates an epoll instance with `epoll_create(1024)` (the 1024 hint is ignored since Linux 2.6.8). Allocates the `events` array of size `setsize`. |
| `aeApiResize` | Reallocates the `events` array to the new `setsize`. |
| `aeApiFree` | Closes `epfd`, frees `events` and `state`. |
| `aeApiAddEvent` | Determines `EPOLL_CTL_ADD` vs `EPOLL_CTL_MOD` by checking if the fd already has a non-`AE_NONE` mask. Merges old and new masks. |
| `aeApiDelEvent` | Computes the remaining mask after removing `delmask`. If some events remain, uses `EPOLL_CTL_MOD`; if none remain, uses `EPOLL_CTL_DEL`. |
| `aeApiPoll` | Calls `epoll_wait` with timeout converted to milliseconds (or -1 for infinite wait). Translates `EPOLLIN`/`EPOLLOUT`/`EPOLLERR`/`EPOLLHUP` to `AE_READABLE`/`AE_WRITABLE`. Both `EPOLLERR` and `EPOLLHUP` are treated as writable (so the application can detect disconnection when trying to write). |

---

### ae_evport.c -- Solaris/Illumos Event Ports Backend

#### Purpose

Implements the ae backend for Solaris/Illumos systems using the Event Ports API (`port_create`, `port_associate`, `port_getn`, `port_dissociate`). This is the preferred backend on these platforms.

#### Key Design Challenge: Level-Triggered Semantics

Event ports are level-triggered, meaning that after `port_getn` returns an event for an fd, that fd becomes **dissociated** from the port. If left associated, it would immediately fire again (since the condition hasn't changed). The solution is:

1. After `port_getn` returns events, the fds are dissociated from the port.
2. The returned fds and their event masks are stored in `pending_fds` / `pending_masks`.
3. On the **next** call to `aeApiPoll`, those pending fds are **re-associated** with the port via `port_associate` before calling `port_getn`.
4. If `aeApiAddEvent` or `aeApiDelEvent` is called while an fd is in the pending list, the pending mask is updated directly instead of touching the port.

#### Key Data Structure

```c
#define MAX_EVENT_BATCHSZ 512

typedef struct aeApiState {
    int     portfd;                           // Event port file descriptor
    int     npending;                         // Number of pending fds from last poll
    int     pending_fds[MAX_EVENT_BATCHSZ];   // FDs returned by last port_getn
    int     pending_masks[MAX_EVENT_BATCHSZ]; // Their corresponding masks
} aeApiState;
```

- `MAX_EVENT_BATCHSZ` (512) limits how many events can be retrieved in a single `port_getn` call.

#### Key API Functions

| Function | Implementation Details |
|----------|----------------------|
| `aeApiCreate` | Creates a port with `port_create()`, initializes all `pending_fds` to -1 and `pending_masks` to `AE_NONE`. |
| `aeApiResize` | No-op. Event ports have no per-fd limit tied to `setsize`. |
| `aeApiFree` | Closes `portfd`, frees `state`. |
| `aeApiAddEvent` | Checks `aeApiLookupPending`. If fd is pending, updates `pending_masks` directly. Otherwise, calls `port_associate`. The full mask (old | new) is always used since `port_associate` replaces existing associations. |
| `aeApiDelEvent` | If fd is pending, updates `pending_masks` (removing the specified mask). If the resulting mask is `AE_NONE`, the pending entry is cleared. If fd is associated with the port, computes the remaining mask; if `AE_NONE`, calls `port_dissociate`; otherwise calls `port_associate` with the remaining mask. Errors from `port_dissociate` / `port_associate` are fatal (calls `abort()`). |
| `aeApiPoll` | Re-associates any pending fds from the previous call, then calls `port_getn` with an event array of size `MAX_EVENT_BATCHSZ`. Translates `POLLIN`/`POLLOUT` to `AE_READABLE`/`AE_WRITABLE`. Stores returned fds in `pending_fds` and their user-data masks in `pending_masks`. |

---

### ae_kqueue.c -- BSD/macOS Kqueue Backend

#### Purpose

Implements the ae backend using BSD's `kqueue(2)` / `kevent(2)` system calls. This is the preferred backend on FreeBSD, OpenBSD, and macOS.

#### Key Data Structure

```c
typedef struct aeApiState {
    int kqfd;                    // kqueue file descriptor
    struct kevent *events;      // Pre-allocated event array for kevent
} aeApiState;
```

#### Key API Functions

| Function | Implementation Details |
|----------|----------------------|
| `aeApiCreate` | Creates a kqueue with `kqueue()`. Allocates `events` array of size `setsize`. |
| `aeApiResize` | Reallocates the `events` array. |
| `aeApiFree` | Closes `kqfd`, frees `events` and `state`. |
| `aeApiAddEvent` | Uses `EV_SET` macro + separate `kevent` calls for `EVFILT_READ` (`AE_READABLE`) and `EVFILT_WRITE` (`AE_WRITABLE`). Each filter is added independently with `EV_ADD`. Unlike epoll, kqueue does not require MOD vs ADD distinction. |
| `aeApiDelEvent` | Uses `EV_SET` with `EV_DELETE` for each filter being removed. |
| `aeApiPoll` | Calls `kevent` with the timeout converted to a `timespec` (or NULL for infinite wait). Translates `EVFILT_READ`/`EVFILT_WRITE` to `AE_READABLE`/`AE_WRITABLE`. The fd is obtained from `e->ident`. |

---

### ae_select.c -- POSIX select(2) Fallback

#### Purpose

Implements the ae backend using POSIX `select(2)`. This is the fallback when no higher-performance mechanism is available. It has the well-known limitation of `FD_SETSIZE` (typically 1024), meaning Redis can handle at most 1024 connections with this backend.

#### Key Data Structure

```c
typedef struct aeApiState {
    fd_set rfds, wfds;    // Master fd sets
    fd_set _rfds, _wfds;  // Working copies (select modifies them)
} aeApiState;
```

The master sets (`rfds`, `wfds`) are modified by `aeApiAddEvent`/`aeApiDelEvent`. The working copies (`_rfds`, `_wfds`) are copied from the masters before each `select` call because `select` modifies the fd sets in-place.

#### Key API Functions

| Function | Implementation Details |
|----------|----------------------|
| `aeApiCreate` | Allocates `aeApiState` and zeroes both `fd_set` instances. |
| `aeApiResize` | Checks that `setsize < FD_SETSIZE`. Returns -1 if not. |
| `aeApiFree` | Frees the state. |
| `aeApiAddEvent` | Sets or clears bits in `rfds`/`wfds` using `FD_SET`. |
| `aeApiDelEvent` | Clears bits using `FD_CLR`. |
| `aeApiPoll` | Copies master sets to working sets, calls `select(maxfd+1, ...)`. On success, iterates fds from 0 to `maxfd`, checking `FD_ISSET` for each one. Only checks fds that have a non-`AE_NONE` mask registered. O(maxfd) scan, unlike epoll/kqueue which return only the active fds. |

---

## ANET -- Networking Wrappers

### Purpose

`anet` (async networking) is a thin, portable wrapper around the BSD socket API. It provides convenience functions for TCP and Unix domain socket operations with built-in error reporting, non-blocking mode, TCP_NODELAY, keepalive, and bind/connect/listen/accept patterns. It encapsulates all the platform-specific quirks (like `AF_LOCAL` vs `AF_UNIX` on Solaris/AIX) so that the rest of Redis can be written portably.

### Files

| File | Role |
|------|------|
| `anet.h` | Public API declarations, error codes, flags |
| `anet.c` | Implementation of all networking helper functions |

### Key Data Structures

There are no public data structures exposed by anet. All state is either in the POSIX socket API or in local variables. The module uses these constant definitions:

```c
#define ANET_OK 0
#define ANET_ERR -1
#define ANET_ERR_LEN 256         // Maximum error string length

#define ANET_NONE 0              // No special flags
#define ANET_IP_ONLY (1<<0)      // Only resolve IP literals (no DNS)

// Platform compatibility
#if defined(__sun) || defined(_AIX)
#define AF_LOCAL AF_UNIX         // Solaris/AIX use AF_UNIX instead of AF_LOCAL
#endif
```

### Key API Functions

**Connection (Client Side):**

| Function | Description |
|----------|-------------|
| `anetTcpConnect(char *err, char *addr, int port)` | Blocking TCP connect. Iterates `getaddrinfo` results, tries each until one succeeds. Sets `SO_REUSEADDR`. |
| `anetTcpNonBlockConnect(char *err, char *addr, int port)` | Non-blocking TCP connect. Returns the fd immediately; the caller must use ae file events to wait for writability. `EINPROGRESS` is not an error. |
| `anetTcpNonBlockBindConnect(char *err, char *addr, int port, char *source_addr)` | Non-blocking connect with a specific source address bound. Uses `getaddrinfo` on the source address and iterates to find a bindable address. |
| `anetTcpNonBlockBestEffortBindConnect(char *err, char *addr, int port, char *source_addr)` | Same as above, but if binding fails, retries without binding (`ANET_CONNECT_BE_BINDING` fallback). |
| `anetUnixConnect(char *err, char *path)` | Blocking Unix socket connect. |
| `anetUnixNonBlockConnect(char *err, char *path)` | Non-blocking Unix socket connect. |

**Server Side:**

| Function | Description |
|----------|-------------|
| `anetTcpServer(char *err, int port, char *bindaddr, int backlog)` | Creates an IPv4 TCP listening socket. Calls `socket`, `setsockopt(SO_REUSEADDR)`, `bind`, `listen`. Uses `getaddrinfo` with `AI_PASSIVE`. |
| `anetTcp6Server(char *err, int port, char *bindaddr, int backlog)` | Same for IPv6. Also sets `IPV6_V6ONLY` to avoid dual-stack ambiguity. |
| `anetUnixServer(char *err, char *path, mode_t perm, int backlog)` | Creates a Unix domain listening socket. Optionally `chmod`s the socket file. |

**Accept:**

| Function | Description |
|----------|-------------|
| `anetTcpAccept(char *err, int s, char *ip, size_t ip_len, int *port)` | Accepts a TCP connection. Returns the client fd, fills in IP and port. Uses `sockaddr_storage` for IPv4/IPv6 support. Handles `EINTR` by retrying. |
| `anetUnixAccept(char *err, int s)` | Accepts a Unix socket connection. |

**Socket Configuration:**

| Function | Description |
|----------|-------------|
| `anetNonBlock(char *err, int fd)` | Sets `O_NONBLOCK` on the fd. |
| `anetBlock(char *err, int fd)` | Clears `O_NONBLOCK`. |
| `anetEnableTcpNoDelay(char *err, int fd)` | Sets `TCP_NODELAY` (disables Nagle's algorithm). Always set on Redis client connections for low latency. |
| `anetDisableTcpNoDelay(char *err, int fd)` | Clears `TCP_NODELAY`. |
| `anetTcpKeepAlive(char *err, int fd)` | Enables `SO_KEEPALIVE`. Basic version. |
| `anetKeepAlive(char *err, int fd, int interval)` | Enables TCP keepalive with configurable timing. On Linux: sets `TCP_KEEPIDLE` (first probe after `interval` seconds), `TCP_KEEPINTVL` (interval/3 between subsequent probes), `TCP_KEEPCNT` (3 probes before declaring dead). On non-Linux: just sets `SO_KEEPALIVE`. |
| `anetSendTimeout(char *err, int fd, long long ms)` | Sets `SO_SNDTIMEO`. Used for replication timeouts. |

**I/O:**

| Function | Description |
|----------|-------------|
| `anetRead(int fd, char *buf, int count)` | Reads exactly `count` bytes (retrying on short reads). Returns total bytes read, or -1 on error, or fewer than `count` on EOF. |
| `anetWrite(int fd, char *buf, int count)` | Writes exactly `count` bytes (retrying on short writes). Returns total bytes written, or -1 on error. |

**Resolution and Formatting:**

| Function | Description |
|----------|-------------|
| `anetResolve(char *err, char *host, char *ipbuf, size_t ipbuf_len)` | DNS resolution using `getaddrinfo`. Supports both IPv4 and IPv6. |
| `anetResolveIP(char *err, char *host, char *ipbuf, size_t ipbuf_len)` | Same, but `AI_NUMERICHOST` flag rejects hostnames -- only IP literal validation/normalization. |
| `anetPeerToString(int fd, char *ip, size_t ip_len, int *port)` | Gets the remote peer address using `getpeername`. Handles IPv4, IPv6, and Unix sockets. |
| `anetSockName(int fd, char *ip, size_t ip_len, int *port)` | Gets the local socket address using `getsockname`. |
| `anetFormatAddr(char *fmt, size_t fmt_len, char *ip, int port)` | Formats `ip:port` or `[ipv6]:port`. |
| `anetFormatPeer(int fd, char *fmt, size_t fmt_len)` | Convenience: gets peer address and formats it. |
| `anetFormatSock(int fd, char *fmt, size_t fmt_len)` | Convenience: gets local socket address and formats it. |

### Implementation Notes

- **Error handling**: All functions use a consistent pattern: they take a `char *err` buffer (size `ANET_ERR_LEN = 256`) as the first argument. On success, they return `ANET_OK` or a valid fd. On failure, they write an error message to the buffer and return `ANET_ERR` or -1.
- **Connection iteration**: The connect functions iterate through all `getaddrinfo` results (which may include both IPv4 and IPv6 addresses), trying each one until a connection succeeds. This provides automatic IPv4/IPv6 fallback.
- **`SO_REUSEADDR`**: Set on all created sockets to allow rapid restart of the server even if sockets linger in `TIME_WAIT`.
- **`anetWrite` / `anetRead`**: Unlike the BSD `write`/`read`, these wrap the syscalls with retry loops that guarantee the full `count` bytes are transferred unless an error or EOF occurs.

### Relationships

- **Called by**: `networking.c` (client connection setup), `server.c` (listening socket creation), `replication.c` (master-slave connections), `sentinel.c` (Sentinel connections), `cluster.c` (cluster bus), `redis-benchmark.c`
- **Calls into**: POSIX socket API (`socket`, `bind`, `listen`, `accept`, `connect`, `setsockopt`, `fcntl`, `getaddrinfo`, `poll`)
- **Depends on**: None (self-contained)

---

## Networking -- Client Networking Layer

### Purpose

`networking.c` implements the complete client lifecycle for Redis: accepting new connections, reading queries (both inline and multi-bulk protocols), building and sending replies, managing output buffers with soft/hard limits, client output buffer memory tracking, multi-state (MULTI/EXEC), blocking operations, Pub/Sub, and graceful client disconnection. This is the largest and most complex networking module in Redis.

### File

`networking.c` (no corresponding header; declarations are in `server.h`)

### Key Data Structures

The `client` structure is defined in `server.h` but its I/O-related fields are central to this module:

**I/O fields in `client`:**

| Field | Type | Description |
|-------|------|-------------|
| `fd` | `int` | Socket file descriptor (-1 for fake clients) |
| `buf` | `char[PROTO_REPLY_CHUNK_BYTES]` | Static output buffer (16KB default). Used for small replies to avoid heap allocations. |
| `bufpos` | `int` | Number of bytes currently in `buf` |
| `sentlen` | `int` | Number of bytes already sent from the current buffer chunk |
| `reply` | `list*` | Linked list of `robj` strings for output when `buf` overflows |
| `reply_bytes` | `unsigned long long` | Total memory used by all objects in the reply list |
| `querybuf` | `sds` | Input buffer (SDS string). Accumulates raw bytes as they arrive from the socket. |
| `querybuf_peak` | `size_t` | Peak size the query buffer ever reached |
| `argc` | `int` | Number of arguments in the current command |
| `argv` | `robj**` | Array of argument objects for the current command |
| `reqtype` | `int` | Request type: `PROTO_REQ_INLINE` or `PROTO_REQ_MULTIBULK` |
| `multibulklen` | `int` | Number of arguments expected (for multi-bulk protocol, 0 = reading count) |
| `bulklen` | `long long` | Length of the current bulk argument being read (-1 = reading length prefix) |
| `flags` | `int` | Client state flags (see below) |
| `obuf_soft_limit_reached_time` | `time_t` | When the soft output buffer limit was first reached |

**Key client flags:**

| Flag | Description |
|------|-------------|
| `CLIENT_CLOSE_AFTER_REPLY` | Close connection once all pending output is sent |
| `CLIENT_CLOSE_ASAP` | Schedule for async close via `server.clients_to_close` list |
| `CLIENT_PENDING_WRITE` | Client has pending output and is in `server.clients_pending_write` list |
| `CLIENT_MASTER` | This client represents our replication master |
| `CLIENT_SLAVE` | This client is a replica (slave) connected to us |
| `CLIENT_MONITOR` | Client has executed the MONITOR command |
| `CLIENT_PUBSUB` | Client is subscribed to at least one channel or pattern |
| `CLIENT_MULTI` | Client is inside a MULTI/EXEC transaction |
| `CLIENT_BLOCKED` | Client is blocked on a blocking operation (BLPOP, etc.) |
| `CLIENT_UNBLOCKED` | Client was recently unblocked and needs input buffer re-processing |
| `CLIENT_UNIX_SOCKET` | Client connected via Unix domain socket |
| `CLIENT_REPLY_OFF` | Client disabled replies (CLIENT REPLY OFF) |
| `CLIENT_REPLY_SKIP_NEXT` | Skip the reply for the next command (CLIENT REPLY SKIP) |
| `CLIENT_LUA` | Fake client used in Lua scripting context |
| `CLIENT_MASTER_FORCE_REPLY` | Force replies to master (used by AOF rewrite) |

### Key API Functions

**Client Creation and Destruction:**

| Function | Description |
|----------|-------------|
| `createClient(int fd)` | Creates a new client structure. If `fd != -1`: sets non-blocking, enables TCP_NODELAY, configures keepalive, registers `readQueryFromClient` as the readable event handler, adds client to `server.clients` list. Initializes all fields (query buffer, reply list, pubsub data structures, watched keys, multi state). |
| `freeClient(client *c)` | Teardown of a client. Handles master/slave disconnection logic, frees all memory (querybuf, reply list, argv, watched keys, pubsub state, multi state), unlinks from all server lists, closes the socket. If this was the master, calls `replicationCacheMaster` for partial resync support. |
| `freeClientAsync(client *c)` | Marks the client for deferred free by adding it to `server.clients_to_close` and setting `CLIENT_CLOSE_ASAP`. Used when the calling context cannot safely free the client immediately. |
| `freeClientsInAsyncFreeQueue(void)` | Drains `server.clients_to_close`, calling `freeClient` on each entry. Called from `serverCron`. |
| `unlinkClient(client *c)` | Removes client from `server.clients`, `server.clients_pending_write`, and `server.unblocked_clients`. Unregisters I/O handlers and closes the socket. |
| `disconnectSlaves(void)` | Frees all clients in `server.slaves`. Used during chained replication resync. |

**Connection Acceptance:**

| Function | Description |
|----------|-------------|
| `acceptTcpHandler(aeEventLoop *el, int fd, void *privdata, int mask)` | Event handler for readable on the TCP listening socket. Accepts up to `MAX_ACCEPTS_PER_CALL` (1000) connections in a loop to avoid repeated epoll wakeups under high load. Stops on `EWOULDBLOCK`. |
| `acceptUnixHandler(...)` | Same for Unix socket listening. |
| `acceptCommonHandler(int fd, int flags, char *ip)` | Post-accept handler. Creates the client, enforces `maxclients` limit (sending error and closing on overflow), enforces protected mode (rejects non-loopback connections if no password and no explicit bind are configured), increments connection counter. |

**Query Reading and Processing:**

| Function | Description |
|----------|-------------|
| `readQueryFromClient(aeEventLoop *el, int fd, void *privdata, int mask)` | The main read handler, triggered when a client socket is readable. Reads up to `PROTO_IOBUF_LEN` bytes into `querybuf`. Optimizes for large multi-bulk arguments by reading exactly the remaining bytes needed, so that the entire argument lands at the start of `querybuf` (enabling zero-copy object creation in `processMultibulkBuffer`). Enforces `client_max_querybuf_len` limit. Tracks bytes read for replication offset. Calls `processInputBuffer`. |
| `processInputBuffer(client *c)` | The top-level command processing loop. Detects request type (inline vs multi-bulk), dispatches to `processInlineBuffer` or `processMultibulkBuffer`, and when a full command is parsed, calls `processCommand` to execute it. Respects client pause, blocked state, and close-after-reply flags. |
| `processInlineBuffer(client *c)` | Parses inline protocol (space-separated arguments, terminated by `\r\n`). Used by telnet-style clients. Splits the line using `sdssplitargs`. Returns `C_OK` when a complete command is parsed. Errors on lines exceeding `PROTO_INLINE_MAX_SIZE` (64KB). |
| `processMultibulkBuffer(client *c)` | Parses the Redis multi-bulk protocol (`*<count>\r\n$<len>\r\n<data>\r\n...`). State machine with two phases: reading the argument count, then reading each argument's length and data. Limits: max 1,048,576 arguments per command, max 512MB per bulk argument. For large arguments (`>= PROTO_MBULK_BIG_ARG`, 32KB), uses zero-copy: if the argument is the only thing in `querybuf`, it directly becomes the `robj`'s SDS string, and a new empty `querybuf` is allocated. |
| `processCommand(client *c)` | Defined in `server.c`. Executes the parsed command and calls `resetClient` on success. |
| `resetClient(client *c)` | Resets per-command state: frees argv, resets reqtype/multibulklen/bulklen, clears ASKING flag (if not in MULTI), manages CLIENT_REPLY_SKIP state. |

**Reply Building:**

The reply subsystem uses a two-tier buffering strategy:

1. **Static buffer** (`c->buf`, 16KB): Used first for all replies. If there is room and no objects are in the reply list, data is appended directly.
2. **Reply object list** (`c->reply`): If the static buffer is full or already contains list items, reply data is appended to the last `robj` in the list (up to `PROTO_REPLY_CHUNK_BYTES`, 16KB), or a new `robj` is created.

| Function | Description |
|----------|-------------|
| `prepareClientToWrite(client *c)` | Called before adding reply data. Checks various conditions (Lua client, CLIENT_REPLY_OFF, master, fake client). If the client has no pending writes, adds it to `server.clients_pending_write` (instead of immediately installing a writable handler). This batching allows `handleClientsWithPendingWrites` to attempt synchronous writes before the event loop sleep. |
| `_addReplyToBuffer(client *c, const char *s, size_t len)` | Low-level: tries to append to the static 16KB buffer. Returns `C_ERR` if the reply list is non-empty or the buffer is full. |
| `_addReplyObjectToList(client *c, robj *o)` | Low-level: appends a robj to the reply list. If the last object is a RAW-encoded SDS and can be extended within `PROTO_REPLY_CHUNK_BYTES`, appends to it (coalescing). |
| `_addReplySdsToList(client *c, sds s)` | Low-level: takes ownership of an SDS and appends it. The SDS is either made into a new `robj` or appended to the last object. The caller must not use the SDS after this call. |
| `_addReplyStringToList(client *c, const char *s, size_t len)` | Low-level: appends a C string to the reply list. |
| `addReply(client *c, robj *obj)` | High-level: the main reply function. Tries static buffer first. For RAW objects, avoids COW by writing directly from the SDS buffer. For INT objects, tries to write the string representation directly. |
| `addReplySds(client *c, sds s)` | High-level: add reply from SDS (takes ownership). |
| `addReplyString(client *c, const char *s, size_t len)` | High-level: add reply from C string. |
| `addReplyError(client *c, const char *err)` | Sends `-ERR <err>\r\n` |
| `addReplyErrorFormat(client *c, const char *fmt, ...)` | Formatted error (sanitizes `\r\n` in the message to spaces). |
| `addReplyStatus(client *c, const char *status)` | Sends `+<status>\r\n` |
| `addReplyLongLong(client *c, long long ll)` | Sends integer reply `:<ll>\r\n` (with shared object optimization for 0 and 1). |
| `addReplyBulk(client *c, robj *obj)` | Sends bulk reply `$<len>\r\n<obj>\r\n` |
| `addReplyBulkCBuffer(client *c, const void *p, size_t len)` | Sends bulk reply from C buffer. |
| `addReplyBulkCString(client *c, const char *s)` | Sends bulk reply from C string (NULL -> null bulk). |
| `addReplyBulkLongLong(client *c, long long ll)` | Sends bulk reply from integer. |
| `addReplyDouble(client *c, double d)` | Sends bulk reply from double (handles inf/-inf). |
| `addReplyMultiBulkLen(client *c, long length)` | Sends multi-bulk header `*<length>\r\n` (with shared object optimization for small values). |
| `addReplyBulkLen(client *c, robj *obj)` | Sends bulk length header `$<len>\r\n`. |
| `addDeferredMultiBulkLength(client *c)` | Creates a placeholder node in the reply list (for when the length is not known in advance). Returns an opaque node pointer. |
| `setDeferredMultiBulkLength(client *c, void *node, long length)` | Sets the actual length in the placeholder. Optionally glues the length node to the next node to avoid separate `write(2)` calls. |

**Reply Sending:**

| Function | Description |
|----------|-------------|
| `writeToClient(int fd, client *c, int handler_installed)` | The core write function. Iterates through the static buffer (tracking `sentlen` to handle partial writes) and the reply list. Writes in a loop but limits total bytes per call to `NET_MAX_WRITES_PER_EVENT` (64KB) to ensure fairness across clients -- unless the server is over `maxmemory`, in which case it writes everything to free memory faster. On EAGAIN, returns (the writable handler will call again). On other errors, frees the client. On completion, removes the writable handler and handles `CLIENT_CLOSE_AFTER_REPLY`. |
| `sendReplyToClient(aeEventLoop *el, int fd, void *privdata, int mask)` | The writable event handler. Simply calls `writeToClient(fd, c, 1)`. |
| `handleClientsWithPendingWrites(void)` | Called by `beforeSleep`. Iterates `server.clients_pending_write` and attempts synchronous writes without installing writable handlers. If a client still has pending data after the write, installs the writable handler. Uses `AE_BARRIER` when AOF fsync=always is configured. |
| `clientHasPendingReplies(client *c)` | Returns true if `bufpos > 0` or the reply list is non-empty. |

**Output Buffer Management:**

| Function | Description |
|----------|-------------|
| `getClientOutputBufferMemoryUsage(client *c)` | Returns `reply_bytes + (sizeof(listNode) + sizeof(robj)) * listLength(reply)`. Fast O(1) calculation. |
| `checkClientOutputBufferLimits(client *c)` | Checks hard limit (exceeded = immediate trigger) and soft limit (must be exceeded continuously for `soft_limit_seconds`). Per-client-class limits: normal, slave, pubsub. Masters use normal client limits. |
| `asyncCloseClientOnOutputBufferLimitReached(client *c)` | Called after every reply addition. If limits are exceeded, schedules async close. |
| `copyClientOutputBuffer(client *dst, client *src)` | Copies the entire output buffer state from one client to another (used during AOF rewrite buffer flush). |
| `flushSlavesOutputBuffers(void)` | Synchronously writes pending data to all slaves in `SLAVE_STATE_ONLINE`. Used by `freeMemoryIfNeeded` and SHUTDOWN. |

**Other:**

| Function | Description |
|----------|-------------|
| `getClientsMaxBuffers(unsigned long *longest_output_list, unsigned long *biggest_input_buffer)` | Gathers statistics for INFO command. |
| `genClientPeerId` / `getClientPeerId` | Generates/caches the client's `ip:port` identifier. |
| `catClientInfoString` / `getAllClientsInfoString` | Generates the CLIENT LIST output. |
| `clientCommand(client *c)` | Implements the CLIENT command (LIST, KILL, SETNAME, GETNAME, PAUSE, REPLY). |
| `securityWarningCommand(client *c)` | Detects cross-protocol scripting attacks (POST / Host: headers) and kills the client. |
| `rewriteClientCommandVector` / `rewriteClientCommandArgument` / `replaceClientCommandVector` | Used by replication and AOF to modify in-flight commands. |
| `pauseClients(mstime_t end)` / `clientsArePaused(void)` | Pauses/resumes client command processing. Slaves are exempt. After unpausing, all non-slave, non-blocked clients are flagged `CLIENT_UNBLOCKED` to re-process their input buffers. |
| `processEventsWhileBlocked(void)` | Called during long operations (RDB loading, etc.) to process file events (up to 4 iterations) without blocking the event loop, allowing -LOADING errors to be sent to clients. |

### Implementation Notes

**Two-Tier Reply Buffering**: The static 16KB buffer (`c->buf`) serves as a fast path for small replies. Only when it overflows (or already has data in the reply list) does the system fall back to the object list. This avoids per-reply heap allocations for typical small commands like PING, SET, GET.

**Deferred Write Handling**: Instead of installing a writable event handler for every reply, Redis flags the client with `CLIENT_PENDING_WRITE` and adds it to `server.clients_pending_write`. The `beforeSleep` hook then attempts to write all pending data synchronously. Only if a write would block (EAGAIN) is the writable handler installed. This eliminates a `epoll_ctl` system call for most replies.

**Zero-Copy Multi-Bulk Parsing**: For large bulk arguments (>= 32KB), `readQueryFromClient` reads exactly enough bytes so the argument lands at the start of `querybuf`. `processMultibulkBuffer` then detaches the SDS as the argument's `robj`, avoiding a memcpy of up to 512MB.

**AOF fsync-always Integration**: When `AOF_FSYNC_ALWAYS` is set, `handleClientsWithPendingWrites` uses `AE_BARRIER` when installing the writable handler. This means the readable handler fires **before** the writable one for the same fd. Combined with `beforeSleep` doing the actual fsync, the sequence is: read query -> beforeSleep(fsync) -> process command -> send reply. This guarantees every command is persisted before its reply is sent.

**Client Output Buffer Limits**: Hard limits cause immediate client termination. Soft limits require the limit to be exceeded continuously for a configurable duration (default 60 seconds). Limits are per client class: normal clients default to no limit, slaves default to 256MB hard / 64MB soft over 60s, pubsub clients default to 32MB hard / 8MB soft over 60s.

**Accept Throttling**: `acceptTcpHandler` accepts up to 1000 connections per call. This prevents epoll starvation under a connection flood -- without this limit, the event loop could spend all its time accepting connections without processing existing clients.

### Relationships

- **Called by**: `server.c` (main loop, beforeSleep), `ae.c` (file event callbacks), `replication.c` (master/slave replication)
- **Calls into**: `ae.c` (file event registration), `anet.c` (socket setup, accept), `object.c` (robj creation), `zmalloc` (memory allocation), `sds` (string buffers), `server.c` (processCommand)
- **Depends on**: `server.h` (client struct definition, server globals)

---

## RIO -- Redis I/O Abstraction Layer

### Purpose

RIO is a stream-oriented I/O abstraction that provides a uniform interface for reading and writing data regardless of the underlying I/O target. The same code (e.g., RDB save/load, AOF rewrite) can operate on in-memory buffers, `FILE*` streams, or sets of file descriptors without needing to know the target type. RIO also provides optional CRC64 checksum computation and automatic fsync for file-based streams.

### Files

| File | Role |
|------|------|
| `rio.h` | Data structure definition, inline wrapper functions, public API |
| `rio.c` | Backend implementations (buffer, file, fdset), higher-level Redis protocol helpers |

### Key Data Structures

```c
struct _rio {
    // Backend function pointers (virtual methods)
    size_t (*read)(struct _rio *, void *buf, size_t len);
    size_t (*write)(struct _rio *, const void *buf, size_t len);
    off_t (*tell)(struct _rio *);
    int (*flush)(struct _rio *);
    void (*update_cksum)(struct _rio *, const void *buf, size_t len);

    uint64_t cksum;              // Current CRC64 checksum
    size_t processed_bytes;      // Total bytes read or written
    size_t max_processing_chunk; // Max bytes per single read/write call (0 = unlimited)

    // Backend-specific state (union)
    union {
        struct { sds ptr; off_t pos; } buffer;           // In-memory buffer
        struct { FILE *fp; off_t buffered; off_t autosync; } file;  // File stream
        struct { int *fds; int *state; int numfds; off_t pos; sds buf; } fdset;  // Multiple FDs
    } io;
};

typedef struct _rio rio;
```

**Backend fields explained:**

- **Buffer (`io.buffer`)**: `ptr` is the SDS buffer being read from / written to. `pos` is the current offset.
- **File (`io.file`)**: `fp` is the `FILE*`. `buffered` counts bytes written since the last fsync. `autosync` triggers an fsync after every `autosync` bytes.
- **Fdset (`io.fdset`)**: `fds` is an array of file descriptors (usually sockets). `state[i]` is 0 if fd is healthy, or the `errno` if it encountered an error. `numfds` is the number of fds. `pos` is the byte offset. `buf` is an internal SDS buffer used to batch writes before flushing.

### Key API Functions

**Initialization:**

| Function | Description |
|----------|-------------|
| `rioInitWithBuffer(rio *r, sds s)` | Initializes `r` as a buffer-based stream. The SDS `s` is used directly (no copy). |
| `rioInitWithFile(rio *r, FILE *fp)` | Initializes `r` as a file-based stream. Sets `buffered` and `autosync` to 0. |
| `rioInitWithFdset(rio *r, int *fds, int numfds)` | Initializes `r` as a multi-fd stream (for parallel writes to multiple sockets). Copies the fd array and initializes all states to 0. |
| `rioFreeFdset(rio *r)` | Frees the fd array, state array, and internal buffer for fdset streams. |

**Core I/O (inline wrappers):**

| Function | Description |
|----------|-------------|
| `rioWrite(rio *r, const void *buf, size_t len)` | Writes `len` bytes. Respects `max_processing_chunk`. Updates checksum (before write, for consistency). Returns 1 on success, 0 on failure. |
| `rioRead(rio *r, void *buf, size_t len)` | Reads `len` bytes. Respects `max_processing_chunk`. Updates checksum (after read). Returns 1 on success, 0 on failure. |
| `rioTell(rio *r)` | Returns the current offset. |
| `rioFlush(rio *r)` | Calls the backend's flush method. |

**Checksum and Auto-Sync:**

| Function | Description |
|----------|-------------|
| `rioGenericUpdateChecksum(rio *r, const void *buf, size_t len)` | Updates `r->cksum` using CRC64. Can be installed as the `update_cksum` method. |
| `rioSetAutoSync(rio *r, off_t bytes)` | Sets the autosync threshold for file streams. Every `bytes` written, `fflush` + `aof_fsync` is called. Only valid for file streams. |

**Higher-Level Redis Protocol Helpers:**

These functions write data in Redis protocol format (the same format used in AOF files):

| Function | Description |
|----------|-------------|
| `rioWriteBulkCount(rio *r, char prefix, int count)` | Writes `<prefix><count>\r\n` (e.g., `*3\r\n` or `$5\r\n`). |
| `rioWriteBulkString(rio *r, const char *buf, size_t len)` | Writes `$<len>\r\n<buf>\r\n`. |
| `rioWriteBulkLongLong(rio *r, long long l)` | Writes a long long as a bulk string. |
| `rioWriteBulkDouble(rio *r, double d)` | Writes a double (17 significant digits) as a bulk string. |

### Implementation Notes

**Three Backend Implementations:**

1. **Buffer I/O** (`rioBufferIO`): Reads from and writes to an SDS string. `flush` is a no-op since writes are immediately appended. This is the simplest backend, used for generating RDB or AOF content in memory.

2. **File I/O** (`rioFileIO`): Uses `FILE*` streams (`fread`/`fwrite`). Tracks `buffered` bytes and optionally fsyncs when the autosync threshold is exceeded. `tell` uses `ftello`. `flush` calls `fflush`.

3. **Fdset I/O** (`rioFdsetIO`): Writes to multiple file descriptors in parallel. This backend:
   - First appends all writes to an internal SDS buffer.
   - When the buffer exceeds `PROTO_IOBUF_LEN` (16KB), or when `flush` is called, writes the buffer to all fds.
   - Writes in 1KB chunks to allow the kernel to parallelize while sending.
   - Tracks per-fd error state. If all fds are in error, returns failure.
   - `read` always returns failure (fdset streams are write-only).
   - Used primarily for sending RDB or AOF data to multiple slaves simultaneously.

**Checksum Design**: The `update_cksum` function pointer is called for every chunk of data. For writes, it is called **before** the backend write (so the checksum reflects what we intended to write, even if the write fails). For reads, it is called **after** the backend read (so the checksum reflects what was actually read).

**Chunked I/O**: The `max_processing_chunk` field limits the size of each individual backend read/write call. When set, `rioWrite` and `rioRead` loop, calling the backend with at most `max_processing_chunk` bytes at a time. This is used to limit CPU time spent in a single I/O call.

**Autosync**: `rioFileWrite` automatically calls `aof_fsync` after every `autosync` bytes written. This spreads disk I/O across time rather than letting the OS accumulate huge write buffers that would cause latency spikes.

### Relationships

- **Called by**: `rdb.c` (RDB save/load), `aof.c` (AOF rewrite), `replication.c` (master sending RDB/AOF to slaves), `server.c` (import/export)
- **Calls into**: `crc64.h` (checksum), `aof.c` (`aof_fsync`), POSIX I/O (`fwrite`, `fread`, `write`, `read`), `sds` (buffer management), `zmalloc` (fdset allocation)
- **Depends on**: `sds.h`, `crc64.h`, `config.h`

---

## BIO -- Background I/O Thread Pool

### Purpose

The BIO module implements a simple background job system using POSIX threads (one thread per job type). It offloads blocking operations from the main event loop thread so they do not block Redis's single-threaded request processing. In Redis 3.x, there are two background operation types:

1. **Close file** (`BIO_CLOSE_FILE`): Deferred `close(2)` syscall. When the last owner of a file closes it and the file is unlinked, the actual deletion is slow and can block the server.
2. **AOF fsync** (`BIO_AOF_FSYNC`): Deferred `fsync(2)` on the AOF file. fsync is a blocking operation; offloading it keeps the main thread responsive.

### Files

| File | Role |
|------|------|
| `bio.h` | Public API declarations and job type constants |
| `bio.c` | Thread pool implementation, job queue management |

### Key Data Structures

**Job type constants (`bio.h`):**

```c
#define BIO_CLOSE_FILE    0   // Deferred close(2) syscall
#define BIO_AOF_FSYNC     1   // Deferred AOF fsync
#define BIO_NUM_OPS       2   // Number of job types (= number of threads)
```

**Internal job structure (`bio.c`, not exposed to API):**

```c
struct bio_job {
    time_t time;             // Creation timestamp
    void *arg1, *arg2, *arg3;  // Generic job arguments (type-dependent)
};
```

- For `BIO_CLOSE_FILE`: `arg1` is the file descriptor (cast to `void*` from `long`).
- For `BIO_AOF_FSYNC`: `arg1` is the file descriptor (cast from `long`).

**Global state (`bio.c`, static):**

```c
static pthread_t bio_threads[BIO_NUM_OPS];           // Thread handles
static pthread_mutex_t bio_mutex[BIO_NUM_OPS];       // Per-type mutex for queue access
static pthread_cond_t bio_condvar[BIO_NUM_OPS];      // Per-type condition variable
static list *bio_jobs[BIO_NUM_OPS];                  // Per-type job queues (Redis lists)
static unsigned long long bio_pending[BIO_NUM_OPS];  // Per-type pending job counts
```

### Key API Functions

| Function | Description |
|----------|-------------|
| `bioInit(void)` | Initializes the background system. Creates mutexes, condition variables, and empty job lists for each operation type. Spawns one thread per type (`BIO_NUM_OPS`), each running `bioProcessBackgroundJobs`. Sets the thread stack size to at least 4MB (growing by doubling if the system default is smaller) to avoid stack overflow on deeply nested I/O operations. |
| `bioCreateBackgroundJob(int type, void *arg1, void *arg2, void *arg3)` | Creates a new background job of the given type and enqueues it. Allocates a `bio_job`, fills in the timestamp and three generic argument pointers, acquires the type's mutex, appends the job to the queue, increments `bio_pending[type]`, signals the condition variable, and releases the mutex. |
| `bioPendingJobsOfType(int type)` | Returns the number of pending jobs of the given type. Thread-safe (uses mutex). Used by the main thread to wait for job completion before performing operations that might conflict with background threads. |
| `bioKillThreads(void)` | Cancels all background threads via `pthread_cancel` and joins them. This is an unclean shutdown used only during crash recovery (SIGSEGV handler) to allow a fast memory check without thread interference. |

**Internal thread function:**

| Function | Description |
|----------|-------------|
| `bioProcessBackgroundJobs(void *arg)` | Main loop for each background thread. The `arg` is the job type. Blocks `SIGALRM` (only the main thread handles the watchdog). Loops forever: waits on the condition variable when the queue is empty, pops the oldest job from the queue, releases the mutex, executes `close()` for `BIO_CLOSE_FILE` or `aof_fsync()` for `BIO_AOF_FSYNC`, frees the job, re-acquires the mutex, removes the job from the queue, decrements `bio_pending`. |

### Implementation Notes

**FIFO Ordering**: Jobs are added to the tail of the queue (`listAddNodeTail`) and removed from the head (`listFirst`), guaranteeing FIFO processing order. Older jobs are always processed before newer ones of the same type.

**Per-Type Thread Model**: Each job type has its own dedicated thread and queue. This prevents slow close operations from blocking AOF fsyncs, and vice versa. The job types are independent.

**No Completion Notification**: The API provides no way for the creator of a background job to be notified when it completes. The only synchronization mechanism is `bioPendingJobsOfType`, which the main thread can poll. The comments note that completion notification would be added if/when needed.

**Thread Safety**: Only the job type's mutex protects the queue and pending counter. The main thread holds the mutex while enqueuing; the worker thread holds it while dequeueing and while waiting on the condition variable.

**Crash Recovery Use Case**: `bioKillThreads` exists because during a SIGSEGV, Redis wants to do a quick memory consistency check before dumping core. Running threads could be in the middle of modifying memory, causing the check to fail with false positives. Killing the threads first gives a cleaner snapshot.

### Relationships

- **Called by**: `server.c` (initialization), `aof.c` (AOF fsync offloading), `db.c` (close offloading), `debug.c` (crash handler)
- **Calls into**: POSIX `close(2)`, `aof.c::aof_fsync`, `pthread` API
- **Depends on**: `server.h`, `zmalloc`, Redis list data structure

---

## Syncio -- Synchronous I/O with Timeout

### Purpose

`syncio.c` provides blocking I/O functions with timeout support. While Redis performs most I/O in a non-blocking fashion through the event loop, certain operations require synchronous, blocking I/O:

- **SYNC replication**: A slave performing a full resynchronization reads the RDB file over the network in a blocking manner.
- **MIGRATE command**: Must be blocking from the perspective of both instances to ensure atomic key transfer.

All functions take a timeout in milliseconds and use `aeWait` (which internally uses `poll(2)`) to wait for fd readiness with a timeout.

### File

`syncio.c` (no corresponding header; declarations are in `server.h` or used locally)

### Key Data Structures

No data structures are defined. The module consists of three pure functions that operate directly on file descriptors. It uses one internal constant:

```c
#define SYNCIO__RESOLUTION 10  // Polling resolution in milliseconds
```

This is the minimum wait interval used in the retry loop, preventing busy-polling while providing sub-10ms timeout accuracy.

### Key API Functions

| Function | Description |
|----------|-------------|
| `syncWrite(int fd, char *ptr, ssize_t size, long long timeout)` | Writes exactly `size` bytes to `fd` within `timeout` milliseconds. Loops: optimistically tries `write(2)`, advances ptr/size on success, returns total written when done. On `EAGAIN`, calls `aeWait(fd, AE_WRITABLE, wait)` where `wait` is at most `SYNCIO__RESOLUTION` ms (capped by remaining time). Returns -1 with `errno = ETIMEDOUT` on timeout, or -1 on hard I/O errors. |
| `syncRead(int fd, char *ptr, ssize_t size, long long timeout)` | Reads exactly `size` bytes from `fd` within `timeout` milliseconds. Same loop pattern as `syncWrite`. Returns 0 on short read (unexpected EOF), -1 on timeout or error. |
| `syncReadLine(int fd, char *ptr, ssize_t size, long long timeout)` | Reads one line (up to `\n`) from `fd` into `ptr`, null-terminating it. Reads one character at a time via `syncRead`. Strips trailing `\r\n`. Returns the number of bytes read (excluding the newline), or -1 on error/timeout. |

### Implementation Notes

**Optimistic Write/Read Pattern**: Each function first attempts the I/O operation directly before calling `aeWait`. This avoids the poll syscall when the fd is immediately ready (the common case for the first few iterations).

**Timeout Management**: After each failed attempt, the elapsed time is computed, and the remaining timeout is updated. The `wait` passed to `aeWait` is the minimum of the remaining timeout and `SYNCIO__RESOLUTION` (10ms). This ensures the function checks the timeout condition at least every 10ms while still waking up more quickly if I/O becomes ready.

**Partial Write Tolerance**: `syncWrite` acknowledges that on timeout, a partial write may have occurred. The caller is responsible for handling this state. `syncRead` similarly may have read a partial amount of data on timeout.

### Relationships

- **Called by**: `replication.c` (SYNC command: reading RDB from master), `cluster.c` (MIGRATE command: bulk key transfer)
- **Calls into**: `ae.c::aeWait` (poll-based fd readiness check with timeout)
- **Depends on**: POSIX `read(2)`, `write(2)`, `errno`

---

## Cross-Module Relationships and Data Flow

### Overall Architecture Diagram

```
                    +------------------+
                    |    server.c      |
                    |  (main loop,     |
                    |   beforeSleep,   |
                    |   processCommand) |
                    +--------+---------+
                             |
              +--------------+--------------+
              |              |              |
         +----v----+   +----v-----+   +----v-----+
         |  ae.c   |   |networking|   |   bio.c  |
         | (event  |   |   .c     |   | (bg I/O) |
         |  loop)  |   | (client  |   |          |
         +----+----+   | mgmt)    |   +----------+
              |         +----+-----+
    +---------+---------+    |
    |         |         |    |
+---v-+ +---v-+ +---v--+    |
|epoll| |kqueu| |select|    |
|     | |e    | |      |    |
+-----+ +-----+ +------+    |
              |              |
         +----v-----+   +---v------+
         |  anet.c  |   |  rio.c   |
         | (socket  |   | (I/O     |
         |  helpers)|   |  stream) |
         +----+-----+   +----+-----+
              |              |
         +----v-----+   +---v------+
         | syncio.c |   | rdb.c    |
         | (sync    |   | aof.c    |
         |  I/O)    |   | replic.  |
         +----------+   +----------+
```

### Data Flow for a Typical Client Request

1. **Connection Acceptance**: `server.c` registers `acceptTcpHandler` as the readable callback on the listening socket via `aeCreateFileEvent`. When a connection arrives, `anetTcpAccept` accepts it.

2. **Client Creation**: `networking.c:createClient` sets the new socket to non-blocking (`anetNonBlock`), enables TCP_NODELAY (`anetEnableTcpNoDelay`), enables keepalive (`anetKeepAlive`), and registers `readQueryFromClient` as the readable callback via `aeCreateFileEvent`.

3. **Query Arrival**: `aeProcessEvents` detects the fd is readable and calls `readQueryFromClient`, which reads data into `c->querybuf` (an SDS string) and calls `processInputBuffer`.

4. **Command Parsing**: `processInputBuffer` dispatches to `processInlineBuffer` or `processMultibulkBuffer` to parse the Redis protocol. Once a complete command is parsed, it calls `processCommand` (in `server.c`).

5. **Reply Building**: `processCommand` calls `addReply` (or its variants), which follows the two-tier buffering strategy. The client is added to `server.clients_pending_write`.

6. **beforeSleep Hook**: Before the next `aeProcessEvents` call, `beforeSleep` (in `server.c`) calls `handleClientsWithPendingWrites`, which attempts synchronous writes via `writeToClient`. If data remains, it installs `sendReplyToClient` as the writable callback via `aeCreateFileEvent`.

7. **Reply Sending**: If the synchronous write was incomplete, the event loop fires the writable callback `sendReplyToClient`, which continues writing via `writeToClient`. When all data is sent, the writable handler is removed.

8. **Client Disconnection**: On error, timeout, or `CLIENT_CLOSE_AFTER_REPLY`, `freeClient` is called, which unlinks the client from all lists, closes the socket, and frees all memory.

### Key Integration Points

- **`ae.c` <-> `networking.c`**: The event loop drives all client I/O. `networking.c` registers/deregisters file events but never calls the poll function directly.

- **`ae.c` <-> `bio.c`**: These are independent. The bio threads run completely outside the event loop. Only the main thread enqueues jobs and polls for completion.

- **`ae.c` <-> `syncio.c`**: `syncio.c` uses `aeWait` (a standalone poll wrapper in `ae.c`) for blocking I/O with timeout. It does not participate in the event loop.

- **`anet.c` <-> `networking.c`**: `networking.c` uses `anet` for all socket operations (accept, set options). `anet` is purely synchronous and stateless.

- **`rio.c` <-> `aof.c` / `rdb.c` / `replication.c`**: `rio` provides the I/O stream abstraction for AOF rewrite, RDB save/load, and master-slave data transfer. The same RDB generation code can write to a file, a buffer, or multiple slave sockets via the same `rio` interface.

- **`rio.c` <-> `bio.c`**: Not directly connected. However, `rioFileWrite` calls `aof_fsync`, which in turn calls `bioCreateBackgroundJob(BIO_AOF_FSYNC, ...)` to offload the actual fsync.

- **`bio.c` <-> `aof.c`**: The AOF module uses `bioCreateBackgroundJob(BIO_AOF_FSYNC, ...)` for every fsync. This is the only way AOF fsync is performed when the AOF fsync policy is "everysec". For "always", fsync happens synchronously in `beforeSleep` via `aof_fsync` directly.

### Thread Safety Summary

| Module | Thread Model |
|--------|-------------|
| ae.c | Single-threaded (main event loop thread only) |
| anet.c | Single-threaded (called only from main thread) |
| networking.c | Single-threaded (main event loop thread only) |
| rio.c | Single-threaded (used from main thread, but the fdset backend writes to sockets whose data was prepared on the main thread) |
| bio.c | Multi-threaded (1 main thread + 2 background threads). All synchronization via per-type mutex + condition variable. |
| syncio.c | Single-threaded (called from main thread during blocking operations, but those operations block the event loop by design) |

### Portability Notes

- **Event mechanism**: Automatically selected at compile time: evport -> epoll -> kqueue -> select
- **Socket domain**: Solaris/AIX use `AF_UNIX` instead of `AF_LOCAL` (handled by preprocessor in `anet.h`)
- **IPv6**: Full support throughout anet and networking (dual-stack with `IPV6_V6ONLY`)
- **TCP keepalive**: Linux-specific timing configuration in `anetKeepAlive`; basic `SO_KEEPALIVE` on other platforms
- **Thread stack size**: Bio threads ensure at least 4MB stack, with special handling for Solaris systems that may report 0 for the default stack size
