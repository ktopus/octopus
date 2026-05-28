# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Octopus is an in-memory storage framework with clustering and replication support. Key idea: low latency achieved by keeping all data in RAM; sharding allows horizontal scaling by distributing full dataset across cluster nodes, each storing its portion in RAM.

## Build Commands

```bash
# Initial setup (from git checkout)
autoconf
./configure [--enable-modules="box memcached stranslate feeder"] [--enable-clients="octobench qbench"]

# Build
make

# Clean
make clean

# Full clean (including configure byproducts)
make distclean

# Run tests
make test

# Run individual module tests
cd mod/box/test && ruby 00_test_basic.rb
```

**Requirements:**
- GCC with Objective-C support (gobjc or gcc with ObjC runtime)
- GNU make
- Ragel (for generating parsers from .rl files)
- Confetti (for config file generation from .cfg_tmpl files)
- On AlmaLinux9: use `CC=gobjc ./configure`

**Compile-time flags** (`OCT_RECOVERY`, `OCT_CHILDREN`, etc.) enable lightweight builds without WAL/replication infrastructure for specific use cases (e.g. request aggregators/routers).

## Architecture

### Directory Structure

- `src/` - Core implementation: fibers, networking, replication, WAL
- `src-lua/` - Lua bindings (fiber.lua, socket.lua, iproto.lua, etc.)
- `include/` - Public headers
- `mod/` - Pluggable storage modules
  - `box/` - Primary data store with dynamic tables and Lua application support
  - `memcached/` - Sharded key-value store with memcached protocol
  - `stranslate/` - Port translation for legacy client sharding
  - `feeder/` - Asynchronous replication support
- `cfg/` - Configuration system (generated from .cfg_tmpl by confetti)
- `client/` - Client libraries and benchmarks (libiproto, octobench, qbench)
- `third_party/` - Dependencies: LuaJIT, libev, libcoro, lz4, palloc, etc.

### Key Components

**Fibers (src/fiber.m, include/fiber.h):**
- Cooperative multitasking using coroutines
- Each fiber has its own stack and can yield/resume
- Fiber scheduling integrated with libev event loop

**Replication (src/log_io_*.m, include/log_io*.h):**
- Two modes: POR (asynchronous, manual leader selection) and RAFT (synchronous, automatic leader election)
- WAL (Write-Ahead Log) for durability. Real disk writes are executed in a separate process (`_WLog`) via UNIX pipe to avoid blocking the main event loop. LSN is a sequential counter across the entire WAL for ordering and binding snapshots to a specific WAL position. On recovery, integrity is checked via checksum and LSN continuity. A file with partially corrupted data is considered broken from the first unreadable record, but recovery continues if subsequent files continue the LSN sequence — this allows recovery to proceed after octopus crash and resume writing to a new file without blocking subsequent loads.
- **Snapshots**: always full, created via `fork()` for simplicity. Reduces WAL size needed for data loading and speeds up recovery. Child process writes snapshot to disk while parent continues. COW (copy-on-write) efficiently captures consistent state. HUGEPAGE for salloc arenas speeds up `fork()` — fewer TLB misses.

**Indexes (src/index/, include/index.h):**
- Multiple index types: HASH, TREE (B-tree), PHASH (pointer hash with linear hashing and mremap-based growth for large datasets)
- Support for unique and non-unique indexes
- Field types: NUM (various sizes), STRING

**Protocol (src/iproto*.m, include/iproto*.h):**
- Binary iproto protocol for client communication
- Sharding is a core concept in octopus, but actual data distribution across shards is the app's responsibility. memcached module is an example of an app with built-in sharding via config. box implements client-side sharding (legacy). stranslate module redirects legacy clients addressing a specific port to a configured shard.
- **Internal request forwarding**: redirects request to an octopus instance that can serve the shard. `NET_SERVICE_IPROTO_SHARDED_ONLEADER` flag determines if request must go to leader or any replica.
- Sharding topology is configured via `shard_op:peers` — list of instances per shard, first is always leader. Instances not in list receive info from leaders via UDP and forward to leader.
- **Admin interface** on separate port: view current shard configuration/state, memory stats (salloc, palloc, malloc), and all statistics currently sent to Graphite. History available only through Graphite. With `admin_exec_lua` flag enabled, allows executing Lua code with results. Lua disabled by default, can be toggled by admins without restart. No auth/encryption — OS-level access control (bind to localhost, firewall).

### Object System

The codebase uses Objective-C for its object system. Classes are defined with `@interface`/`@implementation`. Key patterns:
- Protocols for interfaces (e.g., `id<Executor>`)
- Memory management follows traditional ObjC conventions

### Error Handling

Three-level system:

| Level | Mechanism | When to use |
|-------|-----------|-------------|
| **1. Recoverable** | Return codes (`return -1`, `NULL`, etc.) | Expected failures: bad input, network timeout, resource busy. Caller checks and handles |
| **2. Unrecoverable** | `@throw` / `@catch` | OOM where recovery is possible (e.g. defragmentation, partial cleanup). Programmer bugs. Cleanup on unwind path, log, terminate fiber. `@throw (id)w` passes a value (cast to generic `id`) for logging at catch point |
| **3. Fatal** | `panic` | Truly unrecoverable OOM (no memory left after all recovery attempts), memory corruption. Also: OOM cases that haven't yet been moved to level 2. Instant `abort()` + stack trace, no unwind |

**Rationale:** Return codes are checked locally in Lua-friendly style. `@throw` is for rare cases where unwind + cleanup is needed — caught high in the call stack. `panic` is for situations where continued execution would be dangerous (heap corruption) or meaningless (no memory left in fixed arena).

**`errno` discipline.** `errno` is only defined when a system call returns an error indicator (usually `-1` or `NULL`). Two equivalent patterns for safe errno checking:

- **Guard pattern:** `if ((r < 0) && (errno == EINTR))` — verify the call failed before inspecting errno. Prevents stale errno from a previous call being misinterpreted.
- **Clear-then-check:** `errno = 0;` before the call, `if (errno != 0)` after. Equivalent to the guard pattern.

Never check errno without either a return-value guard or a prior `errno = 0`. Checking `errno` after a successful call (e.g. `recv` returning 0 for EOF) reads undefined data — stale `EAGAIN`/`EINTR` from an unrelated prior call can cause spurious retries or dropped connections.

**assert** is never disabled even in release builds (NDEBUG is not defined), so it is always a guaranteed fatal-with-log mechanism — functionally equivalent to panic. Combined with the project's custom `__assert_fail` (see say.m) that routes through `vpanic` (see say.m), every assert failure produces a log message with backtrace before abort.

### Memory Management

Octopus uses three memory allocators and a reference counting system:

#### palloc (pool allocator)
Used for **temporary data** as a stack replacement. Fiber stacks are only 32KB, so pool allocator handles data that lives within one event-processing cycle. Clears entirely at cycle end — no need to free individual allocations. The downside is that you must not use memory after the pool is cleared.

```objc
palloc(pool, size)   // allocate in pool
prelease(pool)       // clear entire pool at once
```

#### pchunk_* (chunk allocator)
Used for data that lives **longer than a processing cycle**: client receive buffers (live as long as the connection), global Lua buffers. Features:
- Fast resize for very large buffers
- Can shrink in size
- **PCHUNK_MAX_DSIZE** — smoothing mechanism: request large → small → large = no redundant operations

#### salloc (slab allocator)
Used for a **large number of frequently created/destroyed persistent objects**. Reduces memory fragmentation during long-running operation and speeds up alloc/dealloc via caching and reusing previously freed blocks. HUGEPAGE is used for both FIXED and GROW arenas to speed up fork during snapshot dumping.

#### vbuf (variable-size buffer)
Unified interface wrapping different memory concepts:

| vbuf type | underlying memory | purpose |
|-----------|------------------|---------|
| `vbuf_rwpool` | palloc (pool) | temporary buffers |
| `vbuf_rwchunk` | pchunk_* | client receive buffers |
| `vbuf_rwfixed` | stack (watch out: 32KB fiber stack!) | very small temporary buffers |
| `vbuf_ro` | read-only memory wrapper | parsing raw binary data |

#### Reference counting (object_ref/incr_ref/decr_ref)
Used **everywhere copying memory would be inefficient** — not just for net_wbuf. Example: passing objects to procedure calls where the procedure may yield and the original reference could be deleted.

Also used for **temporary objects that must be deleted in `fiber_gc`** at the end of processing cycle. This is an analog of Objective-C's `retain`/`release`/`autorelease` mechanism. They are used in parallel — not all Octopus objects inherit from `Object` because virtual functions in Objective-C are slow.

Behavior:
- **Small object** → copied into destination pool, original can be discarded
- **Large object** → reference is passed, object is not freed until all references are dropped

#### net_wbuf reference encoding
`net_wbuf` uses a pointer/slot encoding scheme for efficient memory management without copying large objects:

- A `uintptr_t` stored in `netmsg->ref[]` either:
  - **MSB = 0**: `tnt_object*` pointer → cleaned via `object_decr_ref()`
  - **MSB = 1**: slot index into Lua `ref_registry` → cleaned via `__netmsg_unref__()` Lua function

Lua side (`net.lua`):
```lua
-- Store object in registry, return slot with MSB set
return ffi.C.netmsg_bitset(slot, 63)
```

C side (`net_buf.m`):
```c
#define NET_WBUF_LUA_REF (((uintptr_t)1) << 63)
// cleanup: if (ref & NET_WBUF_LUA_REF) → Lua; else → object_decr_ref()
```

Why this works: On x86-64, canonical addresses use only bits 0-47, bits 48-63 are always 0 (or sign-extended). So MSB (bit 63) is safe to use as a flag. The slot index is a lightweight handle — no need for an internal structure. This is used only locally in `net_wbuf` and never exposed outside.

#### xmalloc / xfree (standard malloc/free)
Used for a **small amount of persistent data** that lives either the entire program lifetime (e.g. configuration) or relatively long (e.g. `struct palloc_pool` themselves — although intended for temporary objects within a processing cycle, the pools themselves can live relatively long).

#### mlock / HUGEPAGE
- **HUGEPAGE** — only for salloc, to speed up fork during snapshot dumping. Other memory is simply discarded by the child process during snapshot fork to avoid complicating parent's writes to associated pages.
- **mlock** — rarely used, only in extreme cases (lock all process memory to prevent swapping).

### Configuration System

Configuration files use a custom format generated by the `confetti` tool:
- `.cfg_tmpl` files define configuration schemas
- Generated `.cfg` files are the actual runtime configs
- Configuration can be reloaded at runtime via admin interface or `kill -USR2`

### Observability

Octopus supports **extensive metrics** for monitoring most aspects of its operation, including those critical for low-latency workloads (e.g. palloc/salloc memory, fiber timing, network buffers, WAL latency). Metrics are exported to Graphite via UDP and can be analyzed with external tools.

### Lua Integration

LuaJIT is embedded for building full applications and stored procedures:
- Lua bindings in `src-lua/*.lua`
- C bridges in `src-lua/*_lua.m` (ObjC methods callable from Lua)
- FFI definitions in `cdef.lua` and `cdef_base.lua`
- Full Lua applications: services, background tasks, complex business logic (example: `queued` - message queue service in 2000+ lines of Lua)

## Testing

Tests are written in Ruby and located in `mod/*/test/`. Test files follow the naming pattern `NN_test_description.rb`.

```bash
# Run a specific test
ruby mod/box/test/00_test_basic.rb

# Tests expect octopus binary in repository root
# Tests create temporary files in test/var/
```

## Running Octopus

```bash
# Initialize storage
./octopus --config doc/example.cfg --init-storage

# Start server
./octopus --config doc/example.cfg

# Custom config
cp cfg/octopus_box.cfg custom.cfg
# Edit custom.cfg
./octopus --config custom.cfg --init-storage
./octopus --config custom.cfg
```

## Code Conventions

- Source files use `.m` extension (Objective-C) or `.c` for pure C
- Ragel parsers use `.rl` extension, generating `.m` files
- Comments and documentation in Russian throughout the codebase
- Line comments in headers often contain detailed API documentation
