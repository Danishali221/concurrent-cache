# Concurrent Fetch-on-Miss Cache (C, pthreads)

A thread-safe, variable-size object cache that sits in front of a slow backing store. Many client threads issue `GET` and `PUT` requests at the same time. On a miss, the cache fetches the object from the backing store, allocates space for it in a fixed-size memory pool (evicting older entries if needed), and serves it to every thread that asked for it.

The hard part is the concurrency. The design lets cache hits keep going while slow fetches are in progress. It also combines duplicate misses on the same key into one fetch, caps how many fetches can run at once, and shuts down cleanly without leaving a thread stuck waiting.

Built for CSC 139 (Operating System Principles) at Sacramento State, Fall 2026.

## What I built vs. what was provided

This repo has the full buildable project, so most of the files are the instructor's scaffold.

| File | Author |
|---|---|
| `cache.c`, from the "Student work" sections onward: the synchronization design, in-flight fetch table, `cache_init`, `cache_shutdown`, `cache_destroy`, `handle_get`, `handle_put` | **Me** |
| `cache.c`, the top section: thread-safe `output_event`, FIFO/CLOCK victim selection, `evict_one`, `allocate_and_insert` | Provided |
| `main.c`, `trace.c`, `backing.c`, `pool.c`, `index.c`, `cachelab.h`, `Makefile` | Provided (driver, simulated backing store, memory pool, hash index) |
| `tests/check_p3.py`, `test_tr/*.trace` | Provided (test suite and workloads) |

The instructor gave permission to publish the course projects and scaffolding.

## How it works

One mutex protects all cache state: the memory pool, hash index, eviction list, statistics, shutdown flag, active-fetch counter and in-flight table. The lock is only released inside `pthread_cond_wait` and around the slow `backing_fetch()` call.

A `GET` takes one of four paths:

1. **Shutdown.** If the cache is shutting down, report `ABORT` and return.
2. **Hit.** The key is already in the index. Set its reference bit (for CLOCK eviction) and return.
3. **Coalesced wait.** Another thread is already fetching this key. Join its in-flight record and wait on that record's condition variable instead of starting a second fetch.
4. **Fetcher.** This is the first miss on the key. Create an in-flight record, wait for a fetch slot (at most `max_fetches` at once), **drop the lock**, call `backing_fetch()`, then take the lock back, insert the object, and broadcast to everyone waiting on that key.

Key decisions:

- **Releasing the lock during the slow fetch.** Holding the mutex across `backing_fetch()` would make every hit wait behind the slowest miss. Releasing it lets hits on other keys continue while the fetch runs.
- **Registering the in-flight record before waiting for a slot.** If the first thread to miss had to wait for a slot before registering, a second thread missing on the same key would not see it and would start a duplicate fetch. Registering first means later arrivals always join the existing fetch.
- **Two kinds of condition variables.** `throttle_cv` frees one fetch slot at a time, so it uses `signal`. Each record's `done_cv` releases every thread waiting on that key, so it uses `broadcast`.
- **Reference-counted in-flight records.** The fetcher and every waiter each hold a reference, and whoever drops the count to zero frees the record. This prevents a waiter that wakes up late from touching freed memory.
- **Unlinking and inserting under one lock hold.** No thread can ever see a key that is neither cached nor in flight, which would trigger a duplicate fetch.
- **`PUT` waits for an in-flight fetch on its key** (and checks again after waking). Otherwise an older fetch could finish after the `PUT` and overwrite the newer value.
- **Shutdown** sets a flag and broadcasts on `throttle_cv` and on every in-flight record. Every wait loop checks the flag, so no thread can be left stuck.

## Build and run

Requirements: `gcc`, `make`, `python3`. Valgrind is optional, for the Helgrind and memcheck targets.

```bash
make                  # builds ./cachelab (-Wall -Wextra -Werror)
make test             # standard concurrency test suite
make test-stress      # stress mode
make test-helgrind    # data-race checks with Valgrind Helgrind
make test-valgrind    # memory-leak checks with Valgrind memcheck
```

Run a single trace:

```bash
./cachelab <pool_size> <trace_file> <num_clients> -a first|best -e fifo|clock \
           [-f max_fetches] [--latency-ms N] [--jitter] [--barrier-start]

./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
```

## Example output

A cache stampede: four clients ask for key `A` at the same moment. One thread fetches it and the other three wait on that fetch, so the backing store is hit once instead of four times.

```
MISS req=0 client=3 key=A
FETCH_START req=0 client=3 key=A active=1/2
COALESCED_WAIT req=2 client=1 key=A
COALESCED_WAIT req=3 client=2 key=A
COALESCED_WAIT req=1 client=0 key=A
FETCH_DONE req=0 client=3 key=A size=200
ALLOC req=0 client=3 key=A addr=24 size=200
COALESCED_HIT req=3 client=2 key=A
MISS req=4 client=2 key=B
FETCH_START req=4 client=2 key=B active=1/2
COALESCED_HIT req=1 client=0 key=A
HIT req=5 client=0 key=A
COALESCED_HIT req=2 client=1 key=A
FETCH_DONE req=4 client=2 key=B size=100
ALLOC req=4 client=2 key=B addr=248 size=100
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

## Verification

```
$ make test
All P3 cache concurrency checks passed (standard mode).
$ make test-stress
All P3 cache concurrency checks passed (stress mode).
$ make test-helgrind
==1593== ERROR SUMMARY: 0 errors from 0 contexts (suppressed: 105 from 33)
==1598== ERROR SUMMARY: 0 errors from 0 contexts (suppressed: 396 from 55)
$ make test-valgrind
==1606== All heap blocks were freed -- no leaks are possible
==1611== All heap blocks were freed -- no leaks are possible
```

## Limitations and next steps

- One global mutex keeps the design simple and easy to reason about, but every request competes for it. Striping locks by hash bucket would let hits on different keys run in parallel.
- `find_inflight` scans a linked list, which is fine for a handful of concurrent fetches. With many more it should become a hash table.
- A thread that times out or is cancelled while waiting on a fetch is not handled. All waits are unbounded until the fetch completes or the cache shuts down.
