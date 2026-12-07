#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

#define UNFINISHED(name) do { \
    fprintf(stderr, "TODO cache.c: implement %s\n", name); \
    exit(EXIT_FAILURE); \
} while (0)

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Student work: synchronization and in-flight state ---------- */

/*
 * Design summary
 * --------------
 * One mutex (sync->lock) protects ALL cache state: the pool, hash index,
 * policy list, statistics, the shutdown flag, the active-fetch counter and
 * the in-flight list.  It is released only while a thread sleeps in
 * pthread_cond_wait (which drops it atomically) and across backing_fetch().
 *
 * Two kinds of waiting, two kinds of condition variable:
 *   - throttle_cv : "is a fetch slot free?"  Capacity for ONE thread is
 *                   released at a time, so the fetcher uses signal.
 *   - rec->done_cv: "has this key's fetch finished?"  Completion enables
 *                   EVERY waiter on that key, so we use broadcast.
 *
 * An in-flight record is created by the first thread to miss on a key and
 * is linked into the list BEFORE that thread waits for a fetch slot, so
 * later arrivals coalesce instead of queueing a duplicate fetch.  Records
 * are reference counted (the fetcher plus every waiter hold one reference):
 * whoever drops the count to zero destroys and frees the record, so no
 * waiter can ever touch freed memory.  Every wait loop also tests
 * `shutdown`, and cache_shutdown broadcasts on throttle_cv and on every
 * linked record, so nobody can be stranded.
 */

typedef enum {
    INF_ACTIVE,     /* fetch still pending (queued for a slot or running)    */
    INF_OK,         /* fetched and inserted into the cache                   */
    INF_FAILED,     /* backing_fetch returned an error                       */
    INF_REJECTED,   /* fetched object can never fit in the pool              */
    INF_ABORTED     /* shutdown happened before the fetch could complete     */
} inflight_status_t;

typedef struct inflight {
    char                key[KEY_BUF];
    inflight_status_t   status;
    size_t              ref_count;      /* fetcher + joined waiters          */
    pthread_cond_t      done_cv;
    struct inflight    *next;
} inflight_t;

struct cache_sync {
    pthread_mutex_t lock;
    pthread_cond_t  throttle_cv;
    int             shutdown;
    size_t          active_fetches;
    inflight_t     *inflight_head;
};

/* ---------- In-flight helpers (caller holds sync->lock) ---------- */

static inflight_t *find_inflight(cache_sync_t *s, const char *key) {
    for (inflight_t *r = s->inflight_head; r; r = r->next)
        if (strncmp(r->key, key, KEY_MAX) == 0)
            return r;
    return NULL;
}

static void unlink_inflight(cache_sync_t *s, inflight_t *rec) {
    inflight_t **pp = &s->inflight_head;
    while (*pp && *pp != rec)
        pp = &(*pp)->next;
    if (*pp)
        *pp = rec->next;
    rec->next = NULL;
}

static void release_record(inflight_t *rec) {
    if (--rec->ref_count == 0) {
        pthread_cond_destroy(&rec->done_cv);
        free(rec);
    }
}

/* ---------- Student work: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    memset(cache, 0, sizeof(*cache));

    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0)
        return -1;

    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(*cache->hash_buckets));
    if (!cache->hash_buckets) {
        pool_destroy(&cache->pool);
        return -1;
    }
    cache->bucket_count      = BUCKET_COUNT;
    cache->allocation_policy = alloc_pol;
    cache->eviction_policy   = evict_pol;
    cache->max_fetches       = max_fetches ? max_fetches : 1;

    cache->sync = calloc(1, sizeof(*cache->sync));
    if (!cache->sync) {
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }
    pthread_mutex_init(&cache->sync->lock, NULL);
    pthread_cond_init(&cache->sync->throttle_cv, NULL);
    return 0;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    cache_sync_t *s = cache->sync;

    pthread_mutex_lock(&s->lock);
    s->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);

    /* Wake everyone waiting for a fetch slot. */
    pthread_cond_broadcast(&s->throttle_cv);

    /* Wake every coalesced waiter (and PUT) on every active in-flight key.
     * Records are NOT freed here: each owner drops its own reference. */
    for (inflight_t *rec = s->inflight_head; rec; rec = rec->next)
        pthread_cond_broadcast(&rec->done_cv);

    pthread_mutex_unlock(&s->lock);
}

void cache_destroy(cache_t *cache) {
    /* Safety net: all records should already be gone by now. */
    while (cache->sync->inflight_head) {
        inflight_t *r = cache->sync->inflight_head;
        cache->sync->inflight_head = r->next;
        pthread_cond_destroy(&r->done_cv);
        free(r);
    }
    pthread_cond_destroy(&cache->sync->throttle_cv);
    pthread_mutex_destroy(&cache->sync->lock);
    free(cache->sync);
    cache->sync = NULL;
    pool_destroy(&cache->pool);
    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
}

/* ---------- Student work: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *s = cache->sync;

    pthread_mutex_lock(&s->lock);

    /* 1. Shutting down: do nothing but report. */
    if (s->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* 2. Immediate hit. */
    cache_entry_t *e = index_find(cache, req->key);
    if (e) {
        e->reference_bit = 1;
        cache->hits++;
        output_event(ev, "HIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* 3. Coalesced path: someone else is already fetching this key. */
    inflight_t *rec = find_inflight(s, req->key);
    if (rec) {
        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);

        rec->ref_count++;                        /* keep the record alive */
        while (rec->status == INF_ACTIVE && !s->shutdown)
            pthread_cond_wait(&rec->done_cv, &s->lock);

        if (s->shutdown || rec->status == INF_ABORTED) {
            output_event(ev, "ABORT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else if (rec->status == INF_OK) {
            cache->coalesced_hits++;
            e = index_find(cache, req->key);     /* may have been evicted */
            if (e)
                e->reference_bit = 1;
            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else {                                 /* FAILED or REJECTED */
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        }
        release_record(rec);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* 4. Fetcher path: first miss on this key. */
    rec = calloc(1, sizeof(*rec));
    if (!rec) {
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }
    memcpy(rec->key, req->key, KEY_MAX);
    rec->key[KEY_MAX] = '\0';
    rec->status = INF_ACTIVE;
    rec->ref_count = 1;                          /* the fetcher's reference */
    pthread_cond_init(&rec->done_cv, NULL);

    cache->misses++;
    output_event(ev, "MISS req=%zu client=%d key=%s",
                 ev->req_seq, ev->client_id, req->key);

    /* Register BEFORE waiting for a slot so latecomers coalesce onto us. */
    rec->next = s->inflight_head;
    s->inflight_head = rec;

    /* Wait for a fetch slot (cond_wait drops the lock: no hold-and-wait). */
    while (s->active_fetches >= cache->max_fetches && !s->shutdown)
        pthread_cond_wait(&s->throttle_cv, &s->lock);

    if (s->shutdown) {
        unlink_inflight(s, rec);
        rec->status = INF_ABORTED;
        pthread_cond_broadcast(&rec->done_cv);
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        release_record(rec);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    /* Claim a slot. */
    s->active_fetches++;
    cache->fetches++;
    if (s->active_fetches > cache->peak_fetches)
        cache->peak_fetches = s->active_fetches;
    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                 ev->req_seq, ev->client_id, req->key,
                 s->active_fetches, cache->max_fetches);

    /* Slow I/O happens with NO lock held. */
    pthread_mutex_unlock(&s->lock);
    size_t fetched_size = 0;
    int rc = backing_fetch(req->key, &fetched_size);
    pthread_mutex_lock(&s->lock);

    /* Release the slot and take the key out of the in-flight table. */
    s->active_fetches--;
    pthread_cond_signal(&s->throttle_cv);
    unlink_inflight(s, rec);

    /* Resolve the outcome (insertion and unlink share this one lock hold,
     * so no thread can observe the key as neither cached nor in flight). */
    if (s->shutdown) {
        rec->status = INF_ABORTED;
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
    } else if (rc != 0) {
        cache->fetch_fails++;
        rec->status = INF_FAILED;
        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);
        if (fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE) {
            cache->rejects++;
            rec->status = INF_REJECTED;
            output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                         ev->req_seq, ev->client_id, req->key, fetched_size);
        } else {
            allocate_and_insert(cache, req, fetched_size, ev);
            rec->status = INF_OK;
        }
    }

    pthread_cond_broadcast(&rec->done_cv);       /* wake all coalesced waiters */
    release_record(rec);
    pthread_mutex_unlock(&s->lock);
}

/* ---------- Student work: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *s = cache->sync;

    pthread_mutex_lock(&s->lock);

    /* Wait out any in-flight fetch of this key so an older fetch cannot
     * overwrite this PUT or create a duplicate index entry.  Re-check the
     * list each time: another GET may register a new fetch while we sleep. */
    inflight_t *rec;
    while (!s->shutdown && (rec = find_inflight(s, req->key)) != NULL) {
        rec->ref_count++;
        while (rec->status == INF_ACTIVE && !s->shutdown)
            pthread_cond_wait(&rec->done_cv, &s->lock);
        release_record(rec);
    }

    if (s->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&s->lock);
        return;
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);

    if (req->size > cache->pool.size - HEADER_SIZE) {
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, req->size);
        cache->rejects++;
        pthread_mutex_unlock(&s->lock);
        return;
    }

    cache_entry_t *old = index_find(cache, req->key);
    if (old) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     old->requested_size, req->size);
        index_remove(cache, old);
        policy_remove(cache, old);
        cache->occupancy -= old->requested_size;
        pool_free(&cache->pool, old->payload, ev);
    }

    allocate_and_insert(cache, req, req->size, ev);
    pthread_mutex_unlock(&s->lock);
}
