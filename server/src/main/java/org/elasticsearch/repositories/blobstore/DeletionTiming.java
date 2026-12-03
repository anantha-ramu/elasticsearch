/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.blobstore;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Arrays;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * QA instrumentation (not for merging): times each storage request made by one snapshot deletion and logs a summary.
 * <ul>
 *     <li>Logger {@code org.elasticsearch.repositories.blobstore.DeletionTiming} (INFO): phase boundaries, one thread census
 *     line per second, and a summary at the end with count, sum, p50, p90 and max per request type.</li>
 *     <li>Logger {@code org.elasticsearch.repositories.blobstore.DeletionTiming.raw} (DEBUG, off by default): one line per request.</li>
 * </ul>
 * Request types are named {@code <phase>.<type>}, for example {@code p1.list}, {@code p1.get}, {@code p1.put}, {@code 3b.batch}.
 */
public final class DeletionTiming {

    private static final Logger logger = LogManager.getLogger(DeletionTiming.class);
    private static final Logger rawLogger = LogManager.getLogger(DeletionTiming.class.getName() + ".raw");
    private static final AtomicInteger IDS = new AtomicInteger();
    private static final ThreadLocal<Context> CURRENT = new ThreadLocal<>();

    private static final String[] PHASES = { "p0", "p1", "3a", "3b" };

    /** The phase a calling thread is working in, so storage-level code that does not know the deletion can still record. */
    public static final class Context {
        private final DeletionTiming timing;
        private final String phase;

        private Context(DeletionTiming timing, String phase) {
            this.timing = timing;
            this.phase = phase;
        }

        /** Records one request; {@code type} is for example "batch", "retry" or "list". */
        public void record(String type, long nanos, long amount) {
            timing.record(phase + "." + type, nanos, amount);
        }

        public void count(String type, long n) {
            timing.count(phase + "." + type, n);
        }
    }

    /** Marks the calling thread as working in {@code phase} for this deletion until the returned handle is closed. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    /** The context of the deletion running on this thread, or null. */
    public static Context current() {
        return CURRENT.get();
    }

    private static final class Series {
        final Queue<long[]> values = ConcurrentCollections.newQueue();
    }

    private final int id = IDS.incrementAndGet();
    private final long startNanos = System.nanoTime();
    private final Map<String, Series> series = ConcurrentCollections.newConcurrentMap();
    private final Map<String, AtomicLong> counters = ConcurrentCollections.newConcurrentMap();
    private final Map<String, AtomicInteger> busy = ConcurrentCollections.newConcurrentMap();
    private final Map<String, Long> marks = new TreeMap<>();
    private final ThreadPool threadPool;
    private final String what;
    private volatile Scheduler.Cancellable sampler;
    private volatile boolean finished;

    public DeletionTiming(ThreadPool threadPool, Object what) {
        this.threadPool = threadPool;
        this.what = String.valueOf(what);
        for (String p : PHASES) {
            busy.put(p, new AtomicInteger());
        }
        mark("start");
        sampler = threadPool.scheduleWithFixedDelay(this::sample, TimeValue.timeValueSeconds(1), threadPool.generic());
    }

    private long elapsedMillis() {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    /** Logs a phase boundary, with milliseconds since the deletion was created. */
    public void mark(String name) {
        final long t = elapsedMillis();
        synchronized (marks) {
            marks.putIfAbsent(name, t);
        }
        logger.info("id={} mark={} t_ms={} what={}", id, name, t, name.equals("start") ? what : "");
    }

    public static long now() {
        return System.nanoTime();
    }

    /** Records a request that started at {@code startNanos} and moved {@code amount} bytes or items (or 0). */
    public void record(String key, long startNanos, long amount) {
        final long nanos = System.nanoTime() - startNanos;
        series.computeIfAbsent(key, k -> new Series()).values.add(new long[] { nanos, amount });
        if (rawLogger.isDebugEnabled()) {
            rawLogger.debug("id={} key={} ms={} amount={}", id, key, nanos / 1_000_000.0, amount);
        }
    }

    public void count(String key, long n) {
        counters.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(n);
    }

    /** Counts the calling thread as busy in {@code phase} until the returned scope is closed, and sets the thread's context. */
    public Scope enter(String phase) {
        busy.get(phase).incrementAndGet();
        final Context previous = CURRENT.get();
        CURRENT.set(new Context(this, phase));
        return () -> {
            busy.get(phase).decrementAndGet();
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    private void sample() {
        int active = -1;
        int queue = -1;
        if (threadPool.executor(ThreadPool.Names.SNAPSHOT) instanceof ThreadPoolExecutor tpe) {
            active = tpe.getActiveCount();
            queue = tpe.getQueue().size();
        }
        // p1 counts in-flight phase 1 tasks on whichever pool runs them (snapshot, or GENERIC with es.qa.deletion_shard_concurrency)
        int genericActive = -1;
        if (threadPool.executor(ThreadPool.Names.GENERIC) instanceof ThreadPoolExecutor g) {
            genericActive = g.getActiveCount();
        }
        logger.info(
            "id={} threads t_ms={} p0={} p1={} 3a={} 3b={} pool_active={} pool_queue={} generic_active={}",
            id,
            elapsedMillis(),
            busy.get("p0").get(),
            busy.get("p1").get(),
            busy.get("3a").get(),
            busy.get("3b").get(),
            active,
            queue,
            genericActive
        );
    }

    /** Stops the thread census without a summary, for a deletion that failed. */
    public void abort() {
        stopSampler();
        mark("aborted");
    }

    private void stopSampler() {
        final var s = sampler;
        if (s != null) {
            s.cancel();
        }
    }

    /** Logs the summary once, when the whole deletion, including the cleanup, is done. */
    public synchronized void summarize() {
        if (finished) {
            return;
        }
        finished = true;
        stopSampler();
        mark("end");
        final StringBuilder sb = new StringBuilder();
        synchronized (marks) {
            marks.forEach((k, v) -> sb.append(' ').append(k).append('=').append(v));
        }
        logger.info("id={} SUMMARY marks_ms:{}", id, sb);
        for (var e : new TreeMap<>(series).entrySet()) {
            final long[][] v = e.getValue().values.toArray(new long[0][]);
            final long[] d = new long[v.length];
            long sum = 0;
            long amount = 0;
            for (int i = 0; i < v.length; i++) {
                d[i] = v[i][0];
                sum += d[i];
                amount += v[i][1];
            }
            Arrays.sort(d);
            logger.info(
                "id={} SUMMARY key={} count={} sum_ms={} p50_ms={} p90_ms={} max_ms={} amount_sum={}",
                id,
                e.getKey(),
                d.length,
                sum / 1_000_000,
                d[d.length / 2] / 1_000_000.0,
                d[Math.min(d.length - 1, (int) (d.length * 0.9))] / 1_000_000.0,
                d[d.length - 1] / 1_000_000.0,
                amount
            );
        }
        counters.forEach((k, v) -> logger.info("id={} SUMMARY counter={} value={}", id, k, v.get()));
    }
}
