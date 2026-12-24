package io.github.ncitakovic.raftkv.raft;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Production {@link Scheduler}: a single-threaded {@link ScheduledExecutorService}, whose one
 * thread is the node's Raft thread.
 */
public final class ExecutorScheduler implements Scheduler, AutoCloseable {

    private static final int CLOSE_TIMEOUT_SECONDS = 5;

    private final ScheduledExecutorService executor;

    /**
     * @param executor must run tasks one at a time on a single thread, or Raft state could be
     *     changed concurrently; {@link #singleThread} creates one
     */
    public ExecutorScheduler(ScheduledExecutorService executor) {
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /** A scheduler with its own daemon thread named {@code threadName}, e.g. {@code raft-node-1}. */
    public static ExecutorScheduler singleThread(String threadName) {
        Objects.requireNonNull(threadName, "threadName");
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, threadName);
            thread.setDaemon(true);
            return thread;
        });
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false); // see close()
        return new ExecutorScheduler(executor);
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public Cancellable schedule(Duration delay, Runnable task) {
        ScheduledFuture<?> future = executor.schedule(task, delay.toNanos(), TimeUnit.NANOSECONDS);
        return () -> future.cancel(false);
    }

    /** Monotonic, unlike wall-clock time, so a clock adjustment cannot make a leader look silent. */
    @Override
    public long nowMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    /**
     * Stops the thread after the running task and the tasks already due; timers not yet due are
     * dropped, and new tasks are refused. Nothing is interrupted: that would break off a disk write,
     * which the node would take for a disk error. Only if this takes longer than
     * {@value #CLOSE_TIMEOUT_SECONDS} s is the thread interrupted and the rest dropped. Must not be
     * called on the Raft thread, which would wait for its own end.
     */
    @Override
    public void close() {
        executor.shutdown();
        try {
            if (executor.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        executor.shutdownNow();
    }
}
