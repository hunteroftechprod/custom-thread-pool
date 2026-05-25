package com.custom.threadpool.core;

import com.custom.threadpool.executor.CustomExecutor;

import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;

    private final BlockingQueue<Runnable> taskQueue;

    private final Set<Worker> workers =
            ConcurrentHashMap.newKeySet();

    private final AtomicBoolean isShutdown =
            new AtomicBoolean(false);

    private final AtomicInteger threadCounter =
            new AtomicInteger(0);

    public CustomThreadPool(
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads
    ) {

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;

        this.taskQueue = new ArrayBlockingQueue<>(queueSize);

        // старт core threads
        for (int i = 0; i < corePoolSize; i++) {
            startWorker();
        }
    }

    @Override
    public void execute(Runnable command) {

        if (isShutdown.get()) {
            reject(command);
            return;
        }

        boolean offered = taskQueue.offer(command);

        if (!offered) {

            if (workers.size() < maxPoolSize) {

                startWorker();

                if (!taskQueue.offer(command)) {
                    reject(command);
                }

            } else {
                reject(command);
            }
        }

        ensureMinSpareThreads();
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {

        FutureTask<T> task = new FutureTask<>(callable);

        execute(task);

        return task;
    }

    @Override
    public void shutdown() {

        isShutdown.set(true);

        for (Worker worker : workers) {
            worker.shutdownWorker();
        }

        log("Shutdown initiated");
    }

    @Override
    public void shutdownNow() {

        isShutdown.set(true);

        taskQueue.clear();

        for (Worker worker : workers) {
            worker.shutdownWorker();
        }

        log("Immediate shutdown initiated");
    }

    private void startWorker() {

        String threadName =
                "MyPool-worker-" + threadCounter.incrementAndGet();

        Worker worker = new Worker(
                threadName,
                taskQueue,
                keepAliveTime,
                timeUnit,
                this
        );

        workers.add(worker);

        worker.start();

        log("Created " + threadName);
    }

    private void ensureMinSpareThreads() {

        int idleThreads =
                workers.size() - taskQueue.size();

        if (idleThreads < minSpareThreads
                && workers.size() < maxPoolSize) {

            startWorker();
        }
    }

    public boolean isShutdown() {
        return isShutdown.get();
    }

    public boolean canTerminateWorker() {
        return workers.size() > corePoolSize;
    }

    public void onWorkerExit(Worker worker) {
        workers.remove(worker);
    }

    private void reject(Runnable task) {

        System.out.println(
                "[Rejected] Queue is full. " +
                "Running task in caller thread: "
                        + Thread.currentThread().getName()
        );

        task.run();
    }

    private void log(String msg) {
        System.out.println("[Pool] " + msg);
    }
}
