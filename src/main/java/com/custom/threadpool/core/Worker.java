package com.custom.threadpool.core;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class Worker extends Thread {

    private final BlockingQueue<Runnable> taskQueue;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final CustomThreadPool pool;

    private final AtomicBoolean isRunning = new AtomicBoolean(true);

    public Worker(String name,
                  BlockingQueue<Runnable> taskQueue,
                  long keepAliveTime,
                  TimeUnit timeUnit,
                  CustomThreadPool pool) {
        super(name);
        this.taskQueue = taskQueue;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.pool = pool;
    }

    @Override
    public void run() {
        try {
            while (isRunning.get() && !pool.isShutdown()) {

                Runnable task = taskQueue.poll(keepAliveTime, timeUnit);

                if (task == null) {
                    // idle timeout
                    if (pool.canTerminateWorker()) {
                        log(getName() + " idle timeout, stopping.");
                        break;
                    } else {
                        continue;
                    }
                }

                log(getName() + " executes task");
                task.run();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            pool.onWorkerExit(this);
            log(getName() + " terminated.");
        }
    }

    public void shutdownWorker() {
        isRunning.set(false);
        this.interrupt();
    }

    private void log(String msg) {
        System.out.println("[Worker] " + msg);
    }
}
