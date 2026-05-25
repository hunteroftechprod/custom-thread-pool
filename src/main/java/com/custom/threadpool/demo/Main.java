package com.custom.threadpool.demo;

import com.custom.threadpool.core.CustomThreadPool;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws Exception {

        CustomThreadPool pool = new CustomThreadPool(
                2,
                4,
                5,
                TimeUnit.SECONDS,
                5,
                1
        );

        for (int i = 1; i <= 20; i++) {

            final int taskId = i;

            pool.execute(new Runnable() {

                @Override
                public void run() {

                    System.out.println(
                            "[Task] Start " + taskId
                    );

                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }

                    System.out.println(
                            "[Task] End " + taskId
                    );
                }
            });
        }

        try {

            Future<String> future =
                    pool.submit(new Callable<String>() {

                @Override
                public String call() throws Exception {

                    Thread.sleep(500);

                    return "Result from Callable";
                }
            });

            System.out.println(
                    "[Main] Future result: "
                            + future.get()
            );

        } catch (Exception e) {

            System.out.println(
                    "[Main] Future task failed: "
                            + e.getMessage()
            );
        }

        Thread.sleep(8000);

        pool.shutdown();

        System.out.println(
                "[Main] Pool shutdown called"
        );

        Thread.sleep(2000);
    }
}
