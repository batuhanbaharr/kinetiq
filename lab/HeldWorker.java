package io.kinetiq.worker;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;

// Compiled only for the lab image. Exercise real claiming and heartbeats without completing.
public final class HeldWorker {
    public static void main(String[] args) throws Exception {
        WorkerApplication.run(fixture -> {
            System.out.println("Holding claimed PDF");
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                throw new IOException(stopped);
            }
            throw new AssertionError("Latch cannot open");
        });
    }
}
