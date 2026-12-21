package io.kinetiq.worker;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannelBuilder;
import io.kinetiq.worker.v1.PdfWorkerServiceGrpc;

public final class WorkerApplication {
    public static void main(String[] args) throws InterruptedException {
        int port = Integer.parseInt(System.getenv().getOrDefault("KINETIQ_GRPC_PORT", "9090"));
        var channel = ManagedChannelBuilder.forAddress("127.0.0.1", port)
                .usePlaintext()
                .disableRetry()
                .build();
        var stop = new CountDownLatch(1);
        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stop.countDown();
            main.interrupt();
            try {
                main.join(12_000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            var worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel));
            while (stop.getCount() != 0 && !main.isInterrupted()) {
                if (!worker.processNext()) {
                    stop.await(1, TimeUnit.SECONDS);
                }
            }
        } catch (InterruptedException interrupted) {
            if (stop.getCount() != 0) {
                throw interrupted;
            }
        } finally {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(1, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException interrupted) {
                channel.shutdownNow();
                throw interrupted;
            }
        }
    }
}
