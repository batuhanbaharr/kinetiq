package io.kinetiq.worker;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannelBuilder;
import io.kinetiq.worker.v1.PdfWorkerServiceGrpc;

public final class WorkerApplication {
    public static void main(String[] args) throws InterruptedException, IOException {
        run(PdfWorker::countPages);
    }

    static void run(PdfWorker.PageCounter counter) throws InterruptedException, IOException {
        String host = System.getenv().getOrDefault("KINETIQ_GRPC_HOST", "127.0.0.1");
        int metricsPort = Integer.parseInt(System.getenv().getOrDefault("KINETIQ_METRICS_PORT", "0"));
        int port = Integer.parseInt(System.getenv().getOrDefault("KINETIQ_GRPC_PORT", "9090"));
        var channel = ManagedChannelBuilder.forAddress(host, port)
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

        try (var metrics = new WorkerMetrics(metricsPort)) {
            var worker = new PdfWorker(PdfWorkerServiceGrpc.newBlockingStub(channel), counter,
                    Duration.ofSeconds(15), Duration.ofMinutes(15), metrics.registry);
            int idleMillis = 50;
            while (stop.getCount() != 0 && !main.isInterrupted()) {
                if (worker.processNext()) {
                    idleMillis = 50;
                } else {
                    stop.await(idleMillis, TimeUnit.MILLISECONDS);
                    idleMillis = Math.min(1000, idleMillis * 2);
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
