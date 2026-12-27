package io.kinetiq.job.grpc;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

@Component
@Profile("dev")
public class PdfWorkerServer {
    private final Server server;

    PdfWorkerServer(PdfWorkerAdapter adapter, @Value("${kinetiq.grpc.port}") int port,
                           @Value("${kinetiq.grpc.address:127.0.0.1}") String address) {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(address, port))
                .addService(adapter)
                .build();
    }

    @PostConstruct
    void start() throws IOException {
        server.start();
    }

    public int port() {
        return server.getPort();
    }

    @PreDestroy
    void stop() {
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException interrupted) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
