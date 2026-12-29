package io.kinetiq.reporting.infrastructure.redis;

import io.lettuce.core.ClientOptions;
import org.springframework.boot.data.redis.autoconfigure.LettuceClientOptionsBuilderCustomizer;
import org.springframework.stereotype.Component;

@Component
class RedisClientPolicy implements LettuceClientOptionsBuilderCustomizer {
    @Override
    public void customize(ClientOptions.Builder options) {
        // Reconnect for future calls, but never replay a stale cache fill.
        options.disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                .replayFilter(command -> true)
                .requestQueueSize(256);
    }
}
