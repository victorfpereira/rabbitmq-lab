package br.com.eurekacode.mensageria.consumer.config;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.idempotency.RedisIdempotencyStore;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
public class ConsumerIdempotencyConfig {

    @Bean
    public IdempotencyStore<Boolean> consumerIdempotencyStore(
            StringRedisTemplate stringRedisTemplate,
            @Value("${compra.idempotency.ttl}") Duration ttl
    ) {
        return RedisIdempotencyStore.flag(
                stringRedisTemplate,
                AmqpConstants.REDIS_CONSUMER_PREFIX,
                ttl
        );
    }
}
