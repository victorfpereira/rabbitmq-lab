package br.com.eurekacode.mensageria.producer.config;

import br.com.eurekacode.mensageria.amqp.AmqpConstants;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import br.com.eurekacode.mensageria.idempotency.IdempotencyStore;
import br.com.eurekacode.mensageria.idempotency.RedisIdempotencyStore;
import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.json.JsonMapper;

@Configuration
public class ProducerIdempotencyConfig {

    @Bean
    public IdempotencyStore<CompraResponse> producerIdempotencyStore(
            StringRedisTemplate stringRedisTemplate,
            JsonMapper jsonMapper,
            @Value("${compra.idempotency.ttl}") Duration ttl
    ) {
        return RedisIdempotencyStore.json(
                stringRedisTemplate,
                AmqpConstants.REDIS_PRODUCER_PREFIX,
                ttl,
                jsonMapper,
                CompraResponse.class
        );
    }
}
