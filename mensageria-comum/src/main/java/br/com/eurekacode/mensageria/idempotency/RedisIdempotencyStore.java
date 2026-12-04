package br.com.eurekacode.mensageria.idempotency;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Function;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

public class RedisIdempotencyStore<T> implements IdempotencyStore<T> {

    private final StringRedisTemplate redis;
    private final String keyPrefix;
    private final Duration ttl;
    private final Function<T, String> serializer;
    private final Function<String, T> deserializer;

    public RedisIdempotencyStore(
            StringRedisTemplate redis,
            String keyPrefix,
            Duration ttl,
            Function<T, String> serializer,
            Function<String, T> deserializer
    ) {
        this.redis = redis;
        this.keyPrefix = keyPrefix;
        this.ttl = ttl;
        this.serializer = serializer;
        this.deserializer = deserializer;
    }

    public static <T> RedisIdempotencyStore<T> json(
            StringRedisTemplate redis,
            String keyPrefix,
            Duration ttl,
            JsonMapper jsonMapper,
            Class<T> type
    ) {
        return new RedisIdempotencyStore<>(
                redis,
                keyPrefix,
                ttl,
                value -> writeJson(jsonMapper, value),
                raw -> readJson(jsonMapper, raw, type)
        );
    }

    public static RedisIdempotencyStore<Boolean> flag(
            StringRedisTemplate redis,
            String keyPrefix,
            Duration ttl
    ) {
        return new RedisIdempotencyStore<>(
                redis,
                keyPrefix,
                ttl,
                value -> "1",
                raw -> Boolean.TRUE
        );
    }

    @Override
    public Optional<T> get(String key) {
        String raw = redis.opsForValue().get(redisKey(key));
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(deserializer.apply(raw));
    }

    @Override
    public boolean putIfAbsent(String key, T value) {
        Boolean created = redis.opsForValue().setIfAbsent(redisKey(key), serializer.apply(value), ttl);
        return Boolean.TRUE.equals(created);
    }

    @Override
    public boolean alreadyExists(String key) {
        return Boolean.TRUE.equals(redis.hasKey(redisKey(key)));
    }

    @Override
    public boolean delete(String key) {
        return Boolean.TRUE.equals(redis.delete(redisKey(key)));
    }

    private String redisKey(String key) {
        return keyPrefix + key;
    }

    private static <T> String writeJson(JsonMapper jsonMapper, T value) {
        try {
            return jsonMapper.writeValueAsString(value);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Falha ao serializar valor de idempotência", ex);
        }
    }

    private static <T> T readJson(JsonMapper jsonMapper, String raw, Class<T> type) {
        try {
            return jsonMapper.readValue(raw, type);
        } catch (JacksonException ex) {
            throw new IllegalStateException("Falha ao desserializar valor de idempotência", ex);
        }
    }
}
