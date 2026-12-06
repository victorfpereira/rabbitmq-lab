package br.com.eurekacode.mensageria.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import br.com.eurekacode.mensageria.dto.CompraRequest;
import br.com.eurekacode.mensageria.dto.CompraResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import tools.jackson.databind.json.JsonMapper;

/**
 * Prova o contrato SET NX + prefixo sem depender de Docker.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RedisIdempotencyStoreTest {

    @Mock
    private StringRedisTemplate redis;

    @Mock
    private ValueOperations<String, String> values;

    private final Map<String, String> fake = new HashMap<>();

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(values);
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenAnswer(inv -> {
            String key = inv.getArgument(0);
            String val = inv.getArgument(1);
            if (fake.containsKey(key)) {
                return false;
            }
            fake.put(key, val);
            return true;
        });
        when(values.get(anyString())).thenAnswer(inv -> fake.get(inv.getArgument(0)));
        when(redis.hasKey(anyString())).thenAnswer(inv -> fake.containsKey(inv.getArgument(0)));
    }

    @Test
    void putIfAbsentGravaUmaVezComPrefixo() {
        IdempotencyStore<Boolean> store = RedisIdempotencyStore.flag(
                redis,
                "idempotency:consumer:",
                Duration.ofHours(24));

        assertThat(store.putIfAbsent("compra-1", Boolean.TRUE)).isTrue();
        assertThat(store.putIfAbsent("compra-1", Boolean.TRUE)).isFalse();
        assertThat(store.alreadyExists("compra-1")).isTrue();
        assertThat(store.get("compra-1")).contains(Boolean.TRUE);
        assertThat(fake).containsEntry("idempotency:consumer:compra-1", "1");
    }

    @Test
    void deleteRemoveChave() {
        when(redis.delete(anyString())).thenAnswer(inv -> fake.remove(inv.getArgument(0)) != null);
        IdempotencyStore<Boolean> store = RedisIdempotencyStore.flag(
                redis,
                "idempotency:consumer:",
                Duration.ofHours(24));
        store.putIfAbsent("compra-2", Boolean.TRUE);
        assertThat(store.delete("compra-2")).isTrue();
        assertThat(store.delete("compra-2")).isFalse();
        assertThat(store.get("ausente")).isEmpty();
    }

    @Test
    void jsonSerializaERecuperaCompraResponse() {
        IdempotencyStore<CompraResponse> store = RedisIdempotencyStore.json(
                redis,
                "idempotency:producer:",
                Duration.ofHours(24),
                JsonMapper.builder().build(),
                CompraResponse.class);
        CompraResponse response = CompraResponse.accepted(new CompraRequest("k-json", "SKU", 1, "cli"));
        assertThat(store.putIfAbsent("k-json", response)).isTrue();
        assertThat(store.get("k-json")).contains(response);
    }
}
