package com.aegiscore.aegiscore_gateway.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class IdempotencyService {

    private static final String IDEMPOTENCY_LUA = """
            if redis.call("EXISTS", KEYS[1]) == 1 then
                return 0
            else
                redis.call("SET", KEYS[1], ARGV[1], "EX", 86400)
                return 1
            end
            """;

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> script;

    public IdempotencyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.script = new DefaultRedisScript<>(IDEMPOTENCY_LUA, Long.class);
    }

    public boolean acquireLock(String idempotencyKey, String txId) {
        String key = "aegiscore:idem:" + idempotencyKey;
        Long result = redisTemplate.execute(script, List.of(key), txId);
        return result != null && result == 1L;
    }
}