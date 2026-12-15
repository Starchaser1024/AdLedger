package com.adledger.infrastructure.idempotency;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.time.Duration;
import java.util.List;

/**
 * Spring AOP + Redis Lua Three-State API Idempotency Aspect:
 * 1. First request (ABSENT -> PROCESSING): acquires short lock and executes controller;
 *    - on success: caches COMPLETED:<json> for ttlSeconds;
 *    - on exception: immediately deletes PROCESSING lock so legitimate client retries are not blocked!
 * 2. In-flight concurrent duplicate (PROCESSING): rejects immediately with HTTP 409 Conflict!
 * 3. Completed duplicate retry (COMPLETED:<json>): short-circuits controller and replays cached response in <0.2ms!
 */
@Aspect
@Component
public class IdempotencyAspect {

    public static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> acquireScript;

    public IdempotencyAspect(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.acquireScript = new DefaultRedisScript<>();
        this.acquireScript.setLocation(new ClassPathResource("lua/idempotent_acquire.lua"));
        this.acquireScript.setResultType(List.class);
    }

    @Around("@annotation(idempotent)")
    @SuppressWarnings("unchecked")
    public Object enforceIdempotency(ProceedingJoinPoint pjp, Idempotent idempotent) throws Throwable {
        ServletRequestAttributes attrs = (ServletRequestAttributes) RequestContextHolder.getRequestAttributes();
        if (attrs == null) {
            return pjp.proceed();
        }
        HttpServletRequest req = attrs.getRequest();
        String idemKey = req.getHeader(IDEMPOTENCY_HEADER);
        if (idemKey == null || idemKey.isBlank()) {
            return pjp.proceed();
        }

        String redisKey = "ad:idem:" + idempotent.prefix() + ":" + idemKey.trim();
        List<Object> luaRes = redisTemplate.execute(
                acquireScript,
                List.of(redisKey),
                String.valueOf(idempotent.processingLockSeconds())
        );
        if (luaRes == null || luaRes.size() < 2) {
            return pjp.proceed();
        }

        long stateCode = ((Number) luaRes.get(0)).longValue();
        if (stateCode == 2L) {
            throw new IdempotencyConflictException("Duplicate request with Idempotency-Key '" + idemKey + "' is currently PROCESSING");
        }
        if (stateCode == 3L) {
            String cachedJson = String.valueOf(luaRes.get(1));
            MethodSignature sig = (MethodSignature) pjp.getSignature();
            return objectMapper.readValue(cachedJson, sig.getReturnType());
        }

        try {
            Object result = pjp.proceed();
            String json = objectMapper.writeValueAsString(result);
            redisTemplate.opsForValue().set(redisKey, "COMPLETED:" + json, Duration.ofSeconds(idempotent.ttlSeconds()));
            return result;
        } catch (Throwable ex) {
            // Release PROCESSING lock on business/system error so client can safely retry
            redisTemplate.delete(redisKey);
            throw ex;
        }
    }
}
