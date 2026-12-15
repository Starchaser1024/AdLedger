package com.adledger.infrastructure.idempotency;

import java.lang.annotation.*;

@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface Idempotent {
    String prefix();
    long ttlSeconds() default 300L;
    long processingLockSeconds() default 30L;
}
