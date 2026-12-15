package com.adledger.domain;

public enum BillingMode {
    V1_MYSQL_LOCK,
    V2_REDIS_LUA_SINGLE,
    V3_LEASE_MICROBATCH
}
