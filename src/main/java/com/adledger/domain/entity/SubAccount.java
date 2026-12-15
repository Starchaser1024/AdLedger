package com.adledger.domain.entity;

import java.time.LocalDateTime;

public class SubAccount {
    private Long id;
    private Long advertiserId;
    private String accountType;
    private Long availableMicros;
    private Long frozenMicros;
    private Long lastSeqNo;
    private Long version;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public String getAccountType() { return accountType; }
    public void setAccountType(String accountType) { this.accountType = accountType; }
    public Long getAvailableMicros() { return availableMicros; }
    public void setAvailableMicros(Long availableMicros) { this.availableMicros = availableMicros; }
    public Long getFrozenMicros() { return frozenMicros; }
    public void setFrozenMicros(Long frozenMicros) { this.frozenMicros = frozenMicros; }
    public Long getLastSeqNo() { return lastSeqNo; }
    public void setLastSeqNo(Long lastSeqNo) { this.lastSeqNo = lastSeqNo; }
    public Long getVersion() { return version; }
    public void setVersion(Long version) { this.version = version; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
