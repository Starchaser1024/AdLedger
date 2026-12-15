package com.adledger.domain.entity;

import java.time.LocalDateTime;

public class GrantLot {
    private Long id;
    private String lotNo;
    private Long advertiserId;
    private Long totalMicros;
    private Long remainingMicros;
    private LocalDateTime expireAt;
    private String status;
    private Long version;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getLotNo() { return lotNo; }
    public void setLotNo(String lotNo) { this.lotNo = lotNo; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public Long getTotalMicros() { return totalMicros; }
    public void setTotalMicros(Long totalMicros) { this.totalMicros = totalMicros; }
    public Long getRemainingMicros() { return remainingMicros; }
    public void setRemainingMicros(Long remainingMicros) { this.remainingMicros = remainingMicros; }
    public LocalDateTime getExpireAt() { return expireAt; }
    public void setExpireAt(LocalDateTime expireAt) { this.expireAt = expireAt; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public Long getVersion() { return version; }
    public void setVersion(Long version) { this.version = version; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
