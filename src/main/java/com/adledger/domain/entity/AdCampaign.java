package com.adledger.domain.entity;

import java.time.LocalDateTime;

public class AdCampaign {
    private Long id;
    private Long advertiserId;
    private String name;
    private String bidType;
    private Long bidPriceMicros;
    private Long dailyBudgetMicros;
    private String status;
    private Long version;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getBidType() { return bidType; }
    public void setBidType(String bidType) { this.bidType = bidType; }
    public Long getBidPriceMicros() { return bidPriceMicros; }
    public void setBidPriceMicros(Long bidPriceMicros) { this.bidPriceMicros = bidPriceMicros; }
    public Long getDailyBudgetMicros() { return dailyBudgetMicros; }
    public void setDailyBudgetMicros(Long dailyBudgetMicros) { this.dailyBudgetMicros = dailyBudgetMicros; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public Long getVersion() { return version; }
    public void setVersion(Long version) { this.version = version; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
