package com.adledger.domain.entity;

import java.time.LocalDate;
import java.time.LocalDateTime;

public class DailyStatement {
    private Long id;
    private LocalDate statDate;
    private Long advertiserId;
    private Long campaignId;
    private Long impressionCnt;
    private Long clickCnt;
    private Long grantCostMicros;
    private Long cashCostMicros;
    private Long refundMicros;
    private Long overdeliveryCompMicros;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public LocalDate getStatDate() { return statDate; }
    public void setStatDate(LocalDate statDate) { this.statDate = statDate; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public Long getCampaignId() { return campaignId; }
    public void setCampaignId(Long campaignId) { this.campaignId = campaignId; }
    public Long getImpressionCnt() { return impressionCnt; }
    public void setImpressionCnt(Long impressionCnt) { this.impressionCnt = impressionCnt; }
    public Long getClickCnt() { return clickCnt; }
    public void setClickCnt(Long clickCnt) { this.clickCnt = clickCnt; }
    public Long getGrantCostMicros() { return grantCostMicros; }
    public void setGrantCostMicros(Long grantCostMicros) { this.grantCostMicros = grantCostMicros; }
    public Long getCashCostMicros() { return cashCostMicros; }
    public void setCashCostMicros(Long cashCostMicros) { this.cashCostMicros = cashCostMicros; }
    public Long getRefundMicros() { return refundMicros; }
    public void setRefundMicros(Long refundMicros) { this.refundMicros = refundMicros; }
    public Long getOverdeliveryCompMicros() { return overdeliveryCompMicros; }
    public void setOverdeliveryCompMicros(Long overdeliveryCompMicros) { this.overdeliveryCompMicros = overdeliveryCompMicros; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
