package com.adledger.domain.entity;

import java.time.LocalDate;
import java.time.LocalDateTime;

public class BillingEvent {
    private Long id;
    private String eventId;
    private Long advertiserId;
    private Long campaignId;
    private LocalDate bizDate;
    private String eventType;
    private Long rawCostMicros;
    private Long advertiserChargedMicros;
    private Long grantDeductedMicros;
    private Long cashDeductedMicros;
    private Long platformCompMicros;
    private String status;
    private String cancelReason;
    private String grantLotSlices;
    private String deductToken;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public Long getCampaignId() { return campaignId; }
    public void setCampaignId(Long campaignId) { this.campaignId = campaignId; }
    public LocalDate getBizDate() { return bizDate; }
    public void setBizDate(LocalDate bizDate) { this.bizDate = bizDate; }
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public Long getRawCostMicros() { return rawCostMicros; }
    public void setRawCostMicros(Long rawCostMicros) { this.rawCostMicros = rawCostMicros; }
    public Long getAdvertiserChargedMicros() { return advertiserChargedMicros; }
    public void setAdvertiserChargedMicros(Long advertiserChargedMicros) { this.advertiserChargedMicros = advertiserChargedMicros; }
    public Long getGrantDeductedMicros() { return grantDeductedMicros; }
    public void setGrantDeductedMicros(Long grantDeductedMicros) { this.grantDeductedMicros = grantDeductedMicros; }
    public Long getCashDeductedMicros() { return cashDeductedMicros; }
    public void setCashDeductedMicros(Long cashDeductedMicros) { this.cashDeductedMicros = cashDeductedMicros; }
    public Long getPlatformCompMicros() { return platformCompMicros; }
    public void setPlatformCompMicros(Long platformCompMicros) { this.platformCompMicros = platformCompMicros; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getCancelReason() { return cancelReason; }
    public void setCancelReason(String cancelReason) { this.cancelReason = cancelReason; }
    public String getGrantLotSlices() { return grantLotSlices; }
    public void setGrantLotSlices(String grantLotSlices) { this.grantLotSlices = grantLotSlices; }
    public String getDeductToken() { return deductToken; }
    public void setDeductToken(String deductToken) { this.deductToken = deductToken; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
