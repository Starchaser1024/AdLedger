package com.adledger.domain.entity;

import java.time.LocalDate;
import java.time.LocalDateTime;

public class ReconDiff {
    private Long id;
    private String batchNo;
    private LocalDate bizDate;
    private Long advertiserId;
    private Long campaignId;
    private String diffType;
    private Long expectedMicros;
    private Long actualMicros;
    private Long diffMicros;
    private String repairStatus;
    private String detail;
    private LocalDateTime createdAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getBatchNo() { return batchNo; }
    public void setBatchNo(String batchNo) { this.batchNo = batchNo; }
    public LocalDate getBizDate() { return bizDate; }
    public void setBizDate(LocalDate bizDate) { this.bizDate = bizDate; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public Long getCampaignId() { return campaignId; }
    public void setCampaignId(Long campaignId) { this.campaignId = campaignId; }
    public String getDiffType() { return diffType; }
    public void setDiffType(String diffType) { this.diffType = diffType; }
    public Long getExpectedMicros() { return expectedMicros; }
    public void setExpectedMicros(Long expectedMicros) { this.expectedMicros = expectedMicros; }
    public Long getActualMicros() { return actualMicros; }
    public void setActualMicros(Long actualMicros) { this.actualMicros = actualMicros; }
    public Long getDiffMicros() { return diffMicros; }
    public void setDiffMicros(Long diffMicros) { this.diffMicros = diffMicros; }
    public String getRepairStatus() { return repairStatus; }
    public void setRepairStatus(String repairStatus) { this.repairStatus = repairStatus; }
    public String getDetail() { return detail; }
    public void setDetail(String detail) { this.detail = detail; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
