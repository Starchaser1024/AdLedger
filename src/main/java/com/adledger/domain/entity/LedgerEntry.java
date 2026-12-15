package com.adledger.domain.entity;

import java.time.LocalDateTime;

public class LedgerEntry {
    private Long id;
    private String entryNo;
    private Long advertiserId;
    private Long subAccountId;
    private String accountType;
    private String bizType;
    private String refId;
    private String direction;
    private Long amountMicros;
    private Long beforeMicros;
    private Long afterMicros;
    private Long seqNo;
    private String remark;
    private LocalDateTime createdAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getEntryNo() { return entryNo; }
    public void setEntryNo(String entryNo) { this.entryNo = entryNo; }
    public Long getAdvertiserId() { return advertiserId; }
    public void setAdvertiserId(Long advertiserId) { this.advertiserId = advertiserId; }
    public Long getSubAccountId() { return subAccountId; }
    public void setSubAccountId(Long subAccountId) { this.subAccountId = subAccountId; }
    public String getAccountType() { return accountType; }
    public void setAccountType(String accountType) { this.accountType = accountType; }
    public String getBizType() { return bizType; }
    public void setBizType(String bizType) { this.bizType = bizType; }
    public String getRefId() { return refId; }
    public void setRefId(String refId) { this.refId = refId; }
    public String getDirection() { return direction; }
    public void setDirection(String direction) { this.direction = direction; }
    public Long getAmountMicros() { return amountMicros; }
    public void setAmountMicros(Long amountMicros) { this.amountMicros = amountMicros; }
    public Long getBeforeMicros() { return beforeMicros; }
    public void setBeforeMicros(Long beforeMicros) { this.beforeMicros = beforeMicros; }
    public Long getAfterMicros() { return afterMicros; }
    public void setAfterMicros(Long afterMicros) { this.afterMicros = afterMicros; }
    public Long getSeqNo() { return seqNo; }
    public void setSeqNo(Long seqNo) { this.seqNo = seqNo; }
    public String getRemark() { return remark; }
    public void setRemark(String remark) { this.remark = remark; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
