package com.adledger.domain.entity;

import java.time.LocalDateTime;

public class Advertiser {
    private Long id;
    private String name;
    private Long dailyBudgetMicros;
    private String status;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public Long getDailyBudgetMicros() { return dailyBudgetMicros; }
    public void setDailyBudgetMicros(Long dailyBudgetMicros) { this.dailyBudgetMicros = dailyBudgetMicros; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
