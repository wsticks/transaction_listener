package com.williams.springkafkalistener.model;

import lombok.Data;
import lombok.ToString;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@ToString
public class Transaction {

    private String id;
    private String accountNumber;
    private BigDecimal amount;
    private String type; // DEBIT or CREDIT
    private LocalDateTime timestamp;
    private String description;

    // Constructors, getters, and setters
    public Transaction() {}

    public Transaction(String id, String accountNumber, BigDecimal amount,
                       String type, LocalDateTime timestamp, String description) {
        this.id = id;
        this.accountNumber = accountNumber;
        this.amount = amount;
        this.type = type;
        this.timestamp = timestamp;
        this.description = description;
    }

    // Getters and setters...
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getAccountNumber() { return accountNumber; }
    public void setAccountNumber(String accountNumber) { this.accountNumber = accountNumber; }

    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    @Override
    public String toString() {
        return String.format("Transaction[id=%s, account=%s, amount=%.2f, type=%s, time=%s]",
                id, accountNumber, amount, type, timestamp);
    }
}
