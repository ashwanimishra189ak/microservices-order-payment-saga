package com.orderpayment.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;

@Entity
@Table(name = "customer_accounts")
public class CustomerAccount {

    @Id
    @Column(length = 64)
    private String customerId;

    @Column(nullable = false, length = 150)
    private String customerName;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal balance;

    @Version
    private Long version;

    protected CustomerAccount() {
    }

    public CustomerAccount(String customerId, String customerName, BigDecimal balance) {
        this.customerId = customerId;
        this.customerName = customerName;
        this.balance = balance;
    }

    public boolean hasSufficientFunds(BigDecimal amount) {
        return amount != null
                && amount.compareTo(BigDecimal.ZERO) > 0
                && balance.compareTo(amount) >= 0;
    }

    public void debit(BigDecimal amount) {
        if (!hasSufficientFunds(amount)) {
            throw new IllegalStateException(
                    "Insufficient funds for customer=" + customerId + ", balance=" + balance + ", amount=" + amount);
        }
        this.balance = this.balance.subtract(amount);
    }

    public void credit(BigDecimal amount) {
        if (amount != null && amount.compareTo(BigDecimal.ZERO) > 0) {
            this.balance = this.balance.add(amount);
        }
    }

    public String getCustomerId() {
        return customerId;
    }

    public String getCustomerName() {
        return customerName;
    }

    public void setCustomerName(String customerName) {
        this.customerName = customerName;
    }

    public BigDecimal getBalance() {
        return balance;
    }

    public void setBalance(BigDecimal balance) {
        this.balance = balance;
    }
}
