package com.orderpayment.payment.config;

import com.orderpayment.payment.domain.CustomerAccount;
import com.orderpayment.payment.repository.CustomerAccountRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

@Component
@Profile("!test")
public class PaymentDataSeeder implements CommandLineRunner {

    private final CustomerAccountRepository accountRepository;

    public PaymentDataSeeder(CustomerAccountRepository accountRepository) {
        this.accountRepository = accountRepository;
    }

    @Override
    public void run(String... args) {
        if (accountRepository.count() == 0) {
            accountRepository.saveAll(List.of(
                    new CustomerAccount("cust-1", "Alice Johnson", new BigDecimal("5000.00")),
                    new CustomerAccount("cust-low", "Bob Limited", new BigDecimal("25.00"))
            ));
        }
    }
}
