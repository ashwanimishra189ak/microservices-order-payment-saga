package com.orderpayment.payment.repository;

import com.orderpayment.payment.domain.CustomerAccount;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface CustomerAccountRepository extends JpaRepository<CustomerAccount, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT c FROM CustomerAccount c WHERE c.customerId = :customerId")
    Optional<CustomerAccount> findByCustomerIdForUpdate(@Param("customerId") String customerId);
}
