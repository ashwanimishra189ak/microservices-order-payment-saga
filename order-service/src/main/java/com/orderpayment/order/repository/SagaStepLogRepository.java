package com.orderpayment.order.repository;

import com.orderpayment.order.domain.SagaStepLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface SagaStepLogRepository extends JpaRepository<SagaStepLog, Long> {

    List<SagaStepLog> findByOrderIdOrderByIdAsc(String orderId);
}
