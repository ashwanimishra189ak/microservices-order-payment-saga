package com.orderpayment.order.repository;

import com.orderpayment.order.domain.Order;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, String> {

    Optional<Order> findByClientRequestId(String clientRequestId);

    List<Order> findByCustomerIdOrderByCreatedAtDesc(String customerId);
}
