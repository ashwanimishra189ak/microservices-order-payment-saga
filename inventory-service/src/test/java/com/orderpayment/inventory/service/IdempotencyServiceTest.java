package com.orderpayment.inventory.service;

import com.orderpayment.inventory.domain.ProcessedEvent;
import com.orderpayment.inventory.repository.ProcessedEventRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock
    private ProcessedEventRepository repository;

    @InjectMocks
    private IdempotencyService idempotencyService;

    @Test
    void claimsNewEventOnceAndSkipsDuplicatesAndConcurrentConflicts() {
        when(repository.existsById("evt-1")).thenReturn(false);
        assertThat(idempotencyService.tryClaim("evt-1", "RESERVE", "ord-1")).isTrue();
        verify(repository).saveAndFlush(any(ProcessedEvent.class));

        when(repository.existsById("evt-1")).thenReturn(true);
        assertThat(idempotencyService.tryClaim("evt-1", "RESERVE", "ord-1")).isFalse();

        when(repository.existsById("evt-race")).thenReturn(false);
        when(repository.saveAndFlush(any(ProcessedEvent.class))).thenThrow(new DataIntegrityViolationException("duplicate"));
        assertThat(idempotencyService.tryClaim("evt-race", "RELEASE", "ord-1")).isFalse();
    }
}
