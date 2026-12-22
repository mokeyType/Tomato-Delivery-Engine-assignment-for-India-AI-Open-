package org.example.tomato.common.tx;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Executes a transactional block in a fresh transaction, retrying transient deadlocks
 * and lock wait timeouts up to configured max attempts with jittered backoff.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransactionRetryExecutor {

    private final TransactionTemplate transactionTemplate;
    private final TomatoProperties properties;

    public <T> T execute(String operationName, Supplier<T> action) {
        int maxAttempts = Math.max(1, properties.getDispatch().getMaxTxAttempts());
        RuntimeException last = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return transactionTemplate.execute(status -> action.get());
            } catch (ConcurrencyFailureException ex) {
                last = ex;
                log.warn("Transient DB lock failure during {} (attempt {}/{}): {}",
                        operationName, attempt, maxAttempts, ex.getMessage());
                if (attempt < maxAttempts) {
                    sleepJitter(attempt);
                }
            }
        }
        throw last;
    }

    public void executeVoid(String operationName, Runnable action) {
        execute(operationName, () -> {
            action.run();
            return null;
        });
    }

    private void sleepJitter(int attempt) {
        long baseMs = 20L * attempt;
        long jitter = ThreadLocalRandom.current().nextLong(5, 35);
        try {
            Thread.sleep(baseMs + jitter);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
