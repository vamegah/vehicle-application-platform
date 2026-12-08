package com.autoreliance.legacyintegration.connector;
import java.time.Duration;
import java.util.Objects;
/**
 * Exponential backoff for connection failures (task 7.2a, Req 3.4): attempt n waits {@code initial * 2^(n-1)}, capped at {@code max}, for at
 * most {@code maxAttempts} attempts in all. The sleeper is injectable so tests run without waiting.
 */
public final class Backoff {
    private final Duration initial;
    private final Duration max;
    private final int maxAttempts;
    private final Sleeper sleeper;
    public Backoff(Duration initial, Duration max, int maxAttempts, Sleeper sleeper) {
        if (initial.isNegative() || initial.isZero() || max.compareTo(initial) < 0 || maxAttempts < 1) {
            throw new IllegalArgumentException("backoff needs 0 < initial <= max and at least one attempt");
        }
        this.initial = initial;
        this.max = max;
        this.maxAttempts = maxAttempts;
        this.sleeper = Objects.requireNonNull(sleeper);
    }
    public int maxAttempts() {
        return maxAttempts;
    }
    /** The wait before attempt {@code attempt + 1}, after {@code attempt} failures (attempt is 1-based). */
    public Duration delayAfter(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt is 1-based");
        }
        long millis = initial.toMillis();
        for (int i = 1; i < attempt && millis < max.toMillis(); i++) {
            millis *= 2;
        }
        return Duration.ofMillis(Math.min(millis, max.toMillis()));
    }
    /** Runs the call, retrying a {@link Connector.ConnectionFailure}; throws the last failure after the last attempt. */
    public <T> T call(Attempt<T> call) throws Connector.ConnectionFailure, InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                return call.run();
            } catch (Connector.ConnectionFailure failure) {
                if (attempt >= maxAttempts) {
                    throw failure;
                }
                sleeper.sleep(delayAfter(attempt));
            }
        }
    }
    @FunctionalInterface
    public interface Attempt<T> {
        T run() throws Connector.ConnectionFailure;
    }
    @FunctionalInterface
    public interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
        Sleeper REAL = d -> Thread.sleep(d.toMillis());
    }
}
