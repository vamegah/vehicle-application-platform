package com.autoreliance.legacyintegration.connector;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
/** Task 7.2a unit tests of the exponential backoff (Req 3.4). */
class BackoffTest {
    final List<Duration> waits = new ArrayList<>();
    Backoff backoff(int attempts) {
        return new Backoff(Duration.ofMillis(100), Duration.ofMillis(1000), attempts, waits::add);
    }
    @Test
    void theDelayDoublesFromTheInitialValueAndStopsAtTheMaximum() {
        Backoff b = backoff(10);
        assertThat(List.of(b.delayAfter(1), b.delayAfter(2), b.delayAfter(3), b.delayAfter(4), b.delayAfter(5), b.delayAfter(60)))
                .containsExactly(Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofMillis(400), Duration.ofMillis(800),
                        Duration.ofMillis(1000), Duration.ofMillis(1000));
    }
    @Test
    void aConnectionFailureIsRetriedUntilItSucceeds() throws Exception {
        int[] calls = {0};
        String result = backoff(5).call(() -> {
            if (++calls[0] < 3) {
                throw new Connector.ConnectionFailure("unreachable");
            }
            return "ok";
        });
        assertThat(result).isEqualTo("ok");
        assertThat(calls[0]).isEqualTo(3);
        assertThat(waits).containsExactly(Duration.ofMillis(100), Duration.ofMillis(200));
    }
    @Test
    void theLastFailureIsThrownAfterTheConfiguredMaximumOfAttempts() {
        int[] calls = {0};
        assertThatThrownBy(() -> backoff(4).call(() -> {
            calls[0]++;
            throw new Connector.ConnectionFailure("unreachable");
        })).isInstanceOf(Connector.ConnectionFailure.class);
        assertThat(calls[0]).isEqualTo(4);
        assertThat(waits).hasSize(3);
    }
    @Test
    void anotherExceptionIsNotRetried() {
        int[] calls = {0};
        assertThatThrownBy(() -> backoff(4).call(() -> {
            calls[0]++;
            throw new IllegalStateException("not a connection failure");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(calls[0]).isEqualTo(1);
    }
    @Test
    void anInvalidConfigurationIsRefused() {
        assertThatThrownBy(() -> new Backoff(Duration.ZERO, Duration.ofSeconds(1), 3, waits::add)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(Duration.ofSeconds(2), Duration.ofSeconds(1), 3, waits::add)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Backoff(Duration.ofSeconds(1), Duration.ofSeconds(1), 0, waits::add)).isInstanceOf(IllegalArgumentException.class);
    }
}
