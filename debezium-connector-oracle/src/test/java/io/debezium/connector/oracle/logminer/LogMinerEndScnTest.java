/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.fest.assertions.Assertions.assertThat;

import java.time.OffsetDateTime;
import java.util.Optional;

import org.junit.Test;
import org.mockito.Mockito;

import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.util.TestHelper;

public class LogMinerEndScnTest {

    private static final int MAX = 400_000;
    private static final int QUERY_TIMEOUT_MS = 1_200_000;
    private static final Scn PINNED_START = Scn.valueOf(1_000L);

    private final OracleConnection connection = Mockito.mock(OracleConnection.class);
    private final OracleStreamingChangeEventSourceMetrics metrics = Mockito.mock(OracleStreamingChangeEventSourceMetrics.class);

    @Test
    public void pinnedStartDoublesTheSpanWhileTheLastPassWasQuick() throws Exception {
        assertEnds(10_000_000L, QUERY_TIMEOUT_MS, 0L, 401_000L, 801_000L, 1_601_000L, 3_201_000L, 6_401_000L, 10_000_000L, 10_000_000L);
    }

    @Test
    public void pinnedStartStepsOneMaxBatchOnceTheLastPassTookHalfTheTimeout() throws Exception {
        assertEnds(2_000_000L, QUERY_TIMEOUT_MS, QUERY_TIMEOUT_MS / 2, 401_000L, 801_000L, 1_201_000L, 1_601_000L, 2_000_000L);
    }

    @Test
    public void pinnedStartDoublesWhenTheQueryTimeoutIsDisabled() throws Exception {
        assertEnds(2_000_000L, 0, QUERY_TIMEOUT_MS, 401_000L, 801_000L, 1_601_000L, 2_000_000L);
    }

    @Test
    public void failedStartsRetryTheSameEndScn() throws Exception {
        final LogMinerStreamingChangeEventSource source = source(10_000_000L, QUERY_TIMEOUT_MS, 0L);
        Scn end = source.calculateEndScn(connection, PINNED_START, null, 1);
        assertThat(end).isEqualTo(Scn.valueOf(401_000L));
        end = source.calculateEndScn(connection, PINNED_START, end, 1);
        assertThat(end).isEqualTo(Scn.valueOf(801_000L));
        for (int failedAttempt = 2; failedAttempt <= 3; failedAttempt++) {
            end = source.calculateEndScn(connection, PINNED_START, end, failedAttempt);
            assertThat(end).isEqualTo(Scn.valueOf(801_000L));
        }
        assertThat(source.calculateEndScn(connection, PINNED_START, end, 1)).isEqualTo(Scn.valueOf(1_601_000L));
    }

    @Test
    public void pinnedStartJumpsAnScnGap() throws Exception {
        final OffsetDateTime now = OffsetDateTime.now();
        Mockito.when(connection.getScnToTimestamp(Mockito.any())).thenReturn(Optional.of(now));
        assertEnds(1_000_000_000L, QUERY_TIMEOUT_MS, 0L, 401_000L, 1_000_000_000L);
    }

    private void assertEnds(long currentScn, int queryTimeoutMs, long lastPassMs, long... expectedEnds) throws Exception {
        final LogMinerStreamingChangeEventSource source = source(currentScn, queryTimeoutMs, lastPassMs);
        Scn prevEnd = null;
        for (long expected : expectedEnds) {
            final Scn end = source.calculateEndScn(connection, PINNED_START, prevEnd);
            assertThat(end).isEqualTo(Scn.valueOf(expected));
            prevEnd = end;
        }
    }

    private LogMinerStreamingChangeEventSource source(long currentScn, int queryTimeoutMs, long lastPassMs) throws Exception {
        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig()
                .with(OracleConnectorConfig.LOG_MINING_BATCH_SIZE_MAX, MAX)
                .with(OracleConnectorConfig.LOG_MINING_QUERY_TIMEOUT_MS, queryTimeoutMs).build());
        Mockito.when(connection.getCurrentScn()).thenReturn(Scn.valueOf(currentScn));
        Mockito.when(metrics.getBatchSize()).thenReturn(MAX);
        Mockito.when(metrics.getLastDurationOfFetchQueryInMilliseconds()).thenReturn(0L);
        Mockito.when(metrics.getLastBatchProcessingTimeInMilliseconds()).thenReturn(lastPassMs);
        return new LogMinerStreamingChangeEventSource(
                config, connection, null, null, null, null, TestHelper.defaultConfig().build(), metrics);
    }
}
