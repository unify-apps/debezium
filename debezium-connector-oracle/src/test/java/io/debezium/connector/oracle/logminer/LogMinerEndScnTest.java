/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.fest.assertions.Assertions.assertThat;

import org.junit.Test;
import org.mockito.Mockito;

import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.util.TestHelper;

public class LogMinerEndScnTest {

    private static final int MAX = 400_000;

    @Test
    public void pinnedStartAdvancesTheEndByOneMaxBatchPerPassAndStopsAtTheCurrentScn() throws Exception {
        final OracleConnectorConfig config = new OracleConnectorConfig(TestHelper.defaultConfig()
                .with(OracleConnectorConfig.LOG_MINING_BATCH_SIZE_MAX, MAX).build());
        final OracleConnection connection = Mockito.mock(OracleConnection.class);
        Mockito.when(connection.getCurrentScn()).thenReturn(Scn.valueOf(2_000_000L));
        final OracleStreamingChangeEventSourceMetrics metrics = Mockito.mock(OracleStreamingChangeEventSourceMetrics.class);
        Mockito.when(metrics.getBatchSize()).thenReturn(MAX);
        final LogMinerStreamingChangeEventSource source = new LogMinerStreamingChangeEventSource(
                config, connection, null, null, null, null, TestHelper.defaultConfig().build(), metrics);

        final Scn pinnedStart = Scn.valueOf(1_000L);
        Scn prevEnd = source.calculateEndScn(connection, pinnedStart, null);
        assertThat(prevEnd).isEqualTo(Scn.valueOf(401_000L));
        for (long expected : new long[]{ 801_000L, 1_201_000L, 1_601_000L, 2_000_000L, 2_000_000L }) {
            final Scn end = source.calculateEndScn(connection, pinnedStart, prevEnd);
            assertThat(end).isEqualTo(Scn.valueOf(expected));
            prevEnd = end;
        }
    }
}
