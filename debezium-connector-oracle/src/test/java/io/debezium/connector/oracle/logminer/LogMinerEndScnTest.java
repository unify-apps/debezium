/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.oracle.logminer;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.Test;

import io.debezium.connector.oracle.Scn;

public class LogMinerEndScnTest {

    @Test
    public void pinnedStartAdvancesByAtMostOneMaxBatchPerPass() {
        Scn prevEnd = Scn.valueOf(1_400_000L);
        final Scn current = Scn.valueOf(10_000_000L);
        for (int pass = 0; pass < 5; pass++) {
            final Scn end = LogMinerStreamingChangeEventSource.endScnPastPreviousEnd(prevEnd, current, 400_000);
            assertThat(end).isEqualTo(prevEnd.add(Scn.valueOf(400_000L)));
            assertThat(end.compareTo(prevEnd)).isGreaterThan(0);
            prevEnd = end;
        }
    }

    @Test
    public void endNeverPassesTheCurrentScn() {
        final Scn current = Scn.valueOf(1_500_000L);
        assertThat(LogMinerStreamingChangeEventSource.endScnPastPreviousEnd(Scn.valueOf(1_400_000L), current, 400_000)).isEqualTo(current);
        assertThat(LogMinerStreamingChangeEventSource.endScnPastPreviousEnd(current, current, 400_000)).isEqualTo(current);
    }
}
