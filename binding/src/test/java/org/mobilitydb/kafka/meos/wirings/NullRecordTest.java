/*****************************************************************************
 *
 * This MobilityDB code is provided under The PostgreSQL License.
 * Copyright (c) 2020-2026, Université libre de Bruxelles and MobilityDB
 * contributors
 *
 * Permission to use, copy, modify, and distribute this software and its
 * documentation for any purpose, without fee, and without a written
 * agreement is hereby granted, provided that the above copyright notice and
 * this paragraph and the following two paragraphs appear in all copies.
 *
 * IN NO EVENT SHALL UNIVERSITE LIBRE DE BRUXELLES BE LIABLE TO ANY PARTY FOR
 * DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING
 * LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION,
 * EVEN IF UNIVERSITE LIBRE DE BRUXELLES HAS BEEN ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 * UNIVERSITE LIBRE DE BRUXELLES SPECIFICALLY DISCLAIMS ANY WARRANTIES,
 * INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
 * AND FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED HEREUNDER IS ON
 * AN "AS IS" BASIS, AND UNIVERSITE LIBRE DE BRUXELLES HAS NO OBLIGATIONS TO
 * PROVIDE MAINTENANCE, SUPPORT, UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
 *
 *****************************************************************************/

package org.mobilitydb.kafka.meos.wirings;

import functions.GeneratedFunctions;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.function.BiConsumer;
import jnr.ffi.Pointer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;
import org.mobilitydb.meos.MeosOpsRuntime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A record without a value in each wiring, by the rule of MobilityDB for a NULL value: a row is
 * skipped and an argument answers null. No lambda below tests its value, so one that received a
 * null would fail. The topologies run in a TopologyTestDriver as the one of
 * {@link org.mobilitydb.kafka.meos.wirings.demo.MeosWiringsDemoTopology#buildTopology} does.
 */
class NullRecordTest {

    private static final String STORE = "union";

    /** The values an operator writes for the records of one key, run as #buildTopology is. */
    private static List<String> written(BiConsumer<StreamsBuilder, KStream<Integer, String>> operator,
            String... values) {
        assertTrue(MeosOpsRuntime.MEOS_AVAILABLE);
        StreamsBuilder builder = new StreamsBuilder();
        operator.accept(builder, builder.stream("in", Consumed.with(Serdes.Integer(), Serdes.String())));
        Properties config = new Properties();
        config.put("application.id", "null-record");
        config.put("bootstrap.servers", "none:9092");
        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), config)) {
            var in = driver.createInputTopic("in", new IntegerSerializer(), new StringSerializer());
            for (String value : values) {
                in.pipeInput(new TestRecord<>(1, value, Instant.EPOCH));
            }
            return driver.createOutputTopic("out", new IntegerDeserializer(), new StringDeserializer())
                .readValuesToList();
        }
    }

    /** Ends a topology in the topic #written reads, as the sink of #buildTopology does. */
    private static void write(KStream<Integer, String> stream) {
        stream.to("out", Produced.with(Serdes.Integer(), Serdes.String()));
    }

    /** The union of the sets of integers, as the running union of boxes of #buildTopology. */
    private static Pointer union(Pointer prior, String value) {
        Pointer set = GeneratedFunctions.intset_in(value.trim());
        return prior == null ? set : GeneratedFunctions.union_set_set(prior, set);
    }

    @Test
    void theFoldSkipsARecordWithoutAValue() {
        assertEquals(List.of("{1}", "{1, 2}"), written((builder, in) -> {
            builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.inMemoryKeyValueStore(STORE), Serdes.Integer(), Serdes.ByteArray()));
            write(in.process(() -> new MeosBoundedStateProcessor<Integer, String, Integer, String>(STORE,
                set -> GeneratedFunctions.set_out(set, 0).getBytes(StandardCharsets.UTF_8),
                bytes -> GeneratedFunctions.intset_in(new String(bytes, StandardCharsets.UTF_8)),
                (prior, record) -> {
                    Pointer set = union(prior, record.value());
                    return new MeosBoundedStateProcessor.MeosStep<>(set,
                        record.withValue(GeneratedFunctions.set_out(set, 0)));
                }), STORE));
        }, null, "{1}", null, "{2}", null));
    }

    @Test
    void theWindowKeepsItsAggregateForARecordWithoutAValue() {
        // Kafka Streams writes the aggregate of the window again after each record
        assertEquals(List.of("", "{1}", "{1}", "{1, 2}", "{1, 2}"), written((builder, in) -> write(
            in.groupByKey(Grouped.with(Serdes.Integer(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(30)))
                .aggregate(MeosWindowedAggregator.initializer(() -> ""),
                    MeosWindowedAggregator.<Integer, String, String>aggregator((key, value, union) ->
                        GeneratedFunctions.set_out(
                            union(union.isEmpty() ? null : GeneratedFunctions.intset_in(union), value), 0)),
                    Materialized.with(Serdes.Integer(), Serdes.String()))
                .toStream((window, union) -> window.key())),
            null, "{1}", null, "{2}", null));
    }

    @Test
    void theJoinWritesNothingForASideWithoutAValue() {
        assertEquals(List.of("{1}{1}"), written((builder, in) -> write(in.join(in,
            MeosCrossStreamJoiner.<String, String, String>joiner((l, r) -> l.trim() + r.trim()),
            JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofSeconds(1)),
            StreamJoined.with(Serdes.Integer(), Serdes.String(), Serdes.String()))),
            null, "{1}", null));
    }

    @Test
    void theMapAnswersNullForARecordWithoutAValue() {
        assertEquals(Arrays.asList(null, "{1, 2}"), written((builder, in) -> write(in.mapValues(
            MeosStatelessOps.<String, String>mapper(value ->
                GeneratedFunctions.set_out(GeneratedFunctions.intset_in(value.trim()), 0)))),
            null, "{2, 1}"));
    }

    @Test
    void theFilterDropsARecordWithoutAValue() {
        assertEquals(List.of("{1}"), written((builder, in) -> write(in.filter(
            MeosStatelessOps.<Integer, String>predicate((key, value) -> !value.isEmpty()))),
            null, "{1}"));
        assertEquals(List.of("{1}"), written((builder, in) -> write(in.filter(
            MeosStatelessOps.<Integer, String>intPredicate((key, value) -> value.length()))),
            null, "{1}"));
    }
}
