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

import org.apache.kafka.streams.kstream.Predicate;
import org.apache.kafka.streams.kstream.ValueMapper;

import java.io.Serializable;

/**
 * Kafka Streams DSL wirings for the {@code stateless} streaming tier of
 * the generated {@code org.mobilitydb.meos.MeosOps*} facades.
 *
 * <p>Kafka Streams' DSL is lambda-driven — {@code KStream.mapValues}
 * and {@code KStream.filter} accept {@link ValueMapper} and
 * {@link Predicate} interfaces directly. This class supplies tiny
 * helper factories that wrap a generated MeosOps method (or any
 * stateless function over a MEOS value) into the DSL-typed shape,
 * with serializability + the shared {@link org.mobilitydb.meos.MeosOpsRuntime#MEOS_AVAILABLE}
 * probe baked in.
 *
 * <p>Any generated method that answers from one record alone flows through
 * these helpers with no registration per method.
 *
 * <p><b>Typical usage</b> — scalar-predicate filter using the generated
 * {@code MeosOpsFreeCore.overlaps_tbox_tbox}:
 *
 * <pre>{@code
 * KStream<String, TboxPair> in = ...;
 * KStream<String, TboxPair> overlapping = in.filter(
 *     MeosStatelessOps.predicate(
 *         (key, pair) -> MeosOpsFreeCore.overlaps_tbox_tbox(pair.a, pair.b)));
 * }</pre>
 *
 * <p>Or per-record transform:
 *
 * <pre>{@code
 * KStream<String, String> hexOut = in.mapValues(
 *     MeosStatelessOps.mapper(
 *         tbox -> MeosOpsTBox.tbox_as_hexwkb(tbox, (byte) 4)));
 * }</pre>
 *
 * <p>Both helpers throw {@link UnsupportedOperationException} when
 * libmeos is unavailable (the underlying generated MeosOps methods do;
 * these helpers preserve the exception shape).
 */
public final class MeosStatelessOps {

    /** Serializable boolean-returning per-record MEOS predicate. */
    @FunctionalInterface
    public interface MeosPredicate<K, V> extends Predicate<K, V>, Serializable {
        @Override boolean test(K key, V value);
    }

    /** Serializable int-returning per-record MEOS predicate (0/1 flag). */
    @FunctionalInterface
    public interface MeosIntPredicate<K, V> extends Serializable {
        int test(K key, V value);
    }

    /** Serializable per-record MEOS value-mapper. */
    @FunctionalInterface
    public interface MeosMapper<V, R> extends ValueMapper<V, R>, Serializable {
        @Override R apply(V value);
    }

    private MeosStatelessOps() { /* utility */ }

    /**
     * Wrap a serializable {@code (K, V) -> boolean} as a Kafka-Streams
     * {@link Predicate}. Use with {@link org.apache.kafka.streams.kstream.KStream#filter}.
     */
    public static <K, V> Predicate<K, V> predicate(MeosPredicate<K, V> p) {
        // A null value answers null, which a filter drops
        return (k, v) -> v != null && p.test(k, v);
    }

    /**
     * Adapt an {@code int}-returning generated MEOS predicate (treating
     * non-zero as {@code true}) into a Kafka-Streams {@link Predicate}.
     */
    public static <K, V> Predicate<K, V> intPredicate(MeosIntPredicate<K, V> p) {
        return (k, v) -> v != null && p.test(k, v) != 0;
    }

    /**
     * Wrap a serializable {@code V -> R} as a Kafka-Streams
     * {@link ValueMapper}. Use with {@link org.apache.kafka.streams.kstream.KStream#mapValues}.
     */
    public static <V, R> ValueMapper<V, R> mapper(MeosMapper<V, R> m) {
        // A null argument answers null
        return v -> v == null ? null : m.apply(v);
    }
}
