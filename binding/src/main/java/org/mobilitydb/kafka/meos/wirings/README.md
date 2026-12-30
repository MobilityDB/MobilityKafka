# Kafka Streams wirings for the generated MEOS facades

This package supplies thin, generic wrappers of the Kafka Streams DSL around
the `org.mobilitydb.meos.MeosOps*` facades, which the build generates from the
MEOS catalog. A wiring serves one **tier**, a way a call uses the stream: on
each record alone, with a state per key, over a window, or on a pair of
records.

The [wirings of MobilityFlink](https://github.com/MobilityDB/MobilityFlink/tree/main/binding/src/main/java/org/mobilitydb/flink/meos/wirings)
serve the same tiers. Those here are shaped by lambdas, as the Kafka Streams
DSL is, and those of Flink are classes.

| Tier | Wiring class(es) here |
|---|---|
| `stateless` | [`MeosStatelessOps`](MeosStatelessOps.java) — `predicate(...)` / `intPredicate(...)` / `mapper(...)` factories returning serializable `Predicate` / `ValueMapper` for `KStream.filter` / `.mapValues` |
| `bounded-state` | [`MeosBoundedStateProcessor`](MeosBoundedStateProcessor.java) — `Processor` with `KeyValueStore<K, byte[]>`; per-key MEOS-handle state crosses the operator boundary as `byte[]` (MEOS-WKB or MEOS-WKT) so Kafka Streams' changelog-replay / rebalance / state-rebuild paths work correctly |
| `windowed` | [`MeosWindowedAggregator`](MeosWindowedAggregator.java) — `initializer(...)` + `aggregator(...)` factories for `KStream.groupByKey().windowedBy(...).aggregate(...)`; pairs with `Materialized.with(...)` for the window state store |
| `cross-stream` | [`MeosCrossStreamJoiner`](MeosCrossStreamJoiner.java) — `joiner(...)` factory wrapping a serializable `ValueJoiner` for `KStream.join(other, ValueJoiner, JoinWindows)`; same-key pairing, time-bounded match window |
| `io-meta` | covered by `MeosStatelessOps.mapper(...)` (no state, no window) |
| `sequence-only` | none: a function that builds a whole sequence throws an `UnsupportedOperationException` in the facades |

Each wiring takes a lambda, so it serves every generated method of its tier
with no registration per method.

A record without a value follows the rule of MobilityDB for a NULL value, so no
lambda receives a null value. A row is skipped: `MeosBoundedStateProcessor` keeps
its state and forwards nothing, and `MeosWindowedAggregator` keeps the aggregate
of the window. An argument answers null: `mapper(...)` answers null and
`predicate(...)` and `intPredicate(...)` drop the record. A join of two streams
skips a record without a value in Kafka Streams itself.

## Why DSL-shaped (lambda-driven) wirings rather than class-shaped

Kafka Streams' DSL is lambda-first: `KStream.mapValues((k, v) -> …)`,
`KStream.filter((k, v) -> …)`, `KStream.groupByKey().aggregate(init, agg, …)`.
Most tiers can be wired with a single serializable lambda; only
`bounded-state` requires a full `Processor` class for state-store
binding. The wirings here reflect that asymmetry — small static-helper
factory classes for the lambda-shaped tiers, and a real
`Processor` class only for `bounded-state`.

Adopters who want a class-shaped wiring (matching the Flink layout
for cross-binding parity) can subclass any of these helpers; the
serializable functional interfaces (`MeosPredicate`, `MeosMapper`,
`MeosStepFn`, `MeosAggregator`, etc.) are public.

## How a generated MEOS call becomes a Kafka Streams operator

```java
// 1. Pick the generated method
boolean overlap = MeosOpsFreeCore.overlaps_tbox_tbox(boxA, boxB);

// 2. Wrap it with the wiring of its tier, here stateless
KStream<String, TboxPair> overlapping = stream.filter(
    MeosStatelessOps.predicate(
        (key, pair) -> MeosOpsFreeCore.overlaps_tbox_tbox(pair.a, pair.b)));
```

`MeosOpsRuntime`, generated with the facades, initialises MEOS once per
JVM and holds `MEOS_AVAILABLE`. Without libmeos, or with
`-Dmobilitykafka.meos.enabled=false`, every generated method throws an
`UnsupportedOperationException` that says so.

## End-to-end runnable demo

[`MeosWiringsDemoTopology`](../../../../../../../test/java/org/mobilitydb/kafka/meos/wirings/demo/MeosWiringsDemoTopology.java) is
a Kafka Streams topology that composes all four tier wirings in a
single pipeline:

1. **Source**: `vehicle-events` topic — `(regionId, tboxWKT)` records.
2. **Stateless filter** (`MeosStatelessOps.predicate`) — drop events for regions outside the interest set.
3. **Bounded-state processor** (`MeosBoundedStateProcessor`) — per-region running tbox union, state stored as MEOS-WKT bytes in a `KeyValueStore<Integer, byte[]>`.
4. **Windowed aggregator** (`MeosWindowedAggregator.aggregator`) — per-region 30s tumbling window, accumulator is the latest running-union WKT.
5. **Cross-stream joiner** (`MeosCrossStreamJoiner.joiner`) — join the windowed vehicle aggregates with a `region-queries` topic on shared `regionId`, ±1m time bound; emit on tbox overlap.
6. **Sink**: `overlap-output` topic.

Run it from the root of the repository, after the build, with the folder of
`libmeos.so` on the loader path:

```bash
LD_LIBRARY_PATH="$PWD/.meos-chain/prefix/lib" mvn -pl binding test-compile exec:java \
    -Dexec.classpathScope=test \
    -Dexec.mainClass=org.mobilitydb.kafka.meos.wirings.demo.MeosWiringsDemoTopology
```

The demo uses `TopologyTestDriver` (kafka-streams-test-utils) — no
Kafka broker required. The `main()` method always prints the topology
description; when `MEOS_AVAILABLE`, it also instantiates the
`TopologyTestDriver` to validate the topology end-to-end at startup.

## Coexistence with `berlinmod.MEOSBridge`

`berlinmod.MEOSBridge` is the hand-written bridge of the nine BerlinMOD
queries. The wirings here take any generated method.
