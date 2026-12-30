
MobilityKafka
===============

An open-source geospatial trajectory data streaming platform based on Apache [Kafka](https://kafka.apache.org/).

<img src="doc/images/mobilitydb-logo.svg" width="200" alt="MobilityDB Logo" />

MobilityKafka explores the advantages of [MobilityDB](https://github.com/MobilityDB/MobilityDB) datatypes and functions in the Kafka environment, using the [JMEOS](https://github.com/MobilityDB/JMEOS) library as middleware.

The MobilityDB project is developed by the Computer & Decision Engineering Department of the [Université libre de Bruxelles](https://www.ulb.be/) (ULB) under the direction of [Prof. Esteban Zimányi](http://cs.ulb.ac.be/members/esteban/). ULB is an OGC Associate Member and member of the OGC Moving Feature Standard Working Group ([MF-SWG](https://www.ogc.org/projects/groups/movfeatswg)).

<img src="doc/images/OGC_Associate_Member_3DR.png" width="100" alt="OGC Associate Member Logo" />

More information about MobilityDB, including publications, presentations, etc., can be found in the MobilityDB [website](https://mobilitydb.com).


# BerlinMOD-9 × 3 streaming forms — the parity matrix on Kafka Streams

The streaming-side parity matrix runs all nine BerlinMOD reference queries (Q1..Q9) in three streaming forms each on this runtime: **continuous** (always-on, per-event emission), **windowed** (tumbling 10-second aggregation), and **snapshot** (5-second tick — the parity-oracle form whose output at watermark T equals the batch BerlinMOD-Q result on data up to T).

| Q | Topic | Continuous | Windowed | Snapshot |
|---|---|---|---|---|
| Q1 | "which vehicles have appeared in the stream?" | ✓ | ✓ | ✓ |
| Q2 | "where is vehicle X at time T?" | ✓ | ✓ | ✓ |
| Q3 | "vehicles within d of P at time T?" | ✓ | ✓ | ✓ |
| Q4 | "vehicles entered region R, and when?" | ✓ | ✓ | ✓ |
| Q5 | "pairs of vehicles meeting near P" | ✓ | ✓ | ✓ |
| Q6 | "cumulative distance per vehicle" | ✓ | ✓ | ✓ |
| Q7 | "first passage of vehicles through POIs" | ✓ | ✓ | ✓ |
| Q8 | "vehicles close to a road segment" | ✓ | ✓ | ✓ |
| Q9 | "distance between vehicles X and Y at time T" | ✓ | ✓ | ✓ |

**27 / 27 cells** = the full MobilityKafka parity-matrix row. Each cell has a dedicated `Q<N>{Continuous,Windowed,Snapshot}Processor` class in [`benchmark/src/main/java/berlinmod/`](benchmark/src/main/java/berlinmod/). [`BerlinMODFullMatrixTest`](benchmark/src/test/java/berlinmod/BerlinMODFullMatrixTest.java) runs the 27 cells over a slice of the BerlinMOD corpus on the Kafka Streams `TopologyTestDriver`, which needs no broker, and checks the number of rows each one answers.

The streaming snapshot form converges to the batch BerlinMOD result on the same scale-factor corpus, anchored against the cross-platform outputs in [MobilityDB-BerlinMOD](https://github.com/MobilityDB/MobilityDB-BerlinMOD).

The spatial predicates and the distances are those of MEOS, which [`MEOSBridge`](benchmark/src/main/java/berlinmod/MEOSBridge.java) calls through JMEOS: `edwithin_tgeo_geo` for a distance to a point or a road segment, `eintersects_tgeo_geo` for a region, and `geo_distance`, in metres on the WGS84 spheroid.

## Module structure

The Maven project (Java 21, Kafka Streams 3.6.0) has two modules:

- `binding` generates the `MeosOps*` facades from the MEOS catalog and holds the [wirings](binding/src/main/java/org/mobilitydb/kafka/meos/wirings/README.md), the operators of Kafka Streams that call them.
- `benchmark` holds the 27 cells, `BerlinMODTopology`, which reads the topic `berlinmod` and writes one topic per cell, and the two harnesses of [benchmark.md](benchmark/docs/benchmark.md), which states how to run them and their figures.

## Build and run

The build needs Java 21, Maven, CMake, Python and, on Ubuntu, the [build dependencies of MEOS](https://github.com/MobilityDB/MobilityDB). The repository holds neither the JMEOS jar nor `libmeos.so`: the first step below derives both from MobilityDB master. From the root of the repository:

```bash
# Derive the MEOS catalog and library from MobilityDB master, build and install the JMEOS jar,
# then build and test the two modules
tools/refresh-from-master.sh
# Build and test the two modules again with that library
mvn clean package -Dmeos.lib.dir="$PWD/.meos-chain/prefix/lib"
```

[GENERATION.md](GENERATION.md) states each step of the chain.

## Sibling parity work in the ecosystem

- [MobilityFlink](https://github.com/MobilityDB/MobilityFlink) — the same 27 cells on Flink
- [MobilityDB-BerlinMOD#29](https://github.com/MobilityDB/MobilityDB-BerlinMOD/pull/29) — the batch BerlinMOD-9 cross-platform timings (the snapshot form's gold-answer source)
- [MobilityDB/.github#10](https://github.com/MobilityDB/.github/pull/10) — the ecosystem-profile description of the stream-layers tier

