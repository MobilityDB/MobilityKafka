# MobilityKafka generation — the canonical per-binding generator policy

This document is the contract for how MobilityKafka is generated, under the ecosystem-wide
per-binding generator policy.

## The policy (ecosystem-wide)

Every MobilityDB language/surface binding is a **pure projection of the MEOS-API catalog**,
and the JVM bindings **share one generator**. The single source of truth is the **MEOS C
API** (via the MEOS-API catalog `meos-idl.json`, generated from the MEOS headers). A binding
is an independent, plug-and-play module that owns its generation.

Each binding repo satisfies the same invariants: the shared generator; catalog/jar input
derived in CI from upstream MobilityDB master; thin language projection; no committed native
binaries; no committed generated sources.

## MobilityKafka scope: generated MEOS facades over the JMEOS surface

MobilityKafka is a **consumer** binding: it binds the **JMEOS jar** (the JVM FFI projection
of the catalog), not MEOS-API directly. Its generator is the shared
**`tools/codegen_jvm.py --engine kafka`**, the single generator vendored identically by every
JVM binding (MobilitySpark, MobilityFlink, MobilityKafka); the `flink` and `kafka` engines
emit the `org.mobilitydb.meos.MeosOps*` 1:1 forwarder facades the Kafka Streams app consumes.
The facades are a *consumer* projection — they live here, not in JMEOS, so the JMEOS FFI line
and the facade line do not diverge.

## Full surface, grouped by the catalog object model

`codegen_jvm.py --engine kafka` emits a facade for **every** function on the bundled JMEOS
`functions.GeneratedFunctions` surface, grouped by the MEOS-API catalog object model: one
`MeosOps<Class>` per object-model class plus one `MeosOpsFree<Header>` per source header for
the free functions, with a shared `MeosOpsRuntime` that probes libmeos once per JVM. Each
forwarder carries a runtime guard: functions whose catalog return type is sequence-typed
(build a whole `TSequence`/`SeqSet`, inherently non-streamable) throw
`UnsupportedOperationException`; all others forward to `GeneratedFunctions` behind the
`MEOS_AVAILABLE` probe. The class/role/header are read straight from the catalog's
`objectModel`, and the sequence check from `returnType.canonical` — no separate classifier.

The `MeosOps*` facades are emitted at build time and are **not committed**: Maven
`generate-sources` runs `tools/codegen_jvm.py --engine kafka` into `target/generated-facades`,
and `build-helper` adds it as a source root. No hand-written class sits under
`org.mobilitydb.meos`; the hand-written part of the binding is the Kafka Streams operators of
`org.mobilitydb.kafka.meos.wirings` (`MeosBoundedStateProcessor`, `MeosCrossStreamJoiner`,
`MeosStatelessOps`, `MeosWindowedAggregator`), which read whether libmeos loaded from the generated
`org.mobilitydb.meos.MeosOpsRuntime.MEOS_AVAILABLE`, and `org.mobilitydb.kafka.meos.MobilityKafkaVersion`.

## The build chain — no committed binaries

The chain is reproduced from source, so the repository carries no jar or `libmeos.so`:

```
MobilityDB @ master
  → provision-meos (MEOS-API/run.py + cmake -DMEOS=ON -DALL) → meos-idl.json + libmeos.so
  → JMEOS main  (mvn install)                                → JMEOS.jar → org.jmeos:meos:1.0
  → tools/codegen_jvm.py --engine kafka  (full jar surface)  → org.mobilitydb.meos.MeosOps* facades
  → binding  (mvn test)
```

CI derives the catalog + all-families `libmeos.so` from upstream MobilityDB master through the
shared `provision-meos` action, stages the catalog to `tools/meos-idl.json`, and builds the
JMEOS jar from JMEOS `main` against that libmeos, installing it as `org.jmeos:meos:1.0` — the
same jar coordinates and build steps MobilitySpark and MobilityFlink use. Tracking master (not a
pinned commit) keeps the source, the catalog, the jar and the libmeos the tests load all moving
together, so the generated facades can never drift from the surface they run against.

## The rule

The rule every binding follows is stated in MobilityDB's
[generation plan](https://github.com/MobilityDB/MobilityDB/blob/master/doc/contributing/generation/BINDINGS.md).
MobilityKafka follows it as a stream engine over the JMEOS jar:

1. **Every catalog function of an enabled family is bound.** The `MeosOps*` facades carry every
   portable name of the functions they forward but those JMEOS's `tools/facade-portable-gaps.txt`
   lists; CI stages the ledger beside the generator and the pom passes it as `--gaps`, so a name the
   facades drop and the ledger does not list fails the build, and so does an entry they carry again.
2. **Two layers.** The JMEOS jar is the low-level layer; the facades leave out the functions of the
   `meos_internal` group.
3. **A function is declared from its catalog signature.** In the JMEOS jar, which binds every function
   through JNR by its symbol; this repository reads no header.
4. **The catalog of the MEOS the binding builds against.** CI derives the catalog and libmeos from one
   MobilityDB commit and builds the JMEOS jar against them.
5. **The object layer from the object model.** The facades are grouped by the catalog's object model,
   one `MeosOps<Class>` per class of it and one `MeosOpsFree<Header>` per header for the free
   functions.

## Refreshing against upstream MEOS

`tools/refresh-from-master.sh` runs the whole chain — deriving libmeos and the catalog from
MobilityDB master, building the JMEOS jar, and regenerating the `MeosOps*` facades — in one
command, on Ubuntu with a JDK, Maven, CMake and the MEOS build dependencies installed:

```bash
tools/refresh-from-master.sh
```

It runs the shared `MobilityDB/MEOS-API` `refresh-jvm-chain.sh` over this repo (cloning MEOS-API
master the first time), which forwards to `refresh-binding.sh`; that stages `tools/codegen_jvm.py`
and its ledger from the JMEOS checkout. All of that script's options pass through:

```bash
tools/refresh-from-master.sh --mdb ~/src/MobilityDB   # refresh against a local MobilityDB branch
```

This repo's last leg is `tools/refresh.conf`: the repo-root Maven module, the `org.jmeos:meos:1.0`
jar coordinates, and the `mvn … clean test` command. `generate-sources` runs `tools/codegen_jvm.py
--engine kafka` over the staged `tools/meos-idl.json` and the installed jar, so the `MeosOps*`
facades are regenerated by the build itself; `meos.lib.dir` is where the tests find `libmeos.so`.

The chain's per-leg commands, which `refresh-binding.sh` composes, are in `MEOS-API/GENERATION.md`
(`provision-meos.sh`) and JMEOS's `codegen/GENERATION.md` (`regen-from-catalog.sh`).
