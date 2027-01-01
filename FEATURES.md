# Feature reference

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Data model

Each table declares one or more immutable primary-key columns. Keys use the order in `primaryKey`, including compound keys. Non-key columns are required by default. Declare `nullable: true` or a typed `default` to fill an omitted value on insert.

| Column type | JavaScript value | Details |
| --- | --- | --- |
| `int8`, `int16`, `int32` | `number` | Signed integer at the named width |
| `int64`, `unixtime_micros` | `bigint` | Signed 64-bit value, accepts safe integer input |
| `date` | `number` | Days from 1970-01-01, years 0001 through 9999 |
| `decimal` | `bigint` | Unscaled value, `precision` 1 through 38, `scale` 0 through precision |
| `bool` | `boolean` | True or false |
| `float`, `double` | `number` | Finite IEEE 754 values at 32 or 64 bits |
| `string`, `varchar` | `string` | UTF-8, `varchar` also specifies a code point `length` |
| `binary` | `Uint8Array` | Returned as a copy |

Primary keys accept integer, date, timestamp, decimal, string, varchar and binary columns. Strings and binary cells hold up to 65,536 bytes. An encoded key fits in 16,384 bytes. A table supports up to 1,024 columns. A decimal with scale two represents 12.34 as `1234n`.

## Operations

| Area | Supported surface |
| --- | --- |
| Catalog | Create, list and open named tables, inspect schemas, placement and leader state |
| Distribution | Range splits, seeded hash dimensions, per-table replication factor, separate Raft groups |
| Mutations | Insert, update, upsert, delete, atomic same-tablet batch, grouped multi-tablet results |
| Scans | Projection, full-key bounds, primary-key ordering, limits, streaming, snapshot reads |
| Filters | `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `isNull`, `isNotNull` |
| Storage | Column pages, sparse deltas, null bitmaps, string dictionaries, checksummed WAL and checkpoints |
| Replication | Pre-vote, elections, current-term commits, quorum-confirmed reads, log repair, checkpoint transfer |
| History | Serializable table snapshot tokens, tombstones, reinsertion, explicit retention floors |

All ordinary comparisons apply to present, non-null cells. Use `isNull` or `isNotNull` to test nullability. An `in` predicate uses `values`. Other comparisons use `value`.

## Compatibility and verification

The implementation follows the data model in [Apache Kudu schema design](https://kudu.apache.org/docs/schema_design.html) and the storage concepts in [Kudu's design paper](https://kudu.apache.org/kudu.pdf). Replication follows [Raft](https://raft.github.io/raft.pdf). The TypeScript library supplies its own HTTP client, journal, column pages, and vector snapshots. Its atomic `write` and grouped `writeMany` semantics are described in the [guide](GUIDE.md#write-and-retry). Apache Kudu clients use their [native transaction semantics](https://kudu.apache.org/docs/transaction_semantics.html).

`npm run test:reference` compares key bytes and bucket assignments with the Apache Kudu 1.18.3 Java client. The fixture covers signed integers, UTF-8, embedded zeros, binary suffixes, empty components and two hash dimensions. It uses JDK 17 or later and curl to load checksum-verified reference jars from Maven Central into a temporary directory. Set `KUDU_REFERENCE_DIR` to an existing directory containing `kudu-client-1.18.3.jar` and `slf4j-api-1.7.36.jar` for an offline run.

The default suite also checks generated histories against a row model, forces leader failures in separate processes, partitions five voters, interrupts a checkpoint, and reopens durable tables after process termination.
