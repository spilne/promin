---
title: DataFrame
description: "Lazy, composable DataFrame with pluggable executors. Build query plans with a fluent API and expression builder."
---

<!-- @embed packages/data/src/lib/dataframe/README.md -->

# DataFrame

Lazy, composable DataFrame with pluggable executors. Build query plans with a fluent API and expression builder, then execute on Array (in-memory) or DuckDB (analytical).

## Main Idea

Operations are lazy — they build a logical plan. Terminal methods (`.collect()`, `.count()`) execute the plan through a `DataFrameExecutor`. The default `ArrayExecutor` runs everything in JS. The `DuckDBExecutor` (in `@promin/duckdb`) compiles plans to SQL with predicate/projection pushdown.

In `groupBy().agg()`, `count` and `avg` ignore null and missing values.
With no matching values, `sum` and `count` return zero and `avg` returns
`null`. An empty input produces one aggregate row without grouping keys
and no rows when you group by a column.

For in-memory arrays, a single-source plan with a JavaScript callback
runs in JavaScript so the callback can tell a missing property from an
explicit `null`. Use column expressions to keep analytical plans in SQL
when using DuckDB.

## Examples

### Filter, group, aggregate

```typescript
import { DataFrame, col, lit } from "@promin/data";

const result = await DataFrame.fromArray(sales)
  .filter(col("amount").gt(lit(100)))
  .groupBy("region")
  .agg({ amount: "sum" })
  .sort("amount", "desc")
  .limit(10)
  .collect();
```

### Conditional columns

```typescript
import { DataFrame, col, when } from "@promin/data";

const df = DataFrame.fromArray(users)
  .withColumn(
    "tier",
    when(col("score").gt(90), "gold").when(col("score").gt(70), "silver").otherwise("bronze"),
  )
  .select("name", "tier");
```

### Joins

```typescript
const result = await orders
  .join(customers, { on: "customerId", type: "left" })
  .select("orderId", "customerName", "amount")
  .collect();
```

For `left`, `right`, and `full` joins, columns from a side that may be absent
are optional and nullable in the result type. Check those values before use.
`semi` and `anti` joins return only the left-side columns.

### Window functions

```typescript
import { DataFrame } from "@promin/data";

const ranked = await DataFrame.fromArray(scores)
  .withWindowColumn("rank", {
    partitionBy: "category",
    orderBy: "score",
    fn: "dense_rank",
  })
  .collect();
```

### File sources

```typescript
import { DataFrame, ParquetFile } from "@promin/data";
import { DuckDBExecutor } from "@promin/duckdb";

const source = DataFrame.fromFile(ParquetFile("data.parquet"));
const sample = await source.head(10);

const executor = new DuckDBExecutor();
try {
  const nativeSample = await source.withExecutor(executor).head(10);
} finally {
  await executor.close();
}
```

### Data profiling

```typescript
const report = await df.profile();
// Per-column: type, nulls, unique, min/max, mean/std, top values
// Cross-column: correlations, warnings (high nulls, low cardinality, etc.)
```

## Streaming

Convert between DataFrame and perfect `Stream` (`@spilne/perfect-core`) for memory-efficient processing of large datasets.

### DataFrame.stream()

Converts a DataFrame to a perfect `Stream` that yields rows in fixed-size chunks. For streamable plans (filter, map, select, withColumn), each chunk is executed only when the consumer pulls for it, so rows are processed with constant memory. For materializing plans (sort, groupBy, join), falls back to full execution.

Streams are single-use and lazy: every `stream()` call builds a fresh one, and nothing executes until it is run (`.run()`, `.toAsyncIterable()`).

```typescript
// Stream rows in chunks of 1,000
await df
  .stream({ chunkSize: 1000 })
  .map((row) => transform(row))
  .filter((row) => row.score > 0.5)
  .tap((row) => console.log(row))
  .drain()
  .run();

// Or consume with for-await
for await (const row of df.stream({ chunkSize: 1000 }).toAsyncIterable()) {
  handle(row);
}
```

The default chunk size is 10,000 rows. Smaller chunks reduce peak memory; larger chunks improve throughput.

```typescript
import { DataFrame, CsvFile, col, lit } from "@promin/data";

// Process a large dataset without loading everything into memory
await DataFrame.fromFile<{ type: string; userId: string; timestamp: string }>(CsvFile("events.csv"))
  .filter(col("type").eq(lit("click")))
  .select("userId", "timestamp")
  .stream({ chunkSize: 5000 })
  .map((row) => enrich(row))
  .drain()
  .run();
```

### DataFrame.fromStream()

Creates a DataFrame by running a perfect `Stream` to completion. This materializes the entire stream into memory. A typed stream failure rejects the returned promise.

```typescript
import { DataFrame } from "@promin/data";

const df = await DataFrame.fromStream(
  scheduler
    .subscribe()
    .map((tick) => ({ scheduleId: tick.scheduleId, firedAt: tick.firedAt }))
    .take(10_000),
);

const firesPerSchedule = await df.groupBy("scheduleId").agg({ firedAt: "count" }).collect();
```

## Operations

- **Filter/Select**: filter, select, distinct, limit, sample, head, tail
- **Transform**: withColumn, rename, cast, explode, pivot, unpivot, drop
- **Aggregate**: groupBy + agg (sum, avg, min, max, count, first, last, collect)
- **Window**: rank, dense_rank, row_number, lead, lag, ntile, running_total, sum, avg, min, max, first, last
- **Join**: inner, left, right, full, semi, anti
- **Set ops**: union, concat, intersection, difference
- **Statistics**: median, std, variance, quantile, correlation, covariance
- **Rolling/Cumulative**: rolling aggregates, cumulative sum/min/max/product

## Executors

| Executor         | Best For                         | Notes                                              |
| ---------------- | -------------------------------- | -------------------------------------------------- |
| `ArrayExecutor`  | Small data (&lt;100K rows), testing | Default, zero dependencies                         |
| `DuckDBExecutor` | Analytics, large files, SQL      | In `@promin/duckdb`, predicate/projection pushdown |
| `AutoExecutor`   | Mixed workloads                  | Routes to Array or DuckDB based on plan analysis   |

## Use Cases

- **ETL transforms** — clean, filter, join datasets before loading
- **Analytics dashboards** — aggregate metrics with groupBy + window functions
- **Data validation** — profile data quality, detect anomalies
- **Report generation** — pivot, aggregate, and export results
- **File processing** — read CSV/Parquet/JSON, transform, write back

<!-- @end -->
