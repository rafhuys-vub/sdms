# Experiments

** Clone the Repository **
git clone https://github.com/rafhuys-vub/sdms

** Start the StarRocks Cluster
docker compose up -d

**E1 – Bucket count / tablet granularity vs performance**

1. Create identical datasets with 1.5M rows using nine hash-bucket configurations: 1, 3, 6, 12, 24, 48, 96, 192, and 384 buckets.
   Keep the schema, distribution key, replication factor, and cluster configuration constant.
2. Measure data-loading time for each configuration.
3. Compare full-scan aggregation and point-query latency using warm-up executions and repeated measurements.
4. Record EXPLAIN plans, tablet counts, tablet distribution across BEs, and available storage/segment statistics.
5. Calculate median and p95 query latency and analyze the relationship between bucket count, tablet granularity, and performance.

**E2 – HASH vs RANDOM bucketing under data skew**
1. Generate a deterministic dataset containing 1.5M rows with a skewed region_id distribution: 70%, 15%, 10%, and 5% across four regions.

2. Create two otherwise identical Duplicate Key tables using 24 buckets and a replication factor of 3: one with DISTRIBUTED BY HASH(region_id) and the other with DISTRIBUTED BY RANDOM.

3. Validate that both tables contain the same data and that all tablet replicas are consistent.

4. Compare tablet row-count distribution, including the number of non-empty tablets, minimum and maximum rows, coefficient of variation (CV), and maximum-to-mean ratio.

5. Benchmark full scans, dominant- and rare-region filters, and GROUP BY region_id, using two warm-ups and ten measured runs per query.

6. Record EXPLAIN plans to compare bucket pruning, and calculate median and p95 query latency. Analyze the trade-off between data distribution balance and query pruning.

**E3 – Pruning: partition + bucket**
1. Create a partitioned and hash-bucketed `e3.events` table (`1.5M` rows, `7` daily range partitions, `12` hash buckets = `84` tablets).
2. Compare `EXPLAIN` plans and latencies (`SET enable_query_cache = false;`) across baseline, bucket equality predicate, non-bucket predicate, single-partition date range, and combined date + bucket filter.
3. Record partition pruning (`partitions`), bucket/tablet pruning (`tabletRatio`), and `median` / `p95` query latency.

**E5 – Elastic scale-out and rebalancing**
1. Load data on 3 BEs.
2. Add a 4th BE.
3. Record tablets per BE over time until balanced.
4. Record the amount of data moved, and the time to converge.
5. Measure query latency during rebalancing (run a background query loop).
6. Analyze Join plan during rebalance. 


**E6 – Failure and tablet replication recovery**
1. With 3 replicas on 4 BEs, kill one BE (`docker compose kill`).
2. Check that queries still succeed.
3. After `tablet_repair_delay_factor_second`, measure time to full repair and which BEs act as clone sources and targets. The work should be spread over the surviving BEs.

