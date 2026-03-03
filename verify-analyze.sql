-- ============================================================
-- Test: Verify ANALYZE with SST metadata returns correct stats
-- Compare traditional (full sampling) vs SST metadata path.
-- ============================================================

SET cte_max_recursion_depth = 100000;

-- 1. Create test table
DROP TABLE IF EXISTS test_analyze;
CREATE TABLE test_analyze (
    id BIGINT AUTO_RANDOM PRIMARY KEY,
    a INT NOT NULL,
    b INT UNSIGNED,
    c BIGINT,
    d BIGINT UNSIGNED
);

-- 2. Insert 50K seed rows using recursive CTE (in batches of 10K)
--    Distribution:
--      a: values 1..1000 repeating (NDV = 1000)
--      b: NULL for ~10% of rows, else values 1..500 (NDV ≈ 450)
--      c: values -5000..5000 (NDV = 10001)
--      d: values 0..2000 (NDV = 2000)

INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 0 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 9999)
SELECT n % 1000 + 1, IF(n % 10 = 0, NULL, n % 500 + 1), n % 10001 - 5000, n % 2000 FROM seq;

INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 10000 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 19999)
SELECT n % 1000 + 1, IF(n % 10 = 0, NULL, n % 500 + 1), n % 10001 - 5000, n % 2000 FROM seq;

INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 20000 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 29999)
SELECT n % 1000 + 1, IF(n % 10 = 0, NULL, n % 500 + 1), n % 10001 - 5000, n % 2000 FROM seq;

INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 30000 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 39999)
SELECT n % 1000 + 1, IF(n % 10 = 0, NULL, n % 500 + 1), n % 10001 - 5000, n % 2000 FROM seq;

INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 40000 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 49999)
SELECT n % 1000 + 1, IF(n % 10 = 0, NULL, n % 500 + 1), n % 10001 - 5000, n % 2000 FROM seq;

-- Double 5 times: 50K -> 100K -> 200K -> 400K -> 800K -> 1.6M
INSERT INTO test_analyze (a, b, c, d) SELECT a, b, c, d FROM test_analyze;
INSERT INTO test_analyze (a, b, c, d) SELECT a, b, c, d FROM test_analyze;
INSERT INTO test_analyze (a, b, c, d) SELECT a, b, c, d FROM test_analyze;
INSERT INTO test_analyze (a, b, c, d) SELECT a, b, c, d FROM test_analyze;
INSERT INTO test_analyze (a, b, c, d) SELECT a, b, c, d FROM test_analyze;

-- 3. Ground truth
SELECT '=== GROUND TRUTH ===' AS '';
SELECT COUNT(*) AS total_rows FROM test_analyze;
SELECT
    COUNT(DISTINCT a) AS ndv_a,
    COUNT(DISTINCT b) AS ndv_b,
    COUNT(DISTINCT c) AS ndv_c,
    COUNT(DISTINCT d) AS ndv_d,
    SUM(b IS NULL) AS null_count_b
FROM test_analyze;

-- 4. Traditional ANALYZE (full sampling)
SELECT '=== TRADITIONAL ANALYZE (tidb_analyze_use_sst_metadata=OFF) ===' AS '';
SET SESSION tidb_analyze_use_sst_metadata = 0;
ANALYZE TABLE test_analyze;

SELECT '--- row_count ---' AS '';
SELECT t.table_name, m.count AS row_count
FROM mysql.stats_meta m
JOIN information_schema.tables t ON t.tidb_table_id = m.table_id
WHERE t.table_name = 'test_analyze';

SELECT '--- ndv / null_count / tot_col_size ---' AS '';
SELECT
    h.hist_id,
    h.distinct_count AS ndv,
    h.null_count,
    h.tot_col_size
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze'
  AND h.is_index = 0
ORDER BY h.hist_id;

SELECT '--- histogram bucket counts ---' AS '';
SELECT h.hist_id, COUNT(*) AS bucket_count
FROM mysql.stats_buckets b
JOIN mysql.stats_histograms h ON b.table_id = h.table_id AND b.hist_id = h.hist_id AND b.is_index = h.is_index
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

SELECT '--- topn counts ---' AS '';
SELECT h.hist_id, COUNT(*) AS topn_count
FROM mysql.stats_top_n n
JOIN mysql.stats_histograms h ON n.table_id = h.table_id AND n.hist_id = h.hist_id AND n.is_index = h.is_index
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

SELECT '--- topn frequency summary ---' AS '';
SELECT n.hist_id, COUNT(*) AS n_values, SUM(n.count) AS total_freq,
       ROUND(AVG(n.count)) AS avg_freq, MIN(n.count) AS min_freq, MAX(n.count) AS max_freq
FROM mysql.stats_top_n n
JOIN information_schema.tables t ON n.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND n.is_index = 0
GROUP BY n.hist_id ORDER BY n.hist_id;

SELECT '--- histogram cumulative row counts ---' AS '';
SELECT b.hist_id, COUNT(*) AS buckets, MAX(b.count) AS hist_total
FROM mysql.stats_buckets b
JOIN information_schema.tables t ON b.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND b.is_index = 0
GROUP BY b.hist_id ORDER BY b.hist_id;

-- Save traditional results for comparison with SST metadata
DROP TEMPORARY TABLE IF EXISTS trad_topn;
CREATE TEMPORARY TABLE trad_topn (hist_id BIGINT, value BLOB, count BIGINT);
INSERT INTO trad_topn
SELECT n.hist_id, n.value, n.count
FROM mysql.stats_top_n n
JOIN information_schema.tables t ON n.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND n.is_index = 0;

DROP TEMPORARY TABLE IF EXISTS trad_hist;
CREATE TEMPORARY TABLE trad_hist (hist_id BIGINT, bucket_id BIGINT, count BIGINT, repeats BIGINT, upper_bound BLOB);
INSERT INTO trad_hist
SELECT b.hist_id, b.bucket_id, b.count, b.repeats, b.upper_bound
FROM mysql.stats_buckets b
JOIN information_schema.tables t ON b.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND b.is_index = 0;

-- 5. SST Metadata ANALYZE
SELECT '=== SST METADATA ANALYZE (tidb_analyze_use_sst_metadata=ON) ===' AS '';
SET SESSION tidb_analyze_use_sst_metadata = 1;
ANALYZE TABLE test_analyze;

SELECT '--- row_count ---' AS '';
SELECT t.table_name, m.count AS row_count
FROM mysql.stats_meta m
JOIN information_schema.tables t ON t.tidb_table_id = m.table_id
WHERE t.table_name = 'test_analyze';

SELECT '--- ndv / null_count / tot_col_size ---' AS '';
SELECT
    h.hist_id,
    h.distinct_count AS ndv,
    h.null_count,
    h.tot_col_size
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze'
  AND h.is_index = 0
ORDER BY h.hist_id;

SELECT '--- histogram bucket counts ---' AS '';
SELECT h.hist_id, COUNT(*) AS bucket_count
FROM mysql.stats_buckets b
JOIN mysql.stats_histograms h ON b.table_id = h.table_id AND b.hist_id = h.hist_id AND b.is_index = h.is_index
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

SELECT '--- topn counts ---' AS '';
SELECT h.hist_id, COUNT(*) AS topn_count
FROM mysql.stats_top_n n
JOIN mysql.stats_histograms h ON n.table_id = h.table_id AND n.hist_id = h.hist_id AND n.is_index = h.is_index
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

SELECT '--- topn frequency summary ---' AS '';
SELECT n.hist_id, COUNT(*) AS n_values, SUM(n.count) AS total_freq,
       ROUND(AVG(n.count)) AS avg_freq, MIN(n.count) AS min_freq, MAX(n.count) AS max_freq
FROM mysql.stats_top_n n
JOIN information_schema.tables t ON n.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND n.is_index = 0
GROUP BY n.hist_id ORDER BY n.hist_id;

SELECT '--- histogram cumulative row counts ---' AS '';
SELECT b.hist_id, COUNT(*) AS buckets, MAX(b.count) AS hist_total
FROM mysql.stats_buckets b
JOIN information_schema.tables t ON b.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze' AND b.is_index = 0
GROUP BY b.hist_id ORDER BY b.hist_id;

-- 5a. Compare SST metadata TopN and histograms with traditional

SELECT '--- topn value overlap with traditional ---' AS '';
SELECT
    t.hist_id,
    COUNT(*) AS trad_values,
    SUM(s.value IS NOT NULL) AS also_in_sst,
    ROUND(SUM(s.value IS NOT NULL) / COUNT(*) * 100, 1) AS overlap_pct
FROM trad_topn t
LEFT JOIN (
    SELECT n.hist_id, n.value, n.count
    FROM mysql.stats_top_n n
    JOIN information_schema.tables tb ON n.table_id = tb.tidb_table_id
    WHERE tb.table_name = 'test_analyze' AND n.is_index = 0
) s ON t.hist_id = s.hist_id AND t.value = s.value
GROUP BY t.hist_id ORDER BY t.hist_id;

SELECT '--- topn frequency accuracy for overlapping values ---' AS '';
SELECT
    t.hist_id,
    COUNT(*) AS overlapping,
    ROUND(AVG(ABS(CAST(t.count AS SIGNED) - CAST(s.count AS SIGNED)) / t.count * 100), 1) AS avg_freq_err_pct,
    MAX(ABS(CAST(t.count AS SIGNED) - CAST(s.count AS SIGNED))) AS max_freq_diff
FROM trad_topn t
JOIN (
    SELECT n.hist_id, n.value, n.count
    FROM mysql.stats_top_n n
    JOIN information_schema.tables tb ON n.table_id = tb.tidb_table_id
    WHERE tb.table_name = 'test_analyze' AND n.is_index = 0
) s ON t.hist_id = s.hist_id AND t.value = s.value
GROUP BY t.hist_id ORDER BY t.hist_id;

SELECT '--- histogram boundary comparison with traditional ---' AS '';
SELECT
    t.hist_id,
    t.buckets AS trad_buckets,
    s.buckets AS sst_buckets,
    (t.first_ub = s.first_ub) AS first_bound_match,
    (t.last_ub = s.last_ub) AS last_bound_match,
    ABS(CAST(t.hist_total AS SIGNED) - CAST(s.hist_total AS SIGNED)) AS cumulative_diff
FROM (
    SELECT hist_id, COUNT(*) AS buckets, MAX(count) AS hist_total,
           MIN(upper_bound) AS first_ub, MAX(upper_bound) AS last_ub
    FROM trad_hist GROUP BY hist_id
) t
JOIN (
    SELECT b.hist_id, COUNT(*) AS buckets, MAX(b.count) AS hist_total,
           MIN(b.upper_bound) AS first_ub, MAX(b.upper_bound) AS last_ub
    FROM mysql.stats_buckets b
    JOIN information_schema.tables tb ON b.table_id = tb.tidb_table_id
    WHERE tb.table_name = 'test_analyze' AND b.is_index = 0
    GROUP BY b.hist_id
) s ON t.hist_id = s.hist_id
ORDER BY t.hist_id;

-- 6. Expected (approximate):
--    total rows:  1600000
--    hist_id 1 (id):  NDV ≈ 1600000, null_count = 0
--    hist_id 2 (a):   NDV ≈ 1000,    null_count = 0
--    hist_id 3 (b):   NDV ≈ 450,     null_count ≈ 160000
--    hist_id 4 (c):   NDV ≈ 10001,   null_count = 0
--    hist_id 5 (d):   NDV ≈ 2000,    null_count = 0
--
--    Traditional: histogram buckets > 0, topn > 0 for all hist_ids
--    SST Metadata: histogram buckets > 0, topn > 0 for all hist_ids (NEW with B12)
--                  (previously 0 — samples were empty)

-- ============================================================
-- 7. DML tests: verify SST metadata ANALYZE reflects changes
-- ============================================================

-- 7a. DELETE 10% of rows (where a <= 100)
--     Expected: row_count drops by ~160K, NDV(a) drops from 1000 to ~900
SELECT '=== DML TEST: DELETE 10% (a <= 100) ===' AS '';
DELETE FROM test_analyze WHERE a <= 100;

SELECT '--- ground truth after DELETE ---' AS '';
SELECT COUNT(*) AS total_rows FROM test_analyze;
SELECT
    COUNT(DISTINCT a) AS ndv_a,
    COUNT(DISTINCT b) AS ndv_b,
    SUM(b IS NULL) AS null_count_b
FROM test_analyze;

SET SESSION tidb_analyze_use_sst_metadata = 1;
ANALYZE TABLE test_analyze;

SELECT '--- SST metadata after DELETE ---' AS '';
SELECT t.table_name, m.count AS row_count
FROM mysql.stats_meta m
JOIN information_schema.tables t ON t.tidb_table_id = m.table_id
WHERE t.table_name = 'test_analyze';

SELECT
    h.hist_id,
    h.distinct_count AS ndv,
    h.null_count,
    h.tot_col_size
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze'
  AND h.is_index = 0
ORDER BY h.hist_id;

SELECT '--- histogram/topn summary after DELETE ---' AS '';
SELECT h.hist_id, COUNT(DISTINCT b.bucket_id) AS buckets, MAX(b.count) AS hist_total,
       COUNT(DISTINCT n.value) AS topn_values, COALESCE(SUM(DISTINCT n.count), 0) AS topn_total
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
LEFT JOIN mysql.stats_buckets b ON b.table_id = h.table_id AND b.hist_id = h.hist_id AND b.is_index = h.is_index
LEFT JOIN mysql.stats_top_n n ON n.table_id = h.table_id AND n.hist_id = h.hist_id AND n.is_index = h.is_index
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

-- 7b. UPDATE: set all NULLs in column b to a value
--     Expected: null_count(b) drops to 0, NDV(b) stays ~same
SELECT '=== DML TEST: UPDATE nulls in b ===' AS '';
UPDATE test_analyze SET b = 999 WHERE b IS NULL;

SELECT '--- ground truth after UPDATE ---' AS '';
SELECT
    COUNT(DISTINCT b) AS ndv_b,
    SUM(b IS NULL) AS null_count_b
FROM test_analyze;

SET SESSION tidb_analyze_use_sst_metadata = 1;
ANALYZE TABLE test_analyze;

SELECT '--- SST metadata after UPDATE ---' AS '';
SELECT t.table_name, m.count AS row_count
FROM mysql.stats_meta m
JOIN information_schema.tables t ON t.tidb_table_id = m.table_id
WHERE t.table_name = 'test_analyze';

SELECT
    h.hist_id,
    h.distinct_count AS ndv,
    h.null_count,
    h.tot_col_size
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze'
  AND h.is_index = 0
ORDER BY h.hist_id;

SELECT '--- histogram/topn summary after UPDATE ---' AS '';
SELECT h.hist_id, COUNT(DISTINCT b.bucket_id) AS buckets, MAX(b.count) AS hist_total,
       COUNT(DISTINCT n.value) AS topn_values, COALESCE(SUM(DISTINCT n.count), 0) AS topn_total
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
LEFT JOIN mysql.stats_buckets b ON b.table_id = h.table_id AND b.hist_id = h.hist_id AND b.is_index = h.is_index
LEFT JOIN mysql.stats_top_n n ON n.table_id = h.table_id AND n.hist_id = h.hist_id AND n.is_index = h.is_index
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;

-- 7c. INSERT new rows with a previously unseen value (a=9999)
--     Expected: row_count increases, NDV(a) increases by 1
SELECT '=== DML TEST: INSERT 50K new rows (a=9999) ===' AS '';
INSERT INTO test_analyze (a, b, c, d)
WITH RECURSIVE seq AS (SELECT 0 AS n UNION ALL SELECT n+1 FROM seq WHERE n < 49999)
SELECT 9999, n % 500 + 1, n % 10001 - 5000, n % 2000 FROM seq;

SELECT '--- ground truth after INSERT ---' AS '';
SELECT COUNT(*) AS total_rows FROM test_analyze;
SELECT
    COUNT(DISTINCT a) AS ndv_a,
    COUNT(DISTINCT b) AS ndv_b,
    SUM(b IS NULL) AS null_count_b
FROM test_analyze;

SET SESSION tidb_analyze_use_sst_metadata = 1;
ANALYZE TABLE test_analyze;

SELECT '--- SST metadata after INSERT ---' AS '';
SELECT t.table_name, m.count AS row_count
FROM mysql.stats_meta m
JOIN information_schema.tables t ON t.tidb_table_id = m.table_id
WHERE t.table_name = 'test_analyze';

SELECT
    h.hist_id,
    h.distinct_count AS ndv,
    h.null_count,
    h.tot_col_size
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
WHERE t.table_name = 'test_analyze'
  AND h.is_index = 0
ORDER BY h.hist_id;

SELECT '--- histogram/topn summary after INSERT ---' AS '';
SELECT h.hist_id, COUNT(DISTINCT b.bucket_id) AS buckets, MAX(b.count) AS hist_total,
       COUNT(DISTINCT n.value) AS topn_values, COALESCE(SUM(DISTINCT n.count), 0) AS topn_total
FROM mysql.stats_histograms h
JOIN information_schema.tables t ON h.table_id = t.tidb_table_id
LEFT JOIN mysql.stats_buckets b ON b.table_id = h.table_id AND b.hist_id = h.hist_id AND b.is_index = h.is_index
LEFT JOIN mysql.stats_top_n n ON n.table_id = h.table_id AND n.hist_id = h.hist_id AND n.is_index = h.is_index
WHERE t.table_name = 'test_analyze' AND h.is_index = 0
GROUP BY h.hist_id ORDER BY h.hist_id;
