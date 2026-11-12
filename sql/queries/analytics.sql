-- Requêtes métier LogInsight AI — exécutées via Impala (bgl.logs_full).
-- Temps mesurés le 2026-11-12 (Impala HS2, NOSASL, dataset parquet_v2) :
--   Q1 1,5 s | Q2 1,2 s | Q3 1,2 s | Q4 7,2 s | Q5 0,9 s

-- Q1. Répartition des niveaux de sévérité
--     3,7 s
SELECT `level`, COUNT(*) AS nb
FROM bgl.logs_full
GROUP BY `level`
ORDER BY nb DESC;

-- Q2. Top 10 des composants les plus verbeux
--     6,2 s
SELECT component, COUNT(*) AS nb
FROM bgl.logs_full
WHERE is_parsed = true
GROUP BY component
ORDER BY nb DESC
LIMIT 10;

-- Q3. Volume quotidien (colonne `date` au format BGL 2005.06.03)
--     5,9 s — contraste avec la version partitionnée pdate
SELECT `date`, COUNT(*) AS nb
FROM bgl.logs_full
WHERE is_parsed = true
GROUP BY `date`
ORDER BY `date`;

-- Q4. Taux d'erreur FATAL par nœud (top 10)
--     6,3 s
SELECT node, COUNT(*) AS total,
       SUM(CASE WHEN `level` = 'FATAL' THEN 1 ELSE 0 END) AS fatal,
       ROUND(100.0 * SUM(CASE WHEN `level` = 'FATAL' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_fatal
FROM bgl.logs_full
WHERE is_parsed = true
GROUP BY node
HAVING COUNT(*) > 100
ORDER BY pct_fatal DESC
LIMIT 10;

-- Q5. Labels d'alerte (premier champ BGL) — proxy bruité des incidents
--     1,6 s
SELECT label, COUNT(*) AS nb
FROM bgl.logs_full
WHERE label <> '-'
GROUP BY label
ORDER BY nb DESC;
