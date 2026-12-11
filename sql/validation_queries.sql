
-- 1. Row counts across Bronze, Silver, and Gold

SELECT 'Bronze' AS layer, 'Patient' AS resource, COUNT(*) AS row_count
FROM fhir_bronze_patient
UNION ALL
SELECT 'Bronze', 'Encounter', COUNT(*) FROM fhir_bronze_encounter
UNION ALL
SELECT 'Bronze', 'Observation', COUNT(*) FROM fhir_bronze_observation
UNION ALL
SELECT 'Bronze', 'Condition', COUNT(*) FROM fhir_bronze_condition
UNION ALL
SELECT 'Silver', 'Patient', COUNT(*) FROM fhir_silver_patient
UNION ALL
SELECT 'Silver', 'Encounter', COUNT(*) FROM fhir_silver_encounter
UNION ALL
SELECT 'Silver', 'Observation', COUNT(*) FROM fhir_silver_observation
UNION ALL
SELECT 'Silver', 'Condition', COUNT(*) FROM fhir_silver_condition
UNION ALL
SELECT 'Gold', 'Patient', COUNT(*) FROM fhir_gold_patient
UNION ALL
SELECT 'Gold', 'Encounter', COUNT(*) FROM fhir_gold_encounter
UNION ALL
SELECT 'Gold', 'Observation', COUNT(*) FROM fhir_gold_observation
UNION ALL
SELECT 'Gold', 'Condition', COUNT(*) FROM fhir_gold_condition;


-- 2. Current records in Silver (SCD Type 2)

SELECT 'Patient' AS resource, COUNT(*) AS current_records
FROM fhir_silver_patient WHERE is_current = true
UNION ALL
SELECT 'Encounter', COUNT(*)
FROM fhir_silver_encounter WHERE is_current = true
UNION ALL
SELECT 'Observation', COUNT(*)
FROM fhir_silver_observation WHERE is_current = true
UNION ALL
SELECT 'Condition', COUNT(*)
FROM fhir_silver_condition WHERE is_current = true;


-- 3. Check for resources with multiple historical versions

SELECT 'Patient' AS resource, id, COUNT(*) AS version_count
FROM fhir_silver_patient
GROUP BY id
HAVING COUNT(*) > 1
UNION ALL
SELECT 'Encounter', id, COUNT(*)
FROM fhir_silver_encounter
GROUP BY id
HAVING COUNT(*) > 1
UNION ALL
SELECT 'Observation', id, COUNT(*)
FROM fhir_silver_observation
GROUP BY id
HAVING COUNT(*) > 1
UNION ALL
SELECT 'Condition', id, COUNT(*)
FROM fhir_silver_condition
GROUP BY id
HAVING COUNT(*) > 1;
