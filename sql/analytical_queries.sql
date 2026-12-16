-- =========================================================================
-- MedRayAnalytics: Spark SQL Analytical & Diagnostic Triage Queries
-- Big Data Analytics for Medical X-Ray Imaging (NIH ChestX-ray14)
-- =========================================================================
-- Purpose:
-- This script contains all production Spark SQL queries executed over the
-- distributed 'xray_records' and 'xray_findings' temporary views.
-- =========================================================================

-- -------------------------------------------------------------------------
-- VIEW INITIALIZATION
-- -------------------------------------------------------------------------
-- View 1: Root scan record (one row per radiograph)
-- Registered directly from cleaned Parquet dataset.

-- View 2: Exploded findings view (one row per diagnosed pathology condition)
-- Created via PySpark explode() or LATERAL VIEW explode(split())
-- -------------------------------------------------------------------------

-- =========================================================================
-- QUERY 1: TOP PATHOLOGIES BY FREQUENCY AND PREVALENCE PERCENTAGE
-- =========================================================================
-- Objective:
-- Compute the total confirmed diagnoses and relative disease prevalence
-- across the scanned patient population.
-- Features demonstrated: CTE (WITH clause), CROSS JOIN, GROUP BY, Aggregate functions.
-- =========================================================================

WITH TotalCases AS (
    SELECT COUNT(DISTINCT image_id) as total_abnormal 
    FROM xray_findings
)
SELECT
    f.pathology,
    COUNT(*) as total_cases,
    ROUND((COUNT(*) * 100.0) / MAX(t.total_abnormal), 2) as prevalence_pct
FROM xray_findings f
CROSS JOIN TotalCases t
GROUP BY f.pathology
ORDER BY total_cases DESC
LIMIT 10;


-- =========================================================================
-- QUERY 2: GENDER-WISE DISEASE DISTRIBUTION & RATIOS
-- =========================================================================
-- Objective:
-- Compare disease frequencies between male and female cohorts to identify
-- gender predispositions for thoracic pathologies.
-- Features demonstrated: Conditional aggregation (CASE WHEN inside COUNT), GROUP BY.
-- =========================================================================

SELECT
    pathology,
    COUNT(CASE WHEN gender = 'M' THEN 1 END) as male_cases,
    COUNT(CASE WHEN gender = 'F' THEN 1 END) as female_cases,
    ROUND((COUNT(CASE WHEN gender = 'M' THEN 1 END) * 100.0) / COUNT(*), 1) as male_ratio_pct,
    COUNT(*) as total_cases
FROM xray_findings
GROUP BY pathology
ORDER BY total_cases DESC;


-- =========================================================================
-- QUERY 3: ELDERLY BEDSIDE TRIAGE ANALYSIS (AGE >= 60 IN AP VIEW)
-- =========================================================================
-- Objective:
-- Isolate high-risk geriatric patients receiving portable bedside AP imaging
-- to analyze acute cardiopulmonary prevalence.
-- Features demonstrated: Multi-column WHERE filtering, statistical aggregates (AVG, MIN, MAX).
-- =========================================================================

SELECT
    pathology,
    COUNT(*) as elderly_ap_cases,
    ROUND(AVG(age), 1) as avg_patient_age,
    MIN(age) as min_age,
    MAX(age) as max_age
FROM xray_findings
WHERE age >= 60 AND view_position = 'AP'
GROUP BY pathology
ORDER BY elderly_ap_cases DESC;


-- =========================================================================
-- QUERY 4: SCAN VIEW COMPARISON (AP VS PA)
-- =========================================================================
-- Objective:
-- Quantify differences between standing PA radiographs and emergency AP radiographs.
-- Features demonstrated: GROUP BY view_position, abnormality rate calculation.
-- =========================================================================

SELECT
    view_position,
    COUNT(*) as total_scans,
    ROUND(AVG(age), 1) as avg_age,
    SUM(CASE WHEN has_finding = true THEN 1 ELSE 0 END) as abnormal_count,
    ROUND((SUM(CASE WHEN has_finding = true THEN 1 ELSE 0 END) * 100.0) / COUNT(*), 2) as abnormality_rate_pct
FROM xray_records
GROUP BY view_position
ORDER BY total_scans DESC;


-- =========================================================================
-- QUERY 5: MULTI-MORBIDITY PATIENT TRIAGE PRIORITIZATION
-- =========================================================================
-- Objective:
-- Rank multi-morbidity cases (>= 2 concurrent pathologies) for priority clinical triage.
-- Features demonstrated: Filtering by condition count, multi-column sorting.
-- =========================================================================

SELECT
    patient_id,
    image_id,
    age,
    gender,
    view_position,
    num_findings,
    finding_labels
FROM xray_records
WHERE num_findings >= 2
ORDER BY num_findings DESC, age DESC
LIMIT 15;


-- =========================================================================
-- QUERY 6: AGE COHORT CLINICAL EPIDEMIOLOGY
-- =========================================================================
-- Objective:
-- Measure scan volume and morbidity rates across age brackets.
-- Features demonstrated: Demographic cohort aggregation, percentage ratios.
-- =========================================================================

SELECT
    age_group,
    COUNT(DISTINCT image_id) as total_scans,
    COUNT(CASE WHEN has_finding = true THEN 1 END) as abnormal_scans,
    ROUND((COUNT(CASE WHEN has_finding = true THEN 1 END) * 100.0) / COUNT(DISTINCT image_id), 2) as morbidity_rate_pct
FROM xray_records
GROUP BY age_group
ORDER BY age_group ASC;


-- =========================================================================
-- QUERY 7: HIGH-SEVERITY EMERGENCY SCAN SCREENING
-- =========================================================================
-- Objective:
-- Screen for acute emergency pathologies (Pneumothorax, Edema, Consolidation)
-- that require immediate triage attention.
-- Features demonstrated: IN clause filtering, window function RANK() for triage ordering.
-- =========================================================================

SELECT
    image_id,
    patient_id,
    age,
    gender,
    view_position,
    finding_labels,
    DENSE_RANK() OVER (ORDER BY age DESC) as triage_priority_rank
FROM xray_records
WHERE (
    finding_labels LIKE '%Pneumothorax%' OR
    finding_labels LIKE '%Edema%' OR
    finding_labels LIKE '%Consolidation%'
)
ORDER BY triage_priority_rank ASC
LIMIT 20;


-- =========================================================================
-- QUERY 8: DISEASE CO-OCCURRENCE PAIRWISE CORRELATIONS
-- =========================================================================
-- Objective:
-- Identify which thoracic diseases most frequently co-occur in the same scan.
-- Features demonstrated: Self-join with inequality condition to avoid duplicate pairs.
-- =========================================================================

SELECT
    f1.pathology as primary_disease,
    f2.pathology as secondary_disease,
    COUNT(*) as cooccurrence_frequency
FROM xray_findings f1
JOIN xray_findings f2 
    ON f1.image_id = f2.image_id 
    AND f1.pathology < f2.pathology
GROUP BY f1.pathology, f2.pathology
ORDER BY cooccurrence_frequency DESC
LIMIT 15;
