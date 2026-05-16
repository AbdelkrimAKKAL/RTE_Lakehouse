/*
  mart_renewable_trends
  Tendance mensuelle de la production renouvelable.
  Utilisée pour les graphiques de tendance hebdomadaire/mensuelle du dashboard.

  Construit sur mart_daily_energy_summary (ref → dbt gère la dépendance).
*/

WITH daily AS (
    SELECT * FROM {{ ref('mart_daily_energy_summary') }}
),

monthly AS (
    SELECT
        year,
        month,
        -- Première date du mois pour l'axe temporel
        MAKE_DATE(year::integer, month::integer, 1) AS month_start,

        COUNT(*)                             AS days_with_data,
        ROUND(AVG(renewable_pct), 1)        AS avg_renewable_pct,
        ROUND(AVG(low_carbon_pct), 1)       AS avg_low_carbon_pct,
        ROUND(SUM(renewable_mwh), 0)        AS total_renewable_mwh,
        ROUND(SUM(total_generation_mwh), 0) AS total_generation_mwh,
        ROUND(SUM(total_consumption_mwh), 0) AS total_consumption_mwh,
        ROUND(AVG(avg_consumption_mw), 0)   AS avg_consumption_mw,
        ROUND(MAX(peak_mw), 0)              AS monthly_peak_mw,
        ROUND(AVG(self_sufficiency_pct), 1) AS avg_self_sufficiency_pct

    FROM daily
    GROUP BY year, month
)

SELECT
    year,
    month,
    month_start,
    days_with_data,
    avg_renewable_pct,
    avg_low_carbon_pct,
    total_renewable_mwh,
    total_generation_mwh,
    total_consumption_mwh,
    avg_consumption_mw,
    monthly_peak_mw,
    avg_self_sufficiency_pct,

    -- Variation mois sur mois du % renouvelable
    avg_renewable_pct - LAG(avg_renewable_pct) OVER (ORDER BY year, month)
        AS renewable_pct_mom_change

FROM monthly
ORDER BY year, month
