/*
  mart_daily_energy_summary
  Table principale du dashboard : un enregistrement par jour avec tous les KPIs.

  Utilisée pour :
    - La carte des métriques en haut du dashboard (conso, production, % renouvelable)
    - Les comparaisons journalières/hebdomadaires
    - L'indicateur d'auto-suffisance énergétique

  Matérialisée en TABLE pour des lectures rapides depuis Streamlit.
*/

WITH generation_daily AS (
    SELECT
        year,
        month,
        day,
        SUM(total_mwh)                                           AS total_generation_mwh,
        SUM(CASE WHEN is_renewable THEN total_mwh ELSE 0 END)    AS renewable_mwh,
        SUM(CASE WHEN energy_category = 'Bas carbone'
                  OR is_renewable THEN total_mwh ELSE 0 END)     AS low_carbon_mwh,
        SUM(CASE WHEN energy_category = 'Fossile'
                 THEN total_mwh ELSE 0 END)                       AS fossil_mwh,
        MAX(CASE WHEN production_type = 'NUCLEAR'
                 THEN total_mwh END)                              AS nuclear_mwh
    FROM {{ ref('stg_generation_hourly') }}
    GROUP BY year, month, day
),

consumption_daily AS (
    SELECT
        year,
        month,
        day,
        SUM(total_mwh)  AS total_consumption_mwh,
        AVG(avg_mw)     AS avg_consumption_mw,
        MAX(max_mw)     AS peak_mw,
        MIN(min_mw)     AS off_peak_mw
    FROM {{ ref('stg_consumption_hourly') }}
    GROUP BY year, month, day
)

SELECT
    g.year,
    g.month,
    g.day,
    -- Date complète pour les axes temporels du dashboard
    MAKE_DATE(g.year::integer, g.month::integer, g.day::integer)   AS report_date,

    -- Production
    ROUND(g.total_generation_mwh::numeric, 0)                       AS total_generation_mwh,
    ROUND(g.renewable_mwh::numeric, 0)                              AS renewable_mwh,
    ROUND(g.low_carbon_mwh::numeric, 0)                             AS low_carbon_mwh,
    ROUND(g.fossil_mwh::numeric, 0)                                 AS fossil_mwh,
    ROUND(g.nuclear_mwh::numeric, 0)                                AS nuclear_mwh,

    -- Consommation
    ROUND(c.total_consumption_mwh::numeric, 0)                      AS total_consumption_mwh,
    ROUND(c.avg_consumption_mw::numeric, 0)                         AS avg_consumption_mw,
    ROUND(c.peak_mw::numeric, 0)                                    AS peak_mw,
    ROUND(c.off_peak_mw::numeric, 0)                                AS off_peak_mw,

    -- KPIs dérivés
    ROUND(
        (g.renewable_mwh / NULLIF(g.total_generation_mwh, 0) * 100)::numeric,
        1
    )                                                               AS renewable_pct,

    ROUND(
        (g.low_carbon_mwh / NULLIF(g.total_generation_mwh, 0) * 100)::numeric,
        1
    )                                                               AS low_carbon_pct,

    -- Bilan énergétique : positif = la France produit plus qu'elle ne consomme
    ROUND(
        (g.total_generation_mwh - c.total_consumption_mwh)::numeric,
        0
    )                                                               AS energy_balance_mwh,

    -- Taux d'auto-suffisance (> 100% = France exportatrice nette)
    ROUND(
        (g.total_generation_mwh / NULLIF(c.total_consumption_mwh, 0) * 100)::numeric,
        1
    )                                                               AS self_sufficiency_pct

FROM generation_daily g
INNER JOIN consumption_daily c
    ON g.year = c.year AND g.month = c.month AND g.day = c.day
ORDER BY g.year, g.month, g.day
