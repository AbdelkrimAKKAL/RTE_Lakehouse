/*
  stg_consumption_hourly
  Consommation nationale horaire (type REALISED uniquement).
  Ajoute une colonne period_of_day pour les filtres du dashboard.
*/

WITH source AS (
    SELECT * FROM {{ source('gold', 'consumption_hourly') }}
),

enriched AS (
    SELECT
        hour_ts,
        avg_mw,
        min_mw,
        max_mw,
        total_mwh,
        year,
        month,
        day,
        hour,

        -- Découpage journalier pour les comparaisons (nuit / matin / journée / soir)
        CASE
            WHEN hour BETWEEN  0 AND  5 THEN 'Nuit'
            WHEN hour BETWEEN  6 AND 11 THEN 'Matin'
            WHEN hour BETWEEN 12 AND 17 THEN 'Journée'
            WHEN hour BETWEEN 18 AND 21 THEN 'Soirée'
            ELSE 'Nuit'
        END AS period_of_day,

        -- Amplitude de la variation sur l'heure (indicateur de volatilité réseau)
        max_mw - min_mw AS mw_range

    FROM source
    WHERE avg_mw IS NOT NULL
)

SELECT * FROM enriched
