/*
  stg_generation_hourly
  Nettoie et enrichit la source generation_by_type_hourly.

  Ajouts par rapport à la source :
    - production_type_label : nom lisible en français (pour le dashboard)
    - is_renewable          : booléen (pour les KPIs d'énergie verte)
    - energy_category       : Bas carbone / Fossile / Renouvelable
*/

WITH source AS (
    SELECT * FROM {{ source('gold', 'generation_by_type_hourly') }}
),

enriched AS (
    SELECT
        production_type,
        hour_ts,
        avg_mw,
        total_mwh,
        slot_count,
        year,
        month,
        day,
        hour,

        -- Libellé lisible pour le dashboard Streamlit
        CASE production_type
            WHEN 'NUCLEAR'                          THEN 'Nucléaire'
            WHEN 'WIND_ONSHORE'                     THEN 'Éolien terrestre'
            WHEN 'WIND_OFFSHORE'                    THEN 'Éolien offshore'
            WHEN 'SOLAR'                            THEN 'Solaire'
            WHEN 'HYDRO_RUN_OF_RIVER_AND_POUNDAGE'  THEN 'Hydraulique'
            WHEN 'HYDRO_WATER_RESERVOIR'            THEN 'Hydraulique réservoir'
            WHEN 'HYDRO_PUMPED_STORAGE'             THEN 'Pompage'
            WHEN 'FOSSIL_GAS'                       THEN 'Gaz naturel'
            WHEN 'FOSSIL_HARD_COAL'                 THEN 'Charbon'
            WHEN 'FOSSIL_OIL'                       THEN 'Fioul'
            WHEN 'BIOMASS'                          THEN 'Bioénergie'
            WHEN 'WASTE'                            THEN 'Déchets'
            ELSE production_type
        END AS production_type_label,

        -- Énergie renouvelable = pas d'émissions CO2 opérationnelles
        CASE
            WHEN production_type IN (
                'WIND_ONSHORE', 'WIND_OFFSHORE', 'SOLAR',
                'HYDRO_RUN_OF_RIVER_AND_POUNDAGE', 'HYDRO_WATER_RESERVOIR',
                'HYDRO_PUMPED_STORAGE', 'BIOMASS'
            ) THEN TRUE
            ELSE FALSE
        END AS is_renewable,

        -- Catégorie pour le filtre du dashboard
        CASE
            WHEN production_type = 'NUCLEAR'
                THEN 'Bas carbone'
            WHEN production_type IN (
                'WIND_ONSHORE', 'WIND_OFFSHORE', 'SOLAR',
                'HYDRO_RUN_OF_RIVER_AND_POUNDAGE', 'HYDRO_WATER_RESERVOIR',
                'HYDRO_PUMPED_STORAGE', 'BIOMASS'
            ) THEN 'Renouvelable'
            ELSE 'Fossile'
        END AS energy_category

    FROM source
    WHERE avg_mw IS NOT NULL
      AND production_type != 'TOTAL'   -- ligne de total global, à exclure
)

SELECT * FROM enriched
