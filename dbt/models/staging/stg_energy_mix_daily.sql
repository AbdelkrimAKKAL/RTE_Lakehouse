/*
  stg_energy_mix_daily
  Mix énergétique journalier enrichi.
  Ajoute les mêmes labels et catégories que stg_generation_hourly
  pour permettre les agrégations par catégorie dans les marts.
*/

WITH source AS (
    SELECT * FROM {{ source('gold', 'energy_mix_daily') }}
),

enriched AS (
    SELECT
        production_type,
        year,
        month,
        day,
        total_mwh,
        avg_mw,
        peak_mw,
        pct_of_total,
        day_total_mwh,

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

        CASE
            WHEN production_type IN (
                'WIND_ONSHORE', 'WIND_OFFSHORE', 'SOLAR',
                'HYDRO_RUN_OF_RIVER_AND_POUNDAGE', 'HYDRO_WATER_RESERVOIR',
                'HYDRO_PUMPED_STORAGE', 'BIOMASS'
            ) THEN TRUE
            ELSE FALSE
        END AS is_renewable,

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
    WHERE total_mwh IS NOT NULL
      AND production_type != 'TOTAL'
)

SELECT * FROM enriched
