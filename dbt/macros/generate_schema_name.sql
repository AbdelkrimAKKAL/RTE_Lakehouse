-- Surcharge du macro dbt par défaut.
-- Sans ce macro, dbt préfixe le schéma custom avec le target schema :
--   staging → marts_staging (incorrect)
-- Avec ce macro, le schéma custom est utilisé tel quel :
--   staging → staging  |  (aucun) → marts
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
