{% macro external_location(relation, config) %}
  {% set layer = 'staging' if 'staging' in config.get('tags', []) else 'mart' %}
  {{ return('s3://' ~ layer ~ '/inside-airbnb-albany/dbt/source_ingested_on='
            ~ var('source_ingested_on') ~ '/' ~ relation.identifier ~ '.parquet') }}
{% endmacro %}
