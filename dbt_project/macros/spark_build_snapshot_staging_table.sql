{#-
  The upstream dbt-spark snapshot macro creates a persistent view with an
  unqualified name. With an Iceberg REST catalog as default catalog the current
  namespace is empty, so Spark rejects it with VIEW_NOT_FOUND. Spark temporary
  views live in the session catalog regardless of the active catalog, and the
  Iceberg snapshot MERGE already references the unqualified view identifier.
-#}
{% macro spark_build_snapshot_staging_table(strategy, sql, target_relation) %}
    {% set tmp_identifier = target_relation.identifier ~ '__dbt_tmp' %}
    {% set tmp_relation = api.Relation.create(identifier=tmp_identifier,
                                               schema=none,
                                               database=none,
                                               type='view') %}
    {% set select = snapshot_staging_table(strategy, sql, target_relation) %}

    {% call statement('build_snapshot_staging_relation') %}
        create or replace temporary view {{ tmp_identifier }} as {{ select }}
    {% endcall %}

    {% do return(tmp_relation) %}
{% endmacro %}
