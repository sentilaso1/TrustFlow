{#
  Redshift's DELETE does not accept a target alias, but the default delete+insert macro in
  dbt-redshift 1.9 renders `delete from <target> as DBT_INTERNAL_DEST ...`, which fails as soon
  as an incremental model runs its first incremental (not full) build. This override renders the
  same distinct-key IN delete without the alias, then inserts the new rows.
#}
{% macro redshift__get_delete_insert_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) -%}
    {%- set dest_cols_csv = get_quoted_csv(dest_columns | map(attribute="name")) -%}
    {%- set keys = [unique_key] if unique_key is string else unique_key -%}
    {%- if keys %}
    {#- Distinct keys first, then IN: the plan aggregates the source to a handful of keys and
        hash-joins them once. A DELETE ... USING or correlated EXISTS on non-unique keys (one
        service-month has millions of rows) multiplies rows instead and never finishes. #}
    {%- set key_csv = get_quoted_csv(keys) %}
    delete from {{ target }}
    where ({{ key_csv }}) in (
        select distinct {{ key_csv }}
        from {{ source }}
    )
    {%- if incremental_predicates %}
    {%- for predicate in incremental_predicates %}
    and {{ predicate }}
    {%- endfor %}
    {%- endif %};
    {%- endif %}

    insert into {{ target }} ({{ dest_cols_csv }})
    (
        select {{ dest_cols_csv }}
        from {{ source }}
    )
{%- endmacro %}
