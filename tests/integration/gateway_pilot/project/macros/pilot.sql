{% macro prepare(table) %}
  {% do run_query("create table " ~ target.schema ~ "." ~ table ~
    " (marker string, n bigint, checksum_value bigint) using parquet partitioned by (marker)") %}
{% endmacro %}

{% macro append_marker(table, marker, scenario) %}
  {% if scenario == 'handled' %}
    {% do adapter.get_relation(database=none, schema='missing_' ~ marker, identifier='absent') %}
  {% endif %}
  {% set insert %}
    insert into {{ target.schema }}.{{ table }} partition (marker='{{ marker }}')
    select count(*), sum(id) from range(100000)
  {% endset %}
  {% do run_query(insert) %}
  {% if scenario == 'failure' %}
    {% do run_query("select missing_pilot_column from range(1)") %}
  {% endif %}
  {% do log("PILOT_ACK_" ~ marker, info=true) %}
{% endmacro %}

{% macro observe(table, markers) %}
  {% for marker in markers %}
    {% set check %}
      select case when count(*) = 0 then 'absent'
                  when count(*) > 1 then 'duplicate'
                  when min(n) = 100000 and min(checksum_value) = 4999950000 then 'verified'
                  else 'invalid' end
      from {{ target.schema }}.{{ table }} where marker='{{ marker }}'
    {% endset %}
    {% set result = run_query(check) %}
    {% do log("PILOT_PROOF_" ~ marker ~ "_" ~ result.rows[0][0], info=true) %}
  {% endfor %}
{% endmacro %}
