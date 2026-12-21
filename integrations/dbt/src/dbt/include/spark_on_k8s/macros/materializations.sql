{# Validate clustered table settings before the Spark materialization can run hooks or drop a target. #}
{% macro spark_on_k8s_validate_bucketing() %}
  {% set columns = config.get('clustered_by') %}
  {% set buckets = config.get('buckets') %}
  {% if columns is not none and buckets is not none %}
    {% if columns is string %}
      {% set columns = [columns] %}
    {% endif %}
    {% if columns is not sequence or columns is mapping or not columns %}
      {{ exceptions.raise_compiler_error('clustered_by must contain one or more column names') }}
    {% endif %}
    {% for column in columns %}
      {% if column is not string or not column|trim %}
        {{ exceptions.raise_compiler_error('clustered_by column names must be nonblank strings') }}
      {% endif %}
    {% endfor %}
    {# Jinja's int filter also accepts floats. Convert only bounded ASCII decimal digits. #}
    {% if buckets is string and buckets.isascii() and buckets.isdecimal() %}
      {% set digits = buckets.lstrip('0') %}
      {% if digits and digits|length <= 10 %}
        {% set buckets = digits|int %}
      {% endif %}
    {% endif %}
    {% if buckets is not integer or buckets < 1 or buckets > 2147483647 %}
      {{ exceptions.raise_compiler_error('buckets must be an integer from 1 to 2147483647') }}
    {% endif %}
  {% endif %}
{% endmacro %}

{% materialization table, adapter='spark_on_k8s', supported_languages=['sql'] %}
  {% do spark_on_k8s_validate_bucketing() %}
  {{ return(context['materialization_table_spark']()) }}
{% endmaterialization %}

{% materialization incremental, adapter='spark_on_k8s', supported_languages=['sql'] %}
  {% do spark_on_k8s_validate_bucketing() %}
  {{ return(context['materialization_incremental_spark']()) }}
{% endmaterialization %}

{% materialization clone, adapter='spark_on_k8s', supported_languages=['sql'] %}
  {{ exceptions.raise_compiler_error('The experimental spark_on_k8s adapter does not support dbt clone') }}
{% endmaterialization %}
