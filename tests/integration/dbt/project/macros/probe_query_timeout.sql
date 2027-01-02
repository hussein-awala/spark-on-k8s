{% macro probe_query_timeout() %}
    {% if execute %}
        {{ log('QUERY_TIMEOUT_PROBE_STARTED', info=true) }}
        {% do run_query('SELECT count(*) FROM range(0, 1000000000000, 1, 4) WHERE id % 7 = 0') %}
        {{ exceptions.raise_compiler_error('Long query unexpectedly completed') }}
    {% endif %}
{% endmacro %}
