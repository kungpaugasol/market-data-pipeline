{% macro date_spine(start_date, end_date) %}
select cast(unnest(generate_series(
    cast('{{ start_date }}' as date),
    cast('{{ end_date }}' as date),
    interval 1 day)) as date) as date_day
{% endmacro %}
