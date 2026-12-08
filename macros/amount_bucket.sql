{% macro amount_bucket(column) %}
case
    when {{ column }} < 1000 then 'small'
    when {{ column }} < 10000 then 'medium'
    else 'large'
end
{% endmacro %}
