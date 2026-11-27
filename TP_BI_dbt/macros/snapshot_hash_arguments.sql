{#
    Override of the dbt-mysql adapter macro.
    The adapter builds dbt_scd_id with md5(...), but MD5() is not available
    on this MySQL server: the call is parsed as a stored function and fails
    with "1046 (3D000): No database selected". SHA2(..., 256) is supported.
#}
{% macro mysql__snapshot_hash_arguments(args) -%}
    sha2(concat_ws('|', {%- for arg in args -%}
        coalesce(cast({{ arg }} as char), '')
        {% if not loop.last %}, {% endif %}
    {%- endfor -%}), 256)
{%- endmacro %}
