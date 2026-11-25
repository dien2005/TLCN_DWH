{# Khóa thay thế (surrogate key) xác định: cùng đầu vào luôn ra cùng khóa, không phụ thuộc thứ tự nạp. #}
{% macro int_key(expr) -%}
(('x' || substr(md5({{ expr }}), 1, 8))::bit(32)::bigint & 2147483647)::int
{%- endmacro %}

{% macro bigint_key(expr) -%}
(('x' || substr(md5({{ expr }}), 1, 15))::bit(60)::bigint)
{%- endmacro %}

{# Ép text về numeric an toàn: giá trị không phải số hoặc quá lớn -> NULL thay vì làm hỏng cả bảng. #}
{% macro safe_numeric(expr) -%}
case
    when ({{ expr }}) ~ '^-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$'
         and abs(({{ expr }})::numeric) < 1e14
    then ({{ expr }})::numeric
end
{%- endmacro %}
