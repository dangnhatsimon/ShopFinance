{#-
    PII Protection Macros
    ---------------------
    Standardizes deterministic salted hashing and masking so general-access
    Finance / Analytics marts never expose raw customer PII while retaining
    joinability (via hash) and safe segmentation (via domain / masked strings).
-#}

{% macro hash_pii(column_expr) -%}
    case
        when {{ column_expr }} is null or trim(cast({{ column_expr }} as varchar)) = ''
            then null
        else sha256('{{ var("pii_hash_salt") }}|' || lower(trim(cast({{ column_expr }} as varchar))))
    end
{%- endmacro %}

{% macro extract_email_domain(email_expr) -%}
    case
        when {{ email_expr }} is null or position('@' in {{ email_expr }}) = 0
            then null
        else lower(split_part(trim({{ email_expr }}), '@', 2))
    end
{%- endmacro %}

{% macro mask_email(email_expr) -%}
    case
        when {{ email_expr }} is null or position('@' in {{ email_expr }}) = 0
            then null
        else left(split_part(trim({{ email_expr }}), '@', 1), 1)
             || '***@'
             || lower(split_part(trim({{ email_expr }}), '@', 2))
    end
{%- endmacro %}

{% macro mask_phone(phone_expr) -%}
    case
        when {{ phone_expr }} is null or length(trim({{ phone_expr }})) < 4
            then null
        else repeat('*', greatest(length(trim({{ phone_expr }})) - 3, 1))
             || right(trim({{ phone_expr }}), 3)
    end
{%- endmacro %}
