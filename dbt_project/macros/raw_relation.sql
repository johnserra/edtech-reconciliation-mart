{% macro raw_relation(entity) %}
  {% set mapping = {
    'lms_enrollments': ('raw_lms_enrollments', 'fixture_enrollments'),
    'billing_invoices': ('raw_billing_invoices', 'fixture_billing'),
    'crm_leads': ('raw_crm_leads', 'fixture_leads')
  } %}
  {% if entity not in mapping %}
    {{ exceptions.raise_compiler_error("Unknown raw_relation entity: " ~ entity) }}
  {% endif %}
  {% set raw_table, fixture_seed = mapping[entity] %}
  {% if target.name == 'fixture' %}
    {{ return(ref(fixture_seed)) }}
  {% else %}
    {{ return(source('raw_edtech', raw_table)) }}
  {% endif %}
{% endmacro %}
