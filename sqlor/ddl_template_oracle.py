oracle_ddl_tmpl = """{% macro typeStr(type,len,dec) %}
{%- if type in ['str', 'varchar'] -%}
VARCHAR2({{ len if (len is defined and len is not none and len != '') else 255 }})
{%- elif type=='char' -%}
CHAR({{ len if (len is defined and len is not none and len != '') else 255 }})
{%- elif type in ['long', 'int', 'short'] -%}
NUMBER
{%- elif type=='bigint' -%}
NUMBER(19)
{%- elif type=='tinyint' -%}
NUMBER(3)
{%- elif type=='decimal' -%}
NUMBER
{%- elif type in ['float', 'double', 'ddouble'] -%}
{%- if (len is defined and len is not none and len != '') and (dec is defined and dec is not none and dec != '') -%}
NUMBER({{len}},{{dec}})
{%- else -%}
NUMBER
{%- endif -%}
{%- elif type=='date' or type=='time' -%}
DATE
{%- elif type in ['datetime', 'timestamp'] -%}
TIMESTAMP
{%- elif type=='text' -%}
CLOB
{%- elif type=='bin' -%}
BLOB
{%- else -%}
{{type}}
{%- endif -%}
{%- endmacro %}
{% macro nullStr(nullable) %}
{%- if nullable=='no' -%}
NOT NULL
{%- endif -%}
{% endmacro %}
{% macro primary() %}
,primary key({{','.join(summary[0].primary)}})
{% endmacro %}
drop table {{summary[0].name}};
CREATE TABLE {{summary[0].name}}
(
{% for field in fields %}
  {{field.name}} {{typeStr(field.type,field.length,field.dec)}} {{nullStr(field.nullable)}}{%- if not loop.last -%},{%- endif -%}
{% endfor %}
{% if summary[0].primary and len(summary[0].primary)>0 %}
{{primary()}}
{% endif %}
);
{% for v in indexes %}
CREATE {% if v.idxtype=='unique' %}UNIQUE{% endif %} INDEX {{summary[0].name}}_{{v.name}} ON {{summary[0].name}}({{\",\".join(v.idxfields)}});
{%- endfor -%}
COMMENT ON TABLE {{summary[0].name}} IS '{{summary[0].title}}';
{% for field in fields %}
COMMENT ON COLUMN {{summary[0].name}}.{{field.name}} is '{{field.title}}';
{% endfor %}
"""
