# -*- coding: utf-8 -*-
"""sqlor DDL 模板 typeStr 回归测试（缺陷 t_884297e2，DEPLOY-03 attempt3 阻塞）。

现场缺陷（两张坏列模式，同一模板根因）：
  模式 A 裸 varchar：模型 ``{"type":"varchar","length":32}`` 在 MySQL 模板里只认
         ``type=='str'``，varchar 落到 else 原样输出 ⇒ `` `job_no` varchar comment '...' ``
         （length 被丢弃，MySQL 报 ERROR 1064）。hrs 244 表中 457 列 / 58 表。
  模式 B ``double(,)``：``{"type":"float"}`` 无 length/dec，模板固定
         ``double({{len}},{{dec}})`` ⇒ ``double(,)``（MySQL 报 ERROR 1064）。hrs 31 列 / 11 表。
  附带：MySQL 模板 ``long`` 分支被 ``type=='long' or type=='int' or type=='short'`` 遮蔽，
         后面 ``elif type=='long' -> bigint`` 不可达（long 永远映射成 int）。

本文件锁死修复口径并断言「整份产物 0 处 double(,) / 0 处裸 varchar / 0 处空括号」。
跑法（sqlor 仓根目录）：
    python3 -m unittest discover -s tests -p 'test_ddl_template_types.py' -v
"""
import os
import re
import sys
import unittest

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _REPO)

from sqlor.ddl_template_mysql import mysql_ddl_tmpl            # noqa: E402
from sqlor.ddl_template_postgresql import postgresql_ddl_tmpl  # noqa: E402
from sqlor.ddl_template_oracle import oracle_ddl_tmpl          # noqa: E402
from sqlor.ddl_template_sqlserver import sqlserver_ddl_tmpl    # noqa: E402
from sqlor.ddl_template_duckdb import duckdb_ddl_tmpl          # noqa: E402
from sqlor.ddl_template_sqlite3 import sqlite3_ddl_tmpl        # noqa: E402
from sqlor.ddl_template_clickhouse import clickhouse_ddl_tmpl  # noqa: E402


# ── 渲染器：优先用生产线同一个 MyTemplateEngine，环境缺 appPublic 时退回裸 jinja2 ──
try:
    from appPublic.myTE import MyTemplateEngine as _MTE

    def render(tmpl, data):
        return _MTE([]).renders(tmpl, data)
except Exception:  # pragma: no cover - 只在缺 appPublic 的裸环境走到
    from jinja2 import Environment as _Env

    _J = _Env()
    # MyTemplateEngine 会注入的内建全局（模板顶层用了 len(summary[0].primary)）
    _J.globals.update({"len": len, "str": str, "int": int, "float": float,
                       "type": type, "isNone": lambda o: o is None})

    def render(tmpl, data):
        return _J.from_string(tmpl).render(**data)


ALL_TEMPLATES = {
    "mysql": mysql_ddl_tmpl,
    "postgresql": postgresql_ddl_tmpl,
    "oracle": oracle_ddl_tmpl,
    "sqlserver": sqlserver_ddl_tmpl,
    "duckdb": duckdb_ddl_tmpl,
    "sqlite3": sqlite3_ddl_tmpl,
    "clickhouse": clickhouse_ddl_tmpl,
}

#: hrs 全量 244 表 models 里出现过的 type 并集（str/datetime/varchar/int/decimal/date/text/
#: tinyint/float/time/bigint）+ 模板已支持但 hrs 暂未用的 char/short/long/bin/double/ddouble
UNION_TYPES = ["str", "varchar", "char", "int", "short", "long", "bigint", "tinyint",
               "decimal", "float", "double", "ddouble", "date", "time", "datetime",
               "timestamp", "text", "bin"]


def _field(name, typ, length=None, dec=None, title="字段"):
    """按 models/*.json 的真实形态造 field（缺 length/dec 时**不写键**，与线上 JSON 一致）。"""
    f = {"name": name, "type": typ, "title": title, "notnull": 0}
    if length is not None:
        f["length"] = length
    if dec is not None:
        f["dec"] = dec
    return f


def _table(fields, name="t_demo"):
    return {
        "summary": [{"name": name, "primary": ["id"], "title": "演示表"}],
        "fields": fields,
        "indexes": [],
    }


# 坏列模式判据（与 hrs 侧产物扫描同一口径）
EMPTY_ARGS_RE = re.compile(r"\((\s*,\s*|\s*)\)")          # () / (,) / ( )
BARE_VARCHAR_RE = re.compile(r"(?i)(?<![A-Za-z0-9_])varchar(?![A-Za-z0-9_])(?!\s*\()")
#: ClickHouse 模板的合法无参函数调用（引擎/排序子句），不是类型空参，扫描前剔除
ALLOWED_EMPTY_CALLS = ("MergeTree()", "tuple()")


def _empty_args_hit(ddl):
    """返回 ddl 里类型位置的空参数括号命中（剔除合法无参函数调用后）。"""
    for tok in ALLOWED_EMPTY_CALLS:
        ddl = ddl.replace(tok, "")
    return EMPTY_ARGS_RE.search(ddl)


def _col_line(ddl, col):
    for ln in ddl.splitlines():
        if ("`%s`" % col) in ln or ('"%s"' % col) in ln or (" %s " % col) in ln:
            return ln
    raise AssertionError("未找到列 %s 的 DDL 行:\n%s" % (col, ddl))


class TestMysqlTypeStr(unittest.TestCase):
    def test_varchar_with_length_renders_varchar_n(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("job_no", "varchar", length=32)]))
        line = _col_line(ddl, "job_no")
        self.assertIn("VARCHAR(32)", line)
        self.assertNotIn("varchar comment", line)

    def test_str_with_length_unchanged(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("id", "str", length=32)]))
        self.assertIn("VARCHAR(32)", _col_line(ddl, "id"))

    def test_varchar_without_length_gets_valid_default(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("memo", "varchar")]))
        self.assertIn("VARCHAR(255)", _col_line(ddl, "memo"))
        self.assertIsNone(BARE_VARCHAR_RE.search(ddl))

    def test_str_without_length_gets_valid_default(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("memo", "str")]))
        self.assertIn("VARCHAR(255)", _col_line(ddl, "memo"))

    def test_char_without_length_gets_valid_default(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("flag", "char")]))
        self.assertIn("CHAR(255)", _col_line(ddl, "flag"))
        self.assertIsNone(_empty_args_hit(ddl))

    def test_float_without_len_dec_renders_double_no_parens(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("duration_days", "float")]))
        line = _col_line(ddl, "duration_days")
        self.assertNotIn("(", line.split("duration_days", 1)[1].split("comment")[0])
        self.assertIn("double", line)
        self.assertNotIn("double(,)", ddl)
        self.assertIsNone(_empty_args_hit(ddl))

    def test_float_with_len_dec_renders_double_len_dec(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("amount", "float", length=10, dec=2)]))
        self.assertIn("double(10,2)", _col_line(ddl, "amount"))
        self.assertIsNone(_empty_args_hit(ddl))

    def test_float_with_zero_dec_keeps_parens(self):
        # dec=0 是合法显式小数位，不能被 `if dec` 的 0 假值丢掉
        ddl = render(mysql_ddl_tmpl, _table([_field("qty", "double", length=10, dec=0)]))
        self.assertIn("double(10,0)", _col_line(ddl, "qty"))

    def test_float_only_len_no_dec_renders_plain_double(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("ratio", "ddouble", length=10)]))
        self.assertNotIn("double(10,)", ddl)
        self.assertIsNone(_empty_args_hit(ddl))

    def test_long_branch_not_masked_maps_bigint(self):
        ddl = render(mysql_ddl_tmpl, _table([_field("duration_ms", "long")]))
        self.assertIn("bigint", _col_line(ddl, "duration_ms"))
        # int/short 仍映射 int，bigint 原样合法
        ddl2 = render(mysql_ddl_tmpl, _table([_field("a", "int"), _field("b", "short"),
                                              _field("c", "bigint")]))
        self.assertIn(" int ", _col_line(ddl2, "a"))
        self.assertIn(" int ", _col_line(ddl2, "b"))
        self.assertIn("bigint", _col_line(ddl2, "c"))

    def test_full_artifact_union_types_clean(self):
        """整份产物口径：18 种 type + 缺省 length/dec 扫描 0 处 double(,)/裸 varchar/空括号。"""
        fields = [_field("id", "str", length=32)]
        for i, t in enumerate(UNION_TYPES):
            fields.append(_field("c%d_%s" % (i, t), t, length=(32 if t in ("str", "varchar", "char") else None)))
        fields.append(_field("c_varchar_nolen", "varchar"))
        fields.append(_field("c_float_nolen", "float"))
        ddl = render(mysql_ddl_tmpl, _table(fields))
        self.assertEqual(ddl.count("double(,)"), 0)
        self.assertIsNone(_empty_args_hit(ddl), "产物出现空参数括号:\n%s" % ddl)
        self.assertIsNone(BARE_VARCHAR_RE.search(ddl), "产物出现裸 varchar:\n%s" % ddl)
        self.assertIn("VARCHAR(32)", _col_line(ddl, "c1_varchar"))
        self.assertIn("VARCHAR(255)", _col_line(ddl, "c_varchar_nolen"))


class TestOtherDialectsTypeStr(unittest.TestCase):
    """其它方言同一类缺陷：空参数括号（VARCHAR()/NUMERIC(,)/CHAR()）与裸 varchar。"""

    def _union_ddl(self, tmpl):
        fields = [_field("id", "str", length=32)]
        for i, t in enumerate(UNION_TYPES):
            fields.append(_field("c%d_%s" % (i, t), t,
                                 length=(32 if t in ("str", "varchar", "char") else None)))
        fields.append(_field("c_varchar_nolen", "varchar"))
        fields.append(_field("c_char_nolen", "char"))
        fields.append(_field("c_float_nolen", "float"))
        return render(tmpl, _table(fields))

    def test_no_empty_parens_any_dialect(self):
        for name, tmpl in ALL_TEMPLATES.items():
            with self.subTest(dialect=name):
                ddl = self._union_ddl(tmpl)
                self.assertIsNone(_empty_args_hit(ddl),
                                  "%s 产物出现空参数括号:\n%s" % (name, ddl))

    def test_varchar_maps_to_string_type_any_dialect(self):
        expect = {
            "mysql": "VARCHAR(32)",
            "postgresql": "VARCHAR(32)",
            "oracle": "VARCHAR2(32)",
            "sqlserver": "NVARCHAR(32)",
            "duckdb": "VARCHAR(32)",
            "sqlite3": "TEXT",
            "clickhouse": "String",
        }
        for name, tmpl in ALL_TEMPLATES.items():
            with self.subTest(dialect=name):
                ddl = render(tmpl, _table([_field("job_no", "varchar", length=32),
                                           _field("memo", "varchar")]))
                self.assertIn(expect[name], _col_line(ddl, "job_no"), name)
                self.assertIsNone(BARE_VARCHAR_RE.search(ddl), name)

    def test_numeric_without_len_dec_not_empty_parens(self):
        for name, tmpl in ALL_TEMPLATES.items():
            with self.subTest(dialect=name):
                ddl = render(tmpl, _table([_field("duration_days", "float"),
                                           _field("amount", "double", length=10, dec=2)]))
                self.assertIsNone(_empty_args_hit(ddl), name)
                self.assertNotIn("(,)", ddl, name)

    def test_numeric_with_len_dec_kept(self):
        expect = {"mysql": "double(10,2)", "postgresql": "NUMERIC(10,2)", "oracle": "NUMBER(10,2)",
                  "sqlserver": "numeric(10,2)", "duckdb": "DOUBLE", "sqlite3": "real",
                  "clickhouse": "Float64"}
        for name, tmpl in ALL_TEMPLATES.items():
            with self.subTest(dialect=name):
                ddl = render(tmpl, _table([_field("amount", "float", length=10, dec=2)]))
                self.assertIn(expect[name], _col_line(ddl, "amount"), name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
