import pytest
import psycopg2
import time
import duckdb
import math
import datetime
import json
from decimal import *
from utils_pytest import *

# including an ID as part of each parameter set
# where id is oprcode for the given operator
# this id shows up in the pytest output
test_cases = [
    ("text", "WHERE col_text = text(true)", 'WHERE ("col_text" = (true)::"text")'),
    (
        "text",
        "WHERE starts_with(col_text, text('t'::\"char\"))",
        'WHERE "starts_with"("col_text", (\'t\'::"char")::"text")',
    ),
    (
        "text",
        "WHERE col_text = text(col_varchar)",
        'WHERE ("col_text" = ("col_varchar")::"text")',
    ),
    # Text operators
    ("text_lt", "WHERE col_text < 'abc'", 'WHERE ("col_text" < \'abc\'::"text")'),
    ("text_le", "WHERE col_text <= 'def'", 'WHERE ("col_text" <= \'def\'::"text")'),
    ("text_gt", "WHERE col_text > 'ghi'", 'WHERE ("col_text" > \'ghi\'::"text")'),
    ("text_ge", "WHERE col_text >= 'jkl'", 'WHERE ("col_text" >= \'jkl\'::"text")'),
    ("texteq", "WHERE col_text = 'moo'", 'WHERE ("col_text" = \'moo\'::"text")'),
    ("textne", "WHERE col_text <> 'pqr'", 'WHERE ("col_text" <> \'pqr\'::"text")'),
    ("textlike", "WHERE col_text LIKE col_text", '"like_escape"('),
    ("textlike", "WHERE col_text LIKE '%m%'", "~~"),
    ("textnlike", "WHERE col_text NOT LIKE '%q%'", "!~~"),
    ("texticlike", "WHERE col_text ILIKE '%M%'", "~~*"),
    ("texticnlike", "WHERE col_text NOT ILIKE '%Q%'", "!~~*"),
    (
        "textrematch",
        "WHERE col_text ~ '.'",
        'WHERE "lake_regexp_matches"("col_text", \'.\'::"text", false)',
    ),
    (
        "textrenmatch",
        "WHERE col_text !~ '.'",
        'WHERE (NOT "lake_regexp_matches"("col_text", \'.\'::"text", false))',
    ),
    (
        "textreicmatch",
        "WHERE col_text ~* '.'",
        'WHERE "lake_regexp_matches"("col_text", \'.\'::"text", true)',
    ),
    (
        "textreicnmatch",
        "WHERE col_text !~* '.'",
        'WHERE (NOT "lake_regexp_matches"("col_text", \'.\'::"text", true))',
    ),
    # A . in a PostgreSQL pattern also matches a newline
    (
        "textrematch_newline",
        "WHERE col_text ~ 'o.o'",
        'WHERE "lake_regexp_matches"("col_text", \'o.o\'::"text", false)',
    ),
    ("textrenmatch_newline", "WHERE col_text !~ 'o.o'", "lake_regexp_matches"),
    ("textreicmatch_newline", "WHERE col_text ~* 'O.O'", "lake_regexp_matches"),
    ("textreicnmatch_newline", "WHERE col_text !~* 'O.O'", "lake_regexp_matches"),
    ("similar_to_newline", "WHERE col_text SIMILAR TO 'mo_o'", "lake_regexp_matches"),
    ("textcat", "WHERE col_text || 'se' = 'moose'", "||"),
    ("starts_with", "WHERE col_text ^@ 'mo'", "^@"),
    # Text functions
    ("length", "WHERE length(col_text) = 4", 'WHERE ("length"("col_text") = 4)'),
    (
        "regexp_replace",
        "WHERE regexp_replace(col_text, 'o', '$') = 'm$o'",
        "regexp_replace",
    ),
    (
        "regexp_replace",
        "WHERE regexp_replace(col_text, '.o[a-z]', '$') = '$'",
        "regexp_replace",
    ),
    (
        "regexp_replace",
        "WHERE regexp_replace(col_text, '^mo', 'bo') = 'boo'",
        "regexp_replace",
    ),
    (
        "regexp_replace",
        "WHERE regexp_replace(col_text, 'o', '$', 'g') = 'm$$'",
        "regexp_replace",
    ),
    (
        "regexp_replace_newline",
        "WHERE regexp_replace(col_text, 'o.o', '$') = 'm$'",
        "'s'::\"text\")",
    ),
    (
        "regexp_replace_newline_g",
        "WHERE regexp_replace(col_text, 'o.o', '$', 'g') = 'm$'",
        "'sg'::\"text\")",
    ),
    # a newline-sensitive flag still applies
    (
        "regexp_replace_newline_n",
        "WHERE regexp_replace(col_text, 'o.o', '$', 'n') = E'mo\\no'",
        "'sn'::\"text\")",
    ),
    # Unsupported cases should still work, but no pushdown phrase
    ("regexp_like_newline", "WHERE regexp_like(col_text, 'o.o')", ""),
    ("regexp_like_flags", "WHERE regexp_like(col_text, 'O.O', 'i')", ""),
    ("regexp_replace", "WHERE regexp_replace(col_text, 'o', '$', 3) = 'mo$'", ""),
    (
        "regexp_replace",
        "WHERE regexp_replace(col_text, 'o', '$', 1, 1, 'g') = 'm$o'",
        "",
    ),
    (
        "varchar_lt",
        "WHERE col_varchar < 'abc'::varchar",
        'WHERE (("col_varchar")::"text" < (\'abc\'::character varying)::"text")',
    ),
    (
        "varchar_le",
        "WHERE col_varchar <= 'def'::varchar",
        'WHERE (("col_varchar")::"text" <= (\'def\'::character varying)::"text")',
    ),
    (
        "varchar_gt",
        "WHERE col_varchar > 'ghi'::varchar",
        'WHERE (("col_varchar")::"text" > (\'ghi\'::character varying)::"text")',
    ),
    (
        "varchar_ge",
        "WHERE col_varchar >= 'jkl'::varchar",
        'WHERE (("col_varchar")::"text" >= (\'jkl\'::character varying)::"text")',
    ),
    (
        "varchareq",
        "WHERE col_varchar = 'moo'::varchar",
        'WHERE (("col_varchar")::"text" = (\'moo\'::character varying)::"text")',
    ),
    (
        "varcharne",
        "WHERE col_varchar <> 'pqr'::varchar",
        'WHERE (("col_varchar")::"text" <> (\'pqr\'::character varying)::"text")',
    ),
    ("varcharlike", "WHERE col_varchar LIKE '%m%'", "~~"),
    ("varcharnlike", "WHERE col_varchar NOT LIKE '%q%'", "!~~"),
    ("varchariclike", "WHERE col_varchar ILIKE '%M%'", "~~*"),
    ("varcharicnlike", "WHERE col_varchar NOT ILIKE '%Q%'", "!~~*"),
]


# Use the first element of each tuple for the ids parameter by extracting it with a list comprehension
@pytest.mark.parametrize(
    "test_id, operator_expression, expected_expression",
    test_cases,
    ids=[test_case[0] for test_case in test_cases],
)
def test_text_comparison_operator_pushdown(
    create_test_text_comparison_operator_pushdown_table,
    pg_conn,
    test_id,
    operator_expression,
    expected_expression,
):
    query = (
        "SELECT * FROM test_text_comparison_operator_pushdown.tbl "
        + operator_expression
    )
    assert_remote_query_contains_expression(query, expected_expression, pg_conn)
    assert_query_results_on_tables(
        query,
        pg_conn,
        ["test_text_comparison_operator_pushdown.tbl"],
        ["test_text_comparison_operator_pushdown.heap_tbl"],
    )


def test_name_column_query_pushdown(
    create_test_text_comparison_operator_pushdown_table, pg_conn
):
    query = "SELECT col_name FROM test_text_comparison_operator_pushdown.tbl"
    explain = "EXPLAIN (ANALYZE, VERBOSE, format " "JSON" ") " + query
    explain_result = perform_query_on_cursor(explain, pg_conn)[0]
    print(explain_result)
    assert f"Custom Plan Provider" in str(explain_result)
    assert f"Query Pushdown" in str(explain_result)


# A backslash in a LIKE pattern escapes the next character. Only a constant
# pattern without one keeps the operator.
like_escape_test_cases = [
    (
        "like",
        r"col_text LIKE 'a\_c'",
        r"""WHERE "like_escape"("col_text", 'a\_c'::"text", '\'::"text")""",
    ),
    (
        "not_like",
        r"col_text NOT LIKE 'a\_c'",
        r"""WHERE (NOT "like_escape"("col_text", 'a\_c'::"text", '\'::"text"))""",
    ),
    (
        "ilike",
        r"col_text ILIKE 'A\_C'",
        r"""WHERE "ilike_escape"("col_text", 'A\_C'::"text", '\'::"text")""",
    ),
    (
        "not_ilike",
        r"col_text NOT ILIKE 'A\_C'",
        r"""WHERE (NOT "ilike_escape"("col_text", 'A\_C'::"text", '\'::"text"))""",
    ),
    ("like_percent", r"col_text LIKE 'a\%c'", 'WHERE "like_escape"('),
    ("like_backslash", r"col_text LIKE 'a\\bc'", 'WHERE "like_escape"('),
    ("like_backslash_prefix", r"col_text LIKE 'C:\\%'", 'WHERE "like_escape"('),
    ("like_escape_clause", "col_text LIKE 'a#_c' ESCAPE '#'", 'WHERE "like_escape"('),
    (
        "like_column",
        "col_text LIKE col_pattern",
        r"""WHERE "like_escape"("col_text", "col_pattern", '\'::"text")""",
    ),
    ("like_null_column", "(col_text LIKE col_pattern) IS NULL", '"like_escape"('),
    ("like_null", "(col_text LIKE NULL) IS NULL", None),
    (
        "bpchar_like",
        r"col_char LIKE 'a\_c'",
        r"""WHERE "like_escape"("col_char", 'a\_c'::"text", '\'::"text")""",
    ),
    (
        "bpchar_not_ilike",
        r"col_char NOT ILIKE 'A\_C'",
        'WHERE (NOT "ilike_escape"("col_char"',
    ),
    ("bpchar_padded", r"col_char LIKE 'a\_ '", 'WHERE "like_escape"("col_char"'),
    (
        "struct_field_like",
        r"(col_struct).f LIKE 'a\_c'",
        'WHERE "like_escape"(("col_struct")."f"',
    ),
    (
        "struct_field_not_ilike",
        r"(col_struct).f NOT ILIKE 'A\_C'",
        'WHERE (NOT "ilike_escape"(("col_struct")."f"',
    ),
    (
        "struct_field_regex",
        "(col_struct).f ~ 'b'",
        'WHERE "lake_regexp_matches"(("col_struct")."f"',
    ),
    (
        "struct_field_like_no_backslash",
        "(col_struct).f LIKE 'a_c%'",
        """WHERE (("col_struct")."f" ~~ 'a_c%'::"text")""",
    ),
    (
        "like_no_backslash",
        "col_text LIKE 'a_c'",
        """WHERE ("col_text" ~~ 'a_c'::"text")""",
    ),
    (
        "not_ilike_no_backslash",
        "col_text NOT ILIKE 'A_C'",
        """WHERE ("col_text" !~~* 'A_C'::"text")""",
    ),
    (
        "like_no_backslash_varchar",
        "col_text LIKE 'a_c'::varchar",
        """WHERE ("col_text" ~~ """,
    ),
]


@pytest.mark.parametrize("table", ["parquet", "iceberg"])
@pytest.mark.parametrize("pushdown", ["on", "off"])
@pytest.mark.parametrize(
    "test_id, condition, expected_expression",
    like_escape_test_cases,
    ids=[test_case[0] for test_case in like_escape_test_cases],
)
def test_like_escape_pushdown(
    like_escape_tables,
    pg_conn,
    table,
    pushdown,
    test_id,
    condition,
    expected_expression,
):
    run_command(
        f"SET LOCAL pg_lake_table.enable_full_query_pushdown TO {pushdown}", pg_conn
    )
    query = f"SELECT id FROM like_escape.{table} WHERE {condition}"
    if expected_expression is None:
        assert_remote_query_not_contains_expression(query, '"like_escape"(', pg_conn)
    else:
        assert_remote_query_contains_expression(query, expected_expression, pg_conn)
    assert_query_results_on_tables(
        query, pg_conn, [f"like_escape.{table}"], ["like_escape.heap"]
    )


# DuckDB picks the operator or the function when it has the parameter values
@pytest.mark.parametrize("table", ["parquet", "iceberg"])
@pytest.mark.parametrize("pushdown", ["on", "off"])
@pytest.mark.parametrize(
    "types, pattern, expected_pattern, values, expected_filter",
    [
        (
            "text",
            "$1",
            '($1)::"text"',
            ["'abc%'", r"'a\_c'", "NULL"],
            "col_text>='abc' AND col_text<'abd'",
        ),
        (
            "text, text",
            "$1 || $2",
            '(($1)::"text" || ($2)::"text")',
            ["'ab', '%'", r"'a\', '_c'", "'a', NULL"],
            "col_text>='ab' AND col_text<'ac'",
        ),
    ],
    ids=["parameter", "concatenation"],
)
def test_like_escape_parameter_pushdown(
    like_escape_tables,
    pg_conn,
    table,
    pushdown,
    types,
    pattern,
    expected_pattern,
    values,
    expected_filter,
):
    # an aggregate returns a row for the NULL pattern too
    run_command(
        f"""
        SET LOCAL pg_lake_table.enable_full_query_pushdown TO {pushdown};
        SET LOCAL plan_cache_mode TO force_generic_plan;
        PREPARE like_escape_heap({types}) AS
            SELECT count(*), min(id), max(id) FROM like_escape.heap
            WHERE col_text LIKE {pattern};
        PREPARE like_escape_{table}({types}) AS
            SELECT count(*), min(id), max(id) FROM like_escape.{table}
            WHERE col_text LIKE {pattern};
        """,
        pg_conn,
    )

    for value in values:
        query = f"EXECUTE like_escape_{table}({value})"
        assert_remote_query_contains_expression(
            query,
            rf"""WHEN (0 < "strpos"({expected_pattern}, '\'::"text")) THEN "like_escape"(""",
            pg_conn,
        )
        assert_query_results_on_tables(
            query, pg_conn, [f"like_escape_{table}"], ["like_escape_heap"]
        )

    # without a backslash the pattern is still a range filter
    plan = run_query(
        f"EXPLAIN (ANALYZE, VERBOSE) EXECUTE like_escape_{table}({values[0]})", pg_conn
    )
    assert f"Filters: {expected_filter}" in "\n".join(row[0] for row in plan)


# a CASE would run the subquery twice
def test_like_escape_subquery_pushdown(like_escape_tables, pg_conn):
    run_command(
        """
        SET LOCAL plan_cache_mode TO force_generic_plan;
        PREPARE like_escape_heap(text) AS SELECT count(*) FROM like_escape.heap
            WHERE (SELECT max(col_text) FROM like_escape.heap) LIKE $1;
        PREPARE like_escape_iceberg(text) AS SELECT count(*) FROM like_escape.iceberg
            WHERE (SELECT max(col_text) FROM like_escape.iceberg) LIKE $1;
        """,
        pg_conn,
    )
    query = r"EXECUTE like_escape_iceberg('nul\l')"
    assert_remote_query_contains_expression(query, '"like_escape"((', pg_conn)
    assert_remote_query_not_contains_expression(query, "CASE", pg_conn)
    assert_query_results_on_tables(
        query, pg_conn, ["like_escape_iceberg"], ["like_escape_heap"]
    )


# DuckDB reads backslashes as is, whatever the setting is in PostgreSQL
@pytest.mark.parametrize("pushdown", ["on", "off"])
@pytest.mark.parametrize("pattern", ["col_pattern", r"E'a\\_c'"])
def test_like_escape_nonstandard_strings(
    like_escape_tables, pg_conn, pushdown, pattern
):
    if get_pg_version_num(pg_conn) >= 190000:
        pytest.skip("standard_conforming_strings is always on in PostgreSQL 19")

    run_command(
        f"""
        SET LOCAL pg_lake_table.enable_full_query_pushdown TO {pushdown};
        SET LOCAL standard_conforming_strings TO off;
        """,
        pg_conn,
    )
    query = f"SELECT id FROM like_escape.iceberg WHERE col_text LIKE {pattern}"
    assert_remote_query_contains_expression(query, r""", '\'::"text")""", pg_conn)
    assert_query_results_on_tables(
        query, pg_conn, ["like_escape.iceberg"], ["like_escape.heap"]
    )


@pytest.fixture
def like_escape_tables(create_like_escape_tables, pg_conn):
    yield

    pg_conn.rollback()
    run_command("DEALLOCATE ALL", pg_conn)
    pg_conn.commit()


@pytest.fixture(scope="module")
def create_like_escape_tables(pg_conn, s3, extension):
    location = f"s3://{TEST_BUCKET}/create_like_escape_tables"
    run_command(
        rf"""
        CREATE SCHEMA like_escape;
        CREATE TYPE like_escape.composite AS (f text);
        CREATE TABLE like_escape.heap (
            id int, col_text text, col_char char(3), col_pattern text,
            col_struct like_escape.composite
        );
        INSERT INTO like_escape.heap VALUES
            (1, 'a_c', 'a_c', 'a\_c', ROW('a_c')),
            (2, 'abc', 'abc', 'a\_c', ROW('abc')),
            (3, 'a%c', 'a%c', 'a\%c', ROW('a%c')),
            (4, 'a\bc', 'a\b', 'a\\bc', ROW('a\bc')),
            (5, 'C:\temp', 'C:\', 'C:\\%', ROW('C:\temp')),
            (6, 'null', 'a_', NULL, NULL);

        COPY like_escape.heap TO '{location}/data.parquet';
        CREATE FOREIGN TABLE like_escape.parquet (
            id int, col_text text, col_char char(3), col_pattern text,
            col_struct like_escape.composite
        ) SERVER pg_lake OPTIONS (path '{location}/data.parquet');

        CREATE TABLE like_escape.iceberg (
            id int, col_text text, col_char char(3), col_pattern text,
            col_struct like_escape.composite
        ) USING iceberg WITH (location = '{location}/iceberg/');
        INSERT INTO like_escape.iceberg SELECT * FROM like_escape.heap;
        """,
        pg_conn,
    )
    pg_conn.commit()

    yield

    pg_conn.rollback()
    run_command("DROP SCHEMA like_escape CASCADE", pg_conn)
    pg_conn.commit()


# create the table on both Postgres
@pytest.fixture(scope="module")
def create_test_text_comparison_operator_pushdown_table(pg_conn, s3, extension):

    url = f"s3://{TEST_BUCKET}/create_test_text_comparison_operator_pushdown_table/data.parquet"
    run_command(
        f"""
			COPY (
					SELECT NULL::text as col_text, NULL::name as col_name, NULL::varchar as col_varchar, NULL::char
						UNION ALL
                    SELECT ''::text as col_text, ''::name as col_name, ''::varchar as col_varchar, ''::char as col_char
					 	UNION ALL
                    SELECT 'test'::text as col_text, 'test'::name as col_name, 'test'::varchar as col_varchar, 's'::char
                        UNION ALL
                    SELECT 'moo'::text as col_text, 'moo'::name as col_name, 'moo'::varchar as col_varchar, 'e'::char
                        UNION ALL
                    SELECT E'mo\\no'::text as col_text, E'mo\\no'::name as col_name, E'mo\\no'::varchar as col_varchar, 'n'::char
                        UNION ALL
                    SELECT 'true'::text as col_text, 'true'::name as col_name, 'true'::varchar as col_varchar, 't'::char
				) TO '{url}' WITH (FORMAT 'parquet');
		""",
        pg_conn,
    )
    pg_conn.commit()

    # Create a table with 2 columns on the fdw
    run_command(
        """
	            CREATE SCHEMA test_text_comparison_operator_pushdown;
	            CREATE FOREIGN TABLE test_text_comparison_operator_pushdown.tbl
	            (
	            	col_text text,
	            	col_name name,
	            	col_varchar varchar,
                    col_char char
	            ) SERVER pg_lake OPTIONS (format 'parquet', path '{}');
	            """.format(
            url
        ),
        pg_conn,
    )

    pg_conn.commit()

    # Create a table with 2 columns on the fdw
    run_command(
        """
	            CREATE TABLE test_text_comparison_operator_pushdown.heap_tbl
				(
                    col_text text,
                    col_name name,
                    col_varchar varchar,
                    col_char char
	            );
	            COPY test_text_comparison_operator_pushdown.heap_tbl FROM '{}';
	            """.format(
            url
        ),
        pg_conn,
    )

    pg_conn.commit()

    yield

    run_command("DROP SCHEMA test_text_comparison_operator_pushdown CASCADE", pg_conn)
    pg_conn.commit()
