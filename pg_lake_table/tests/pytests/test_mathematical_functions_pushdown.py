import pytest
import psycopg2
import time
import duckdb
import math
import datetime
import json
from decimal import *
from utils_pytest import *

# Using pytest's parametrize decorator to specify different test cases for operator expressions
# Each tuple in the list represents a specific test case with the SQL operator expression and
# the expected expression to assert, followed by a comment indicating the test procedure name.
import pytest

test_agg_cases = [
    ("abs(col_int2)", "WHERE abs(col_int2) > 0", '"abs"("col_int2")', True),
    ("abs(col_int4)", "WHERE abs(col_int4) > 0", '"abs"("col_int4")', True),
    ("abs(col_int8)", "WHERE abs(col_int8) > 0", '"abs"("col_int8")', True),
    ("abs(col_float)", "WHERE abs(col_float) > 0", '"abs"("col_float")', True),
    ("abs(double precision)", "WHERE abs(col_double) > 0", '"abs"("col_double")', True),
    ("abs(numeric)", "WHERE abs(col_numeric) > 0", '"abs"("col_numeric")', True),
    (
        "abs(numeric_3_1)",
        "WHERE abs(col_numeric_1) > 0",
        '"abs"("col_numeric_1")',
        True,
    ),
    ("abs(real)", "WHERE abs(col_real) > 0", '"abs"("col_real")', True),
    ("cbrt", "WHERE cbrt(col_double) > 0", '"cbrt"(', True),
    ("ceil(double)", "WHERE ceil(col_double) > 1", '"ceil"(', True),
    ("ceil(numeric)", "WHERE ceil(col_numeric) > 1", '"ceil"(', True),
    ("ceiling(double)", "WHERE ceiling(col_double) > 1", '"ceiling"(', True),
    ("ceiling(numeric)", "WHERE ceiling(col_numeric) > 1", '"ceiling"(', True),
    ("degrees", "WHERE degrees(col_double) > 1", '"degrees"(', True),
    ("div", "WHERE div(col_numeric,2) = 0", '"fdiv"(', False),
    # ("exp", "WHERE exp(col_double) > 1", '"exp"(', True),
    # ("exp", "WHERE exp(col_numeric) > 1", '"exp"(', True),
    ("floor(double)", "WHERE floor(col_double) > 0", '"floor"(', True),
    ("floor(numeric)", "WHERE floor(col_numeric) > 0", '"floor"(', True),
    ("log(double)", "WHERE col_double > 0 and log(col_double) > 0", '"log"(', True),
    ("log(numeric)", "WHERE col_numeric > 0 and log(col_numeric) > 0", '"log"(', True),
    (
        "log10(double)",
        "WHERE col_double > 0 and log10(col_double) > 0",
        '"log10"(',
        True,
    ),
    (
        "log10(numeric)",
        "WHERE col_numeric > 0 and log10(col_numeric) > 0",
        '"log10"(',
        True,
    ),
    ("ln(double)", "WHERE col_double > 0 and ln(col_double) > 0", '"ln"(', True),
    ("ln(numeric)", "WHERE col_numeric > 0 and ln(col_numeric) > 0", '"ln"(', True),
    ("mod", "WHERE mod(col_numeric, 3) > 0", '"fmod"(', False),
    ("pi", "WHERE col_numeric * pi() > 0", '"pi"(', True),
    ("power(double)", "WHERE power(col_double, 2) > 0", '"power"(', True),
    ("power(numeric)", "WHERE power(col_numeric, 2) > 0", '"power"(', True),
    ("radians", "WHERE radians(col_double) > 0", '"radians"(', True),
    ("round(col_int2)", "WHERE round(col_int2) > 0", '"round"(', True),
    ("round(col_int4)", "WHERE round(col_int4) > 0", '"round"(', True),
    ("round(col_int8)", "WHERE round(col_int8) > 0", '"round"(', True),
    ("round(col_float)", "WHERE round(col_float) > 0", '"round"(', True),
    ("round(double precision)", "WHERE round(col_double) > 0", '"round"(', True),
    ("round(numeric)", "WHERE round(col_numeric) > 0", '"round"(', True),
    ("round(numeric_3_1)", "WHERE round(col_numeric_1) > 0", '"round"(', True),
    ("round(real)", "WHERE round(col_real) > 0", '"round"(', True),
    ("round(col_int2)", "WHERE round(col_int2, 5) > 0", '"round"(', True),
    ("round(col_int4)", "WHERE round(col_int4, -5) > 0", '"round"(', True),
    ("round(col_int8)", "WHERE round(col_int8, 5) > 0", '"round"(', True),
    ("round(numeric)", "WHERE round(col_numeric, 5) > 0", '"round"(', True),
    ("round(numeric_3_1)", "WHERE round(col_numeric_1, -1) <= 0", '"round"(', True),
    ("round(real)", "WHERE round(col_real::numeric, 10) > 0", '"round"(', True),
    ("round(col_float)", "WHERE round(col_float::numeric, 5) > 0", '"round"(', True),
    (
        "round(double precision)",
        "WHERE round(col_double::numeric, 5) > 0",
        '"round"(',
        True,
    ),
    ("sqrt(double)", "WHERE col_double > 0 and sqrt(col_double) > 0", '"sqrt"(', True),
    (
        "sqrt(numeric)",
        "WHERE col_double > 0 and sqrt(col_numeric) > 0",
        '"sqrt"(',
        True,
    ),
    ("trunc(double)", "WHERE trunc(col_double) = 1.0", '"trunc"(', True),
    ("trunc(numeric)", "WHERE trunc(col_numeric) = 1.0", '"trunc"(', True),
    (
        "to_hex(col_int4)",
        "WHERE to_hex(col_int4) = to_hex(col_int4)",
        '"lower"("to_hex"(',
        True,
    ),
    (
        "to_hex(col_int8)",
        "WHERE to_hex(col_int8) = to_hex(col_int8)",
        '"lower"("to_hex"(',
        True,
    ),
    # Trigonometry operators, input must be in the range [-1,1]
    (
        "acos",
        "WHERE abs(col_double)<1 and abs(acos(col_double) - 0.988432) < 0.001",
        '"acos"(',
        True,
    ),
    (
        "acosd",
        "WHERE abs(col_double)<1 and abs(acosd(col_double) - 56.63298) < 0.001",
        '"degrees"("acos"(',
        True,
    ),
    (
        "asin",
        "WHERE abs(col_double)<1 and abs(asin(col_double) - 0.582364) < 0.001",
        '"asin"(',
        True,
    ),
    (
        "asind",
        "WHERE abs(col_double)<1 and abs(asind(col_double) - 33.36701) < 0.001",
        '"degrees"("asin"(',
        True,
    ),
    (
        "atan",
        "WHERE abs(atan(col_double) - 0.5028432) < 0.001",
        '"atan"(',
        True,
    ),
    (
        "atand",
        "WHERE abs(atand(col_double) - 28.81079) < 0.001",
        '"degrees"("atan"(',
        True,
    ),
    (
        "atan2",
        "WHERE abs(atan2(col_double, 1) - 0.5028432) < 0.001",
        '"atan2"(',
        True,
    ),
    (
        "atan2d",
        "WHERE abs(atan2d(col_double, 1) - 28.810793) < 0.001",
        '"degrees"("atan2"(',
        True,
    ),
    ("cos", "WHERE abs(cos(col_double) - 0.8525245) < 0.001", '"cos"(', True),
    (
        "cosd",
        "WHERE abs(cosd(col_double) - 0.999953) < 0.001",
        '"cos"("radians"(',
        True,
    ),
    ("sin", "WHERE abs(sin(col_double) - 0.522687) < 0.001", '"sin"(', True),
    (
        "sind",
        "WHERE abs(sind(col_double) - 0.00959) < 0.001",
        '"sin"("radians"(',
        True,
    ),
    ("tan", "WHERE abs(tan(col_double) - 0.61310) < 0.001", '"tan"(', True),
    (
        "tand",
        "WHERE abs(tand(col_double) - 0.00959) < 0.001",
        '"tan"("radians"(',
        True,
    ),
    (
        "sinh",
        "WHERE abs(sinh(col_double) - 0.5781516) < 0.001",
        '"sinh"(',
        True,
    ),
    (
        "asinh",
        "WHERE col_double > 1 and abs(asinh(col_double) - 0.9503469) < 0.001",
        '"asinh"(',
        True,
    ),
    (
        "cosh",
        "WHERE abs(cosh(col_double) - 1.1551014) < 0.001",
        '"cosh"(',
        True,
    ),
    (
        "acosh",
        "WHERE col_double > 1 and abs(acosh(col_double) - 0.4435682) < 0.001",
        '"acosh_pg"(',
        True,
    ),
    (
        "tanh",
        "WHERE abs(tanh(col_double) - 0.5005202) < 0.001",
        '"tanh"(',
        True,
    ),
    (
        "atanh",
        "WHERE abs(col_double)<1 and abs(atanh(col_double) - 0.6183813) < 0.001",
        '"atanh_pg"(',
        True,
    ),
    (
        "sign(double precision)",
        "WHERE sign(col_double) >= 0",
        '"sign"(',
        True,
    ),
]


# Use the first element of each tuple for the ids parameter by extracting it with a list comprehension
@pytest.mark.parametrize(
    "test_id, func_expression, expected_expression, expect_pushdown",
    test_agg_cases,
    ids=[ids_list[0] for ids_list in test_agg_cases],
)
def test_math_pushdown(
    create_math_pushdown_table,
    pg_conn,
    test_id,
    func_expression,
    expected_expression,
    expect_pushdown,
):
    query = "SELECT * FROM math_f_pushdowntbl " + func_expression

    if expect_pushdown:
        assert_remote_query_contains_expression(query, expected_expression, pg_conn)

    assert_query_results_on_tables(
        query, pg_conn, ["math_f_pushdowntbl"], ["math_f_pushdown_heap"]
    )


def test_numeric_div_mod_matches_heap(pg_conn, s3, extension):
    try:
        run_command(
            """
            CREATE SCHEMA numeric_div_mod;
            CREATE TABLE numeric_div_mod.heap_data (
                id integer, n numeric(20, 4), m numeric(20, 4)
            );
            INSERT INTO numeric_div_mod.heap_data VALUES
                (1, -7, 2),
                (2, 7, -2),
                (3, -2.5, 3),
                (4, 5.5, 2),
                (5, 123456789012345.6789, 10);
            CREATE TABLE numeric_div_mod.iceberg_data
                (LIKE numeric_div_mod.heap_data) USING iceberg;
            INSERT INTO numeric_div_mod.iceberg_data
                SELECT * FROM numeric_div_mod.heap_data;
            """,
            pg_conn,
        )
        pg_conn.commit()

        for query in (
            "SELECT id, div(n, m)::text, mod(n, m)::text "
            "FROM numeric_div_mod.iceberg_data ORDER BY id",
            "SELECT id FROM numeric_div_mod.iceberg_data "
            "WHERE div(n, m) = -3 ORDER BY id",
            "SELECT id FROM numeric_div_mod.iceberg_data "
            "WHERE mod(n, m) < 0 ORDER BY id",
        ):
            assert_query_results_on_tables(
                query,
                pg_conn,
                ["numeric_div_mod.iceberg_data"],
                ["numeric_div_mod.heap_data"],
            )
    finally:
        pg_conn.rollback()
        run_command("DROP SCHEMA IF EXISTS numeric_div_mod CASCADE", pg_conn)
        pg_conn.commit()


# create the table on both Postgres
@pytest.fixture(scope="module")
def create_math_pushdown_table(pg_conn, s3, extension):

    url = f"s3://{TEST_BUCKET}/create_math_pushdown_table/data.parquet"
    run_command(
        f"""
			COPY (
					SELECT NULL::smallint as c1, NULL::int as c2 , NULL::bigint as c3, NULL::float as c4, NULL::double precision as c5, NULL::real as c9, NULL::real as c10,  NULL::real as c11
						UNION ALL
					SELECT 1, 1, 1, 1.1, 1.1,  1.1, 1.1, 1.1
					 	UNION ALL
					SELECT -1, -1, -100, -1.1, -0.1,  2.2, 2.2, 2.2
						UNION ALL
					SELECT -1, -1, -100, -1.1, 0.55,  2.2, 2.2, 2.2
						UNION ALL
					SELECT 1561, 223123, -100123, -111.111111, -12222.1222222, 21231.2123123, 4534652.2456456, 4.2
				) TO '{url}' WITH (FORMAT 'parquet');
		""",
        pg_conn,
    )
    pg_conn.commit()

    # Create a table with 2 columns on the fdw
    run_command(
        """
	            CREATE SCHEMA math_f_pushdown;
	            CREATE FOREIGN TABLE math_f_pushdowntbl
	            (
	            	col_int2 smallint,
	            	col_int4 int,
	            	col_int8 bigint,
                    col_float float,
                    col_double double precision,
                    col_real real,
                    col_numeric numeric,
					col_numeric_1 NUMERIC(3, 1)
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
	            CREATE TABLE math_f_pushdown_heap
				(
					col_int2 smallint,
					col_int4 int,
					col_int8 bigint,
                    col_float float,
                    col_double double precision,
                    col_real real,
                    col_numeric numeric,
                    col_numeric_1 NUMERIC(3, 1)
	            );
	            COPY math_f_pushdown_heap FROM '{}';
	            """.format(
            url
        ),
        pg_conn,
    )

    pg_conn.commit()

    yield

    run_command("DROP SCHEMA math_f_pushdown CASCADE", pg_conn)
    pg_conn.commit()


@pytest.fixture(scope="module")
def create_hyperbolic_values_table(pg_conn, s3, extension):
    url = f"s3://{TEST_BUCKET}/hyperbolic_values_test/data.parquet"
    run_command(
        f"""
        COPY (
            SELECT NULL::double precision AS col_val
            UNION ALL SELECT 0.0::double precision
            UNION ALL SELECT '-0.0'::double precision
            UNION ALL SELECT 0.01::double precision
            UNION ALL SELECT -0.01::double precision
            UNION ALL SELECT 0.5::double precision
            UNION ALL SELECT -0.5::double precision
            UNION ALL SELECT 1.0::double precision
            UNION ALL SELECT -1.0::double precision
            UNION ALL SELECT 1.25::double precision
            UNION ALL SELECT -1.25::double precision
            UNION ALL SELECT 2.5::double precision
            UNION ALL SELECT -2.5::double precision
            UNION ALL SELECT 'infinity'::double precision
            UNION ALL SELECT '-infinity'::double precision
            UNION ALL SELECT 'nan'::double precision
            UNION ALL SELECT '1e-320'::double precision
            UNION ALL SELECT '-1e-320'::double precision
        ) TO '{url}' WITH (FORMAT 'parquet');
        """,
        pg_conn,
    )
    pg_conn.commit()

    run_command(
        f"""
        CREATE SCHEMA hyperbolic_vals;
        CREATE FOREIGN TABLE hyperbolic_vals.fdw_tbl (col_val double precision)
        SERVER pg_lake OPTIONS (format 'parquet', path '{url}');
        CREATE TABLE hyperbolic_vals.heap_tbl (col_val double precision);
        COPY hyperbolic_vals.heap_tbl FROM '{url}';
        """,
        pg_conn,
    )
    pg_conn.commit()

    yield

    run_command("DROP SCHEMA hyperbolic_vals CASCADE", pg_conn)
    pg_conn.commit()


@pytest.mark.parametrize(
    "func, expected_expression",
    [
        ("sinh", '"sinh"('),
        ("cosh", '"cosh"('),
        ("tanh", '"tanh"('),
    ],
)
def test_hyperbolic_functions_specific_values(
    create_hyperbolic_values_table, pg_conn, func, expected_expression
):
    """Verify sinh/cosh/tanh pushdown returns same results as Postgres for
    -2.5, -1.25, -1, -0.5, -0.01, -0.0, 0, 0.01, 0.5, 1, 1.25, 2.5, inf, -inf, nan, NULL.

    Uses assert_table_contents_match (EXCEPT ALL) rather than the tolerance-based
    helper so that inf/nan rows compare correctly (inf-inf and nan-nan are nan, which
    the tolerance check misreads as a mismatch).
    """
    query = f"SELECT {func}(col_val) FROM hyperbolic_vals.fdw_tbl"
    assert_remote_query_contains_expression(query, expected_expression, pg_conn)
    assert_table_contents_match(
        pg_conn,
        f"(SELECT {func}(col_val) FROM hyperbolic_vals.fdw_tbl) fdw",
        f"(SELECT {func}(col_val) FROM hyperbolic_vals.heap_tbl) heap",
    )


def test_sign_float8_pushdown(create_hyperbolic_values_table, pg_conn):
    """Push down sign(float8) and match Postgres on IEEE specials.

    Covers positive/negative finite values, +/-0, NULL, +/-infinity, and NaN
    (both engines return 0 for NaN). Also checks an FDW predicate with full
    query pushdown off.
    """
    select_query = "SELECT sign(col_val) AS sign_val FROM {table}"
    pushed_query = select_query.format(table="hyperbolic_vals.fdw_tbl")
    assert_query_pushdownable(pushed_query, pg_conn)
    assert_remote_query_contains_expression(pushed_query, '"sign"(', pg_conn)

    # Compare the pushed query's own rows with Postgres. Wrapping both sides in
    # EXCEPT ALL would run sign() in Postgres on the foreign table side.
    pushed_rows = run_query(pushed_query, pg_conn)
    heap_rows = run_query(
        select_query.format(table="hyperbolic_vals.heap_tbl"), pg_conn
    )
    # sign() never returns NaN, so sorting the values is well defined.
    float_key = lambda value: (value is None, value or 0.0)
    assert all(
        isinstance(row["sign_val"], float) or row["sign_val"] is None
        for row in pushed_rows
    )
    assert sorted((row["sign_val"] for row in pushed_rows), key=float_key) == sorted(
        (row["sign_val"] for row in heap_rows), key=float_key
    )

    run_command(
        "SET pg_lake_table.enable_full_query_pushdown TO false;",
        pg_conn,
    )
    try:
        predicate_query = (
            "SELECT col_val FROM hyperbolic_vals.fdw_tbl WHERE sign(col_val) = 1"
        )
        assert_query_not_pushdownable(predicate_query, pg_conn)
        assert_remote_query_contains_expression(predicate_query, '"sign"(', pg_conn)
        assert_table_contents_match(
            pg_conn,
            "(SELECT col_val FROM hyperbolic_vals.fdw_tbl "
            "WHERE sign(col_val) = 1) fdw",
            "(SELECT col_val FROM hyperbolic_vals.heap_tbl "
            "WHERE sign(col_val) = 1) heap",
        )
    finally:
        run_command("RESET pg_lake_table.enable_full_query_pushdown;", pg_conn)


def test_sign_float8_negated_zero_pushdown(create_hyperbolic_values_table, pg_conn):
    """Negating a pushed sign(float8) of zero must give -0, as in Postgres.

    sign() returns a float8 zero, so its negation is -0 and atan2(-0, -1) is
    -pi. An integer zero has no sign, which would turn both into 0 and pi.
    """
    select_query = (
        "SELECT -sign(col_val) AS neg_sign, "
        "atan2(-sign(col_val), -1) AS angle FROM {table}"
    )
    pushed_query = select_query.format(table="hyperbolic_vals.fdw_tbl")
    assert_query_pushdownable(pushed_query, pg_conn)
    assert_remote_query_contains_expression(pushed_query, '"sign"(', pg_conn)

    # Fetch each side on its own: a query joining both tables would not be
    # fully pushed, and Postgres would evaluate sign() for the foreign table.
    pushed_rows = run_query(pushed_query, pg_conn)
    heap_rows = run_query(
        select_query.format(table="hyperbolic_vals.heap_tbl"), pg_conn
    )

    # Python's == treats -0.0 and 0.0 as equal, so compare copysign as well.
    def row_values(row):
        neg_sign = row["neg_sign"]
        zero_sign = None if neg_sign is None else math.copysign(1.0, neg_sign)
        return (
            neg_sign is None,
            neg_sign or 0.0,
            zero_sign or 0.0,
            row["angle"] or 0.0,
        )

    assert sorted(map(row_values, pushed_rows)) == sorted(map(row_values, heap_rows))


@pytest.fixture(scope="module")
def create_to_hex_values_table(pg_conn, s3, extension):
    url = f"s3://{TEST_BUCKET}/to_hex_values_test/data.parquet"
    run_command(
        f"""
        COPY (
            SELECT NULL::int4 AS col_int4, NULL::int8 AS col_int8
            UNION ALL SELECT 0, 0
            UNION ALL SELECT 1, 1
            UNION ALL SELECT -1, -1
            UNION ALL SELECT 15, 15
            UNION ALL SELECT 16, 16
            UNION ALL SELECT 255, 255
            UNION ALL SELECT 256, 256
            UNION ALL SELECT -2147483648, -9223372036854775808
            UNION ALL SELECT 2147483647, 9223372036854775807
        ) TO '{url}' WITH (FORMAT 'parquet');
        """,
        pg_conn,
    )
    pg_conn.commit()

    run_command(
        f"""
        CREATE SCHEMA to_hex_vals;
        CREATE FOREIGN TABLE to_hex_vals.fdw_tbl (col_int4 int4, col_int8 int8)
        SERVER pg_lake OPTIONS (format 'parquet', path '{url}');
        CREATE TABLE to_hex_vals.heap_tbl (col_int4 int4, col_int8 int8);
        COPY to_hex_vals.heap_tbl FROM '{url}';
        """,
        pg_conn,
    )
    pg_conn.commit()

    yield

    run_command("DROP SCHEMA to_hex_vals CASCADE", pg_conn)
    pg_conn.commit()


@pytest.mark.parametrize(
    "col",
    ["col_int4", "col_int8"],
)
def test_to_hex_specific_values(create_to_hex_values_table, pg_conn, col):
    """Verify to_hex(int4)/to_hex(int8) pushdown returns the same results as
    Postgres for NULL, 0, 1, -1, the values either side of the nibble and byte
    boundaries (15/16, 255/256), and both the int4 and int8 extremes.

    Covers the two correctness fixes the pushdown rewrite applies: DuckDB's
    to_hex() is uppercase where Postgres's is lowercase, and DuckDB has no
    INTEGER overload so an int4 argument is otherwise sign-extended to
    BIGINT rather than zero-extended as Postgres does.
    """
    query = f"SELECT to_hex({col}) FROM to_hex_vals.fdw_tbl"
    assert_remote_query_contains_expression(query, '"lower"("to_hex"(', pg_conn)
    assert_table_contents_match(
        pg_conn,
        f"(SELECT to_hex({col}) FROM to_hex_vals.fdw_tbl) fdw",
        f"(SELECT to_hex({col}) FROM to_hex_vals.heap_tbl) heap",
    )
