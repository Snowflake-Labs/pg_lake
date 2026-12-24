import psycopg2
import pytest
from utils_pytest import *

# DuckDB writes and reads lists, structs and maps as text in another format
# than PostgreSQL, so these casts have to run in PostgreSQL
QUERIES = [
    "SELECT id, tags::text FROM {t}",
    "SELECT id, tags::varchar FROM {t}",
    "SELECT id FROM {t} WHERE tags::text = '{{1,2}}'",
    "SELECT id, pair::text FROM {t}",
    "SELECT id, m::text FROM {t}",
    "SELECT id FROM {t} WHERE 1 = ANY (tags_text::int[])",
    "SELECT id, (pair_text::text_cast.pair).b FROM {t}",
    # a DuckDB list can't hold a multi-dimensional array, or explicit bounds
    "SELECT id FROM {t} WHERE tags <> ('{{{{1,2}},{{3,4}}}}'::text)::int[]",
    "SELECT id FROM {t} WHERE tags <> ('[0:1]={{1,2}}'::text)::int[]",
    "SELECT id FROM {t} WHERE tags <> (('{{{{1}},' || '{{2}}}}')::text)::int[]",
    # a cast of a value with a stable function, such as another of these
    # casts, could only be checked for that when the scan starts
    "SELECT id FROM {t} WHERE tags <> ((ARRAY[[1,2],[3,4]])::text)::int[]",
    "SELECT id, ((ARRAY[[1,2],[3,4]])::text)::int[] FROM {t}",
    "SELECT id FROM {t} WHERE tags_text = (('{{1,2}}'::text)::int[])::text",
    "SELECT id FROM {t} WHERE tags = (('{{' || (current_date - current_date + 1) || ',2}}')::text)::int[]",
]

# casts that do not depend on the rows are computed in PostgreSQL when the
# scan starts, and the query is still pushed down; PostgreSQL does not fold
# them itself, since they are stable
COMPUTED_QUERIES = [
    "SELECT id, ARRAY[1, 2]::text FROM {t}",
    "SELECT id, ROW(1, 'y z')::text FROM {t}",
    "SELECT id FROM {t} WHERE id = ANY (('{{1,2}}'::text)::int[])",
    "SELECT id FROM {t} WHERE tags = ('{{1,2}}'::text)::int[]",
    "SELECT id FROM {t} WHERE id IN (SELECT id FROM {t} WHERE tags = ('{{1,2}}'::text)::int[])",
    "SELECT id FROM {t} WHERE id > 0 AND tags = ('{{1,2}}'::text)::int[]",
    "SELECT a.id FROM {t} a JOIN {t} b ON a.id = b.id AND b.tags = ('{{1,2}}'::text)::int[]",
    "WITH c AS (SELECT id, ARRAY[1, 2]::text AS a FROM {t}) SELECT id, a FROM c",
    "SELECT id, a FROM (SELECT id, ROW(1, 'y z')::text AS a FROM {t}) s",
    "SELECT id, CASE WHEN id = 1 THEN ('{{7}}'::text)::int[] END FROM {t}",
    # a value that fails is sent as an error that DuckDB raises only for a row
    # that reaches it, as PostgreSQL does
    "SELECT id, CASE WHEN id > 1000000000 THEN ('{{x}}'::text)::int[] END FROM {t}",
    "SELECT id FROM {t} WHERE CASE WHEN id > 1000000000 THEN 1 = ANY (('{{x}}'::text)::int[]) ELSE true END",
    "SELECT id, COALESCE(tags, ('{{x}}'::text)::int[]) FROM {t}",
    "SELECT id FROM {t} WHERE id > 1000000000 AND (('{{x}}'::text)::int[] || id) = '{{1}}'",
    "SELECT id FROM {t} WHERE id < 0 GROUP BY id HAVING (('{{x}}'::text)::int[] || id) = '{{1}}'",
    "SELECT id FROM {t} WHERE id IN (SELECT id FROM {t} WHERE false AND (('{{x}}'::text)::int[] || id) = '{{1}}')",
]

# DuckDB evaluates both arguments of an OR, and of an AND other than the ones
# at the top of a condition, where PostgreSQL might evaluate only one, so a
# cast in one runs on the rows
PARTIAL_QUERIES = [
    "SELECT id, id > 0 OR tags = ('{{x}}'::text)::int[] FROM {t}",
    "SELECT id, count(*) FILTER (WHERE id > 100 AND tags = ('{{x}}'::text)::int[]) FROM {t} GROUP BY id",
    "SELECT id FROM {t} WHERE id > 1 OR tags = ('{{1,2}}'::text)::int[]",
    "SELECT id FROM {t} WHERE id > 0 OR (('{{x}}'::text)::int[] || id) = '{{1}}'",
    "SELECT id FROM {t} WHERE (id > 1000000000 AND (('{{x}}'::text)::int[] || id) = '{{1}}') IS NOT TRUE",
    "SELECT id FROM {t} WHERE (id > 1000000000 AND (('{{x}}'::text)::int[] || id) = '{{1}}') = (id < 0)",
]


@pytest.fixture
def text_cast_tables(pg_conn, superuser_conn, s3, extension):
    uri = f"s3://{TEST_BUCKET}/text_cast/data.parquet"

    run_command("SELECT map_type.create('text', 'int')", superuser_conn)
    superuser_conn.commit()

    run_command(
        f"""
        CREATE SCHEMA text_cast;
        CREATE TYPE text_cast.pair AS (a int, b text);
        CREATE TABLE text_cast.heap (
            id int, tags int[], pair text_cast.pair, m map_type.key_text_val_int,
            tags_text text, pair_text text);
        INSERT INTO text_cast.heap VALUES
            (1, '{{1,2}}', (1, 'x'), ARRAY[('a', 10)]::map_type.key_text_val_int,
             '{{1,2}}', '(1,x)'),
            (2, '{{3}}', (2, 'y z'), ARRAY[('b', 20)]::map_type.key_text_val_int,
             '{{3}}', '(2,"y z")');
        COPY text_cast.heap TO '{uri}';
        CREATE FOREIGN TABLE text_cast.lake (
            id int, tags int[], pair text_cast.pair, m map_type.key_text_val_int,
            tags_text text, pair_text text)
            SERVER pg_lake OPTIONS (path '{uri}');
    """,
        pg_conn,
    )
    pg_conn.commit()

    yield

    pg_conn.rollback()
    run_command("DROP SCHEMA text_cast CASCADE", pg_conn)
    pg_conn.commit()


def compare_with_heap(query, conn, context):
    expected = run_query(query.format(t="text_cast.heap") + " ORDER BY id", conn)
    result = run_query(query.format(t="text_cast.lake") + " ORDER BY id", conn)
    assert result == expected, context


def test_text_casts_of_nested_types(pg_conn, text_cast_tables):
    try:
        for pushdown in ["on", "off"]:
            run_command(
                f"SET pg_lake_table.enable_full_query_pushdown TO {pushdown}", pg_conn
            )

            for query in QUERIES:
                expected = run_query(
                    query.format(t="text_cast.heap") + " ORDER BY id", pg_conn
                )
                result = run_query(
                    query.format(t="text_cast.lake") + " ORDER BY id", pg_conn
                )
                assert result == expected, (pushdown, query)

            run_command("SET plan_cache_mode TO force_generic_plan", pg_conn)

            for table in ["heap", "lake"]:
                run_command(
                    f"""PREPARE text_cast_{table}(text) AS
                        SELECT id FROM text_cast.{table}
                        WHERE id = ANY (($1::text)::int[]) ORDER BY id""",
                    pg_conn,
                )

            expected = run_query("EXECUTE text_cast_heap('{1,2}')", pg_conn)
            assert run_query("EXECUTE text_cast_lake('{1,2}')", pg_conn) == expected
            run_command(
                "DEALLOCATE text_cast_heap; DEALLOCATE text_cast_lake; RESET plan_cache_mode",
                pg_conn,
            )

        run_command("RESET pg_lake_table.enable_full_query_pushdown", pg_conn)

        # queries without such a cast are still pushed down
        assert_query_pushdownable(
            "SELECT id, tags, pair, m FROM text_cast.lake WHERE tags = '{1,2}'", pg_conn
        )
        assert_query_not_pushdownable("SELECT tags::text FROM text_cast.lake", pg_conn)

        explain = run_query(
            "EXPLAIN (VERBOSE) SELECT tags::text FROM text_cast.lake", pg_conn
        )
        assert "between text and integer[]" in str(explain)
        pg_conn.rollback()
    finally:
        pg_conn.rollback()


def test_text_casts_of_nested_type_values_are_computed(pg_conn, text_cast_tables):
    try:
        for pushdown in ["on", "off"]:
            run_command(
                f"SET pg_lake_table.enable_full_query_pushdown TO {pushdown}", pg_conn
            )

            # a foreign scan leaves the casts to PostgreSQL
            for query in COMPUTED_QUERIES:
                compare_with_heap(query, pg_conn, (pushdown, query))

                if pushdown == "on":
                    assert_query_pushdownable(query.format(t="text_cast.lake"), pg_conn)

            # grouped by a computed cast
            query = "SELECT ('{{1,2}}'::text)::int[] AS a, count(*) FROM {t} GROUP BY 1"
            expected = run_query(query.format(t="text_cast.heap"), pg_conn)
            result = run_query(query.format(t="text_cast.lake"), pg_conn)
            assert result == expected, (pushdown, query)

            # a volatile cast is computed for each row
            query = """SELECT id FROM {t}
                       WHERE id = ANY ((('{{' || (random() * 0 + 1)::int || '}}')::text)::int[])"""
            compare_with_heap(query, pg_conn, (pushdown, query))
            lake_query = query.format(t="text_cast.lake")

            if pushdown == "on":
                assert_query_not_pushdownable(lake_query, pg_conn)
            else:
                assert_remote_query_not_contains_expression(lake_query, "$1", pg_conn)

            for plan_cache_mode in ["force_generic_plan", "force_custom_plan"]:
                context = (pushdown, plan_cache_mode)
                run_command(f"SET plan_cache_mode TO {plan_cache_mode}", pg_conn)

                for table in ["heap", "lake"]:
                    run_command(
                        f"""PREPARE text_cast_{table}(text) AS
                            SELECT id FROM text_cast.{table}
                            WHERE id = ANY (($1::text)::int[]) ORDER BY id;
                            PREPARE text_cast_{table}_2(text, int) AS
                            SELECT id FROM text_cast.{table}
                            WHERE id = ANY (($1::text)::int[]) AND id > $2 ORDER BY id""",
                        pg_conn,
                    )

                for execute in [
                    "text_cast_{t}('{{1,2}}')",
                    "text_cast_{t}_2('{{1,2}}', 1)",
                ]:
                    expected = run_query("EXECUTE " + execute.format(t="heap"), pg_conn)
                    lake_execute = "EXECUTE " + execute.format(t="lake")
                    assert run_query(lake_execute, pg_conn) == expected, context

                    if pushdown == "on":
                        assert_query_pushdownable(lake_execute, pg_conn)

                run_command("DEALLOCATE ALL", pg_conn)

            run_command("RESET plan_cache_mode", pg_conn)

        # EXPLAIN without ANALYZE computes nothing: the casts are parameters,
        # also when the query has no values for its own
        run_command("RESET pg_lake_table.enable_full_query_pushdown", pg_conn)

        for query, expression in [
            ("SELECT id, ('{x}'::text)::int[] FROM text_cast.lake", "($1)::integer[]"),
            (
                "SELECT id FROM text_cast.lake WHERE id = ANY (($1::text)::int[])",
                "ANY (COALESCE(($1)::integer[], ",
            ),
        ]:
            for explain in ["EXPLAIN (VERBOSE)", "EXPLAIN (VERBOSE, GENERIC_PLAN)"]:
                if "$1" in query and explain == "EXPLAIN (VERBOSE)":
                    continue

                result = str(run_query(f"{explain} {query}", pg_conn))
                assert "Custom Scan (Query Pushdown)" in result, (explain, query)
                assert expression in result, (explain, query)

        pg_conn.rollback()
    finally:
        pg_conn.rollback()


def test_text_casts_evaluated_in_part_run_on_the_rows(pg_conn, text_cast_tables):
    try:
        for pushdown in ["on", "off"]:
            run_command(
                f"SET pg_lake_table.enable_full_query_pushdown TO {pushdown}", pg_conn
            )

            for query in PARTIAL_QUERIES:
                compare_with_heap(query, pg_conn, (pushdown, query))

                if pushdown == "on":
                    assert_query_not_pushdownable(
                        query.format(t="text_cast.lake"), pg_conn
                    )

        run_command("RESET pg_lake_table.enable_full_query_pushdown", pg_conn)
        pg_conn.rollback()
    finally:
        pg_conn.rollback()


def test_text_casts_that_fail_raise_for_rows_that_reach_them(pg_conn, text_cast_tables):
    query = "SELECT id FROM {t} WHERE (('{{x}}'::text)::int[] || id) = '{{1}}'"

    try:
        for pushdown in ["on", "off"]:
            for table in ["heap", "lake"]:
                run_command(
                    f"SET pg_lake_table.enable_full_query_pushdown TO {pushdown}",
                    pg_conn,
                )

                with pytest.raises(
                    psycopg2.Error, match='invalid input syntax for type integer: "x"'
                ):
                    run_query(query.format(t=f"text_cast.{table}"), pg_conn)

                pg_conn.rollback()

        # a DuckDB list can't hold the value of the parameter
        run_command(
            """SET plan_cache_mode TO force_generic_plan;
               PREPARE text_cast_dimensions(text) AS
               SELECT id FROM text_cast.lake WHERE tags <> ($1::text)::int[]""",
            pg_conn,
        )

        with pytest.raises(psycopg2.Error, match="more than one dimension"):
            run_query("EXECUTE text_cast_dimensions('{{1,2},{3,4}}')", pg_conn)

        pg_conn.rollback()
    finally:
        pg_conn.rollback()
        run_command("DEALLOCATE ALL", pg_conn)
        pg_conn.commit()


def test_text_casts_computed_in_insert_select(
    pg_conn, text_cast_tables, with_default_location
):
    # the casts are computed before the parameters of the INSERT..SELECT are
    # replaced with their values
    try:
        run_command(
            """
            CREATE TABLE text_cast.target_heap (id int, tags int[], t text);
            CREATE TABLE text_cast.target_lake (id int, tags int[], t text) USING iceberg;
            """,
            pg_conn,
        )

        for plan_cache_mode in ["force_generic_plan", "force_custom_plan"]:
            run_command(f"SET plan_cache_mode TO {plan_cache_mode}", pg_conn)

            for table in ["heap", "lake"]:
                run_command(
                    f"""PREPARE text_cast_insert_{table}(text) AS
                        INSERT INTO text_cast.target_{table}
                        SELECT id, ($1::text)::int[], ARRAY[1, 2]::text
                        FROM text_cast.{table} WHERE id = ANY (($1::text)::int[]);
                        EXECUTE text_cast_insert_{table}('{{1,2}}')""",
                    pg_conn,
                )

            assert_query_pushdownable(
                "EXECUTE text_cast_insert_lake('{1,2}')", pg_conn, plan_cache_mode
            )
            run_command("DEALLOCATE ALL", pg_conn)

        run_command("RESET plan_cache_mode", pg_conn)
        expected = run_query("SELECT * FROM text_cast.target_heap ORDER BY id", pg_conn)
        result = run_query("SELECT * FROM text_cast.target_lake ORDER BY id", pg_conn)
        assert len(expected) == 4
        assert result == expected
        pg_conn.rollback()
    finally:
        pg_conn.rollback()
