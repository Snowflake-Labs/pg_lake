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
    # these casts are stable, so PostgreSQL does not fold them for constants
    "SELECT id, ARRAY[1, 2]::text FROM {t}",
    "SELECT id FROM {t} WHERE id = ANY (('{{1,2}}'::text)::int[])",
]


def test_text_casts_of_nested_types(pg_conn, superuser_conn, s3, extension):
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
        run_command("DROP SCHEMA text_cast CASCADE", pg_conn)
        pg_conn.commit()
