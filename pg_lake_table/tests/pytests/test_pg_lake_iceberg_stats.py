import pytest
import psycopg2
import time
import duckdb
import math
from utils_pytest import *


def test_create_iceberg_table_no_stats(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_no_stats (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'none');
    """,
        pg_conn,
    )

    text_val = "a" * 17
    binary_val = "\\x" + "01" * 17

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_no_stats VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    # there should be no stats
    result = run_query(
        "SELECT count(*) FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_no_stats'::regclass",
        pg_conn,
    )
    assert result[0][0] == 0

    pg_conn.rollback()


# column_stats_mode=full is equivalent to truncate(256)
def test_create_iceberg_table_full_stats(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_full_stats (a int, b text, c bytea, d text) USING iceberg WITH (column_stats_mode = 'full');
    """,
        pg_conn,
    )

    text_val = "a" * 17
    binary_val = "\\x" + "01" * 17
    longtext_val = "a" * 257

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_full_stats VALUES (1, '{text_val}', '{binary_val}', '{longtext_val}');
        """,
        pg_conn,
    )

    # there should be stats in full text
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_full_stats'::regclass order by field_id",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaaaa"],
        # [
        #     3,
        #     "\\x0101010101010101010101010101010101",
        #     "\\x0101010101010101010101010101010101",
        # ],
        [
            4,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab",
        ],
    ]

    pg_conn.rollback()


def test_create_iceberg_table_truncated_stats(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_truncated_stats (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate(4)');
    """,
        pg_conn,
    )

    text_val = "a" * 17
    binary_val = "\\x" + "01" * 17

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_truncated_stats VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    # verify there should be stats in truncated form and upper bound's last byte is incremented
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_truncated_stats'::regclass order by field_id",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaa", "aaab"],
        # [
        #     3,
        #     "\\x01010101",
        #     "\\x01010102",
        # ],
    ]

    assert (
        len(result[1][1]) == 4
        and len(result[1][2]) == 4
        # and len(bytes.fromhex(result[2][1].strip("\\x"))) == 4
        # and len(bytes.fromhex(result[2][2].strip("\\x"))) == 4
    )

    # insert data with lower bound less than truncate length
    run_command(
        f"INSERT INTO test_create_iceberg_table_truncated_stats VALUES (0, 'a', '\\x01'), (100, '{text_val}', '{binary_val}');",
        pg_conn,
    )

    # verify lower bound is the same as original value
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_truncated_stats'::regclass order by 1,2,3",
        pg_conn,
    )
    assert result == [
        [1, "0", "100"],
        [1, "1", "1"],
        [2, "a", "aaab"],
        [2, "aaaa", "aaab"],
        # [3, "\\x01", "\\x01010102"],
        # [3, "\\x01010101", "\\x01010102"],
    ]

    # insert data with upper bound less than truncate length
    run_command(
        f"INSERT INTO test_create_iceberg_table_truncated_stats VALUES (1000, '{text_val}', '{binary_val}'), (10000, 'b', '\\x02');",
        pg_conn,
    )

    # verify upper bound's last byte is not incremented
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_truncated_stats'::regclass order by 1,2,3",
        pg_conn,
    )
    assert result == [
        [1, "0", "100"],
        [1, "1", "1"],
        [1, "1000", "10000"],
        [2, "a", "aaab"],
        [2, "aaaa", "aaab"],
        [2, "aaaa", "b"],
        # [3, "\\x01", "\\x01010102"],
        # [3, "\\x01010101", "\\x01010102"],
        # [3, "\\x01010101", "\\x02"],
    ]

    pg_conn.rollback()


def test_create_iceberg_table_default_stats_mode(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b varchar, c bytea) USING iceberg;
    """,
        pg_conn,
    )

    text_val = "a" * 17
    binary_val = "\\x" + "01" * 17

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_default_stats_mode VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    # default stats mode is truncate(16)
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_default_stats_mode'::regclass order by field_id",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaab"],
        # [
        #     3,
        #     "\\x01010101010101010101010101010101",
        #     "\\x01010101010101010101010101010102",
        # ],
    ]

    assert (
        len(result[1][1]) == 16
        and len(result[1][2]) == 16
        # and len(bytes.fromhex(result[2][1].strip("\\x"))) == 16
        # and len(bytes.fromhex(result[2][2].strip("\\x"))) == 16
    )

    pg_conn.rollback()


def test_create_iceberg_table_default_stats_escape(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_escape (a varchar) USING iceberg  WITH (column_stats_mode = 'full');
    """,
        pg_conn,
    )

    text_val = """This is a ''test'' string that испанч боб новости дейская dsmpeople.ru/real-estate=0&state=201307051938 includes "double quotes" and ''single quotes'' to check how escape characters are handled. It also includes a newline \n, a carriage return \r, and a tab \t ∑, ∞, ∇, ∂, ∫, ≈, ℵ 🂡 (playing card) \u200b (zero-width space), \u2066 (left-to-right isolate), \u2067 (right-to-left isolate) ``` character.Additionally, let''s include some Unicode characters: ✓, ©, ™, and emojis 😊, 🚀 to check UTF-8 compatibility."""

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_default_stats_escape VALUES ('{text_val}');
        """,
        pg_conn,
    )

    # full stats mode is truncate(256)
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound, length(lower_bound), length(upper_bound) FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_default_stats_escape'::regclass order by field_id",
        pg_conn,
    )

    normalized_text_val = text_val.replace("''", "'")
    # use the first 256 bytes of the string
    encoded_string = (normalized_text_val.encode("utf-8"))[:256]

    # make sure it's an ascii char or we need to fix the test data here
    assert encoded_string[255] < 127

    computed_min = encoded_string.decode("utf-8")
    # increment our byte rather than construct a new bytearray for a trivial change
    computed_max = (encoded_string[:255] + bytes([encoded_string[255] + 1])).decode(
        "utf-8"
    )

    assert computed_min == result[0][1]
    assert computed_max == result[0][2]

    pg_conn.rollback()


def test_create_iceberg_table_stats_numeric(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE numeric_test_ice (
            drop_col INT,
            num_38_9 NUMERIC(38,9),
            num_30_5 NUMERIC(30,5),
            num_25_10 NUMERIC(25,10),
            num_20_2 NUMERIC(20,2),
            num_19_5 NUMERIC(19,5),
            num_15_8 NUMERIC(15,8),
            num_12_4 NUMERIC(12,4),
            num_10_3 NUMERIC(10,3),
            num_8_2 NUMERIC(8,2),
            num_5_1 NUMERIC(5,1)
        ) USING iceberg;
    """,
        pg_conn,
    )

    # insert data
    run_command(
        f"""
            ALTER TABLE numeric_test_ice DROP COLUMN drop_col;

            INSERT INTO numeric_test_ice (
                num_38_9, num_30_5, num_25_10, num_20_2, num_19_5,
                num_15_8, num_12_4, num_10_3, num_8_2, num_5_1
            ) VALUES (
                -99999999999999999999999999999.999999999, -- NUMERIC(38,9)
                -9999999999999999999999999.99999,         -- NUMERIC(30,5)
                -999999999999999.9999999999,              -- NUMERIC(25,10)
                -999999999999999999.99,                   -- NUMERIC(20,2)
                -99999999999999.99999,                    -- NUMERIC(19,5)
                -9999999.99999999,                        -- NUMERIC(15,8)
                -99999999.9999,                           -- NUMERIC(12,4)
                -9999999.999,                             -- NUMERIC(10,3)
                -999999.99,                               -- NUMERIC(8,2)
                -9999.9                                   -- NUMERIC(5,1)
            ), (
                99999999999999999999999999999.999999999, -- NUMERIC(38,9)
                9999999999999999999999999.99999,         -- NUMERIC(30,5)
                999999999999999.9999999999,              -- NUMERIC(25,10)
                999999999999999999.99,                   -- NUMERIC(20,2)
                99999999999999.99999,                    -- NUMERIC(19,5)
                9999999.99999999,                        -- NUMERIC(15,8)
                99999999.9999,                           -- NUMERIC(12,4)
                9999999.999,                             -- NUMERIC(10,3)
                999999.99,                               -- NUMERIC(8,2)
                9999.9                                   -- NUMERIC(5,1)
            );
        """,
        pg_conn,
    )

    # default stats mode is truncate(16)
    result = run_query(
        "SELECT lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'numeric_test_ice'::regclass order by field_id",
        pg_conn,
    )

    assert result[0][0] == "-99999999999999999999999999999.999999999"
    assert result[0][1] == "99999999999999999999999999999.999999999"

    assert result[1][0] == "-9999999999999999999999999.99999"
    assert result[1][1] == "9999999999999999999999999.99999"

    assert result[2][0] == "-999999999999999.9999999999"
    assert result[2][1] == "999999999999999.9999999999"

    assert result[3][0] == "-999999999999999999.99"
    assert result[3][1] == "999999999999999999.99"

    assert result[4][0] == "-99999999999999.99999"
    assert result[4][1] == "99999999999999.99999"

    assert result[5][0] == "-9999999.99999999"
    assert result[5][1] == "9999999.99999999"

    assert result[6][0] == "-99999999.9999"
    assert result[6][1] == "99999999.9999"

    assert result[7][0] == "-9999999.999"
    assert result[7][1] == "9999999.999"

    assert result[8][0] == "-999999.99"
    assert result[8][1] == "999999.99"

    assert result[9][0] == "-9999.9"
    assert result[9][1] == "9999.9"

    pg_conn.rollback()


def test_create_iceberg_table_truncated_stats_with_overflow(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_truncated_stats_with_overflow (a varchar(32), b bytea) USING iceberg WITH (column_stats_mode = 'tRunCate(3)');
    """,
        pg_conn,
    )

    text_val = chr(0x10FFFF) * 17
    binary_val = "\\x" + ("FF" * 17)

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_truncated_stats_with_overflow VALUES ('{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    # due to overflow, upper bound should be set to null
    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_truncated_stats_with_overflow'::regclass order by field_id",
        pg_conn,
    )
    assert result == [
        [1, chr(0x10FFFF) * 3, None],
        # [2, "\\xffffff", None]
    ]

    assert (
        len(result[0][1])
        == 3
        # and len(bytes.fromhex(result[1][1].strip("\\x"))) == 3
    )

    run_command(
        "TRUNCATE test_create_iceberg_table_truncated_stats_with_overflow;", pg_conn
    )

    # last character overflows but previous does not
    text_val = chr(126) * 2 + chr(0x10FFFF) * 15
    binary_val = "\\x" + ("FE" * 2) + "FF" * 15

    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_truncated_stats_with_overflow VALUES ('{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_truncated_stats_with_overflow'::regclass order by field_id",
        pg_conn,
    )
    # "~~" + U+10FFFF cannot be incremented at its last char, so the
    # second "~" is bumped to "\x7f" (DEL) and the rest dropped
    assert result == [
        [1, "~~" + chr(0x10FFFF), "~\x7f"],
        # [2, "\\xfefeff", "\\xfeffff"],
    ]

    assert (
        len(result[0][1]) == 3
        and len(result[0][2]) == 2
        # and len(bytes.fromhex(result[1][1].strip("\\x"))) == 3
        # and len(bytes.fromhex(result[1][2].strip("\\x"))) == 3
    )

    pg_conn.rollback()


def test_create_iceberg_table_invalid_stats_mode(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    error = run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'invalid');
    """,
        pg_conn,
        raise_error=False,
    )

    assert "invalid column_stats_mode" in error

    pg_conn.rollback()

    error = run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate(0)');
    """,
        pg_conn,
        raise_error=False,
    )

    assert "truncate length must be greater than 0" in error

    pg_conn.rollback()

    error = run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate(-1)');
    """,
        pg_conn,
        raise_error=False,
    )

    assert "truncate length must be greater than 0" in error

    pg_conn.rollback()

    error = run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate(12aasdsa)');
    """,
        pg_conn,
        raise_error=False,
    )

    assert "column_stats_mode truncate length must be a valid integer" in error

    pg_conn.rollback()

    int64_max = 9223372036854775807

    error = run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate({int64_max + 1})');
    """,
        pg_conn,
        raise_error=False,
    )

    assert f"column_stats_mode truncate length must be at most {int64_max}" in error

    pg_conn.rollback()

    # try with max truncate limit
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b text, c bytea) USING iceberg WITH (column_stats_mode = 'truncate({int64_max})');
    """,
        pg_conn,
    )

    pg_conn.rollback()


def test_create_iceberg_table_alter_stats_mode(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    run_command(
        f"""
        CREATE TABLE test_create_iceberg_table_default_stats_mode (a int, b varchar, c bytea) USING iceberg WITH (column_stats_mode = 'full');
    """,
        pg_conn,
    )

    text_val = "a" * 17
    binary_val = "\\x" + "01" * 17

    # insert data
    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_default_stats_mode VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_default_stats_mode'::regclass order by field_id",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaaaa"],
        # [
        #     3,
        #     "\\x0101010101010101010101010101010101",
        #     "\\x0101010101010101010101010101010101",
        # ],
    ]

    assert (
        len(result[1][1]) == 17
        and len(result[1][2]) == 17
        # and len(bytes.fromhex(result[2][1].strip("\\x"))) == 17
        # and len(bytes.fromhex(result[2][2].strip("\\x"))) == 17
    )

    run_command("truncate test_create_iceberg_table_default_stats_mode;", pg_conn)

    # alter stats mode to truncate(4)
    run_command(
        "alter foreign table test_create_iceberg_table_default_stats_mode OPTIONS (SET column_stats_mode  'truncate(4)');",
        pg_conn,
    )

    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_default_stats_mode VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_default_stats_mode'::regclass order by 1,2,3",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaa", "aaab"],
        # [
        #     3,
        #     "\\x01010101",
        #     "\\x01010102",
        # ],
    ]

    assert (
        len(result[1][1]) == 4
        and len(result[1][2]) == 4
        # and len(bytes.fromhex(result[2][1].strip("\\x"))) == 4
        # and len(bytes.fromhex(result[2][2].strip("\\x"))) == 4
    )

    run_command("truncate test_create_iceberg_table_default_stats_mode;", pg_conn)

    # reset to default stats mode
    run_command(
        "alter foreign table test_create_iceberg_table_default_stats_mode OPTIONS (DROP column_stats_mode);",
        pg_conn,
    )

    run_command(
        f"""
        INSERT INTO test_create_iceberg_table_default_stats_mode VALUES (1, '{text_val}', '{binary_val}');
        """,
        pg_conn,
    )

    result = run_query(
        "SELECT field_id, lower_bound, upper_bound FROM lake_table.data_file_column_stats where table_name = 'test_create_iceberg_table_default_stats_mode'::regclass order by 1,2,3",
        pg_conn,
    )
    assert result == [
        [1, "1", "1"],
        [2, "aaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaab"],
        # [
        #     3,
        #     "\\x01010101010101010101010101010101",
        #     "\\x01010101010101010101010101010102",
        # ],
    ]

    assert (
        len(result[1][1]) == 16
        and len(result[1][2]) == 16
        # and len(bytes.fromhex(result[2][1].strip("\\x"))) == 16
        # and len(bytes.fromhex(result[2][2].strip("\\x"))) == 16
    )

    pg_conn.rollback()


@pytest.mark.parametrize(
    "col_type,value,expected_lower,expected_upper",
    [
        ("date", "infinity", "9999-12-31", "9999-12-31"),
        ("date", "-infinity", "4713-01-01 (BC)", "4713-01-01 (BC)"),
        ("date", "10000-01-01", "9999-12-31", "9999-12-31"),
        (
            "timestamp",
            "infinity",
            "9999-12-31 23:59:59.999999",
            "9999-12-31 23:59:59.999999",
        ),
        ("timestamp", "-infinity", "0001-01-01 00:00:00", "0001-01-01 00:00:00"),
        (
            "timestamptz",
            "infinity",
            "9999-12-31 23:59:59.999999+00",
            "9999-12-31 23:59:59.999999+00",
        ),
        (
            "timestamptz",
            "-infinity",
            "0001-01-01 00:00:00+00",
            "0001-01-01 00:00:00+00",
        ),
    ],
)
def test_clamped_temporal_column_stats(
    pg_conn,
    extension,
    app_user,
    s3,
    with_default_location,
    stats_catalog_permission,
    col_type,
    value,
    expected_lower,
    expected_upper,
):
    """Verify data_file_column_stats reflect the clamped boundary after writing
    out-of-range or infinity temporal values."""
    table_name = "test_clamped_temporal_stats"
    run_command(
        f"CREATE TABLE {table_name} (col {col_type}) "
        f"USING iceberg WITH (out_of_range_values = 'clamp');",
        pg_conn,
    )

    run_command("SET TIME ZONE 'UTC';", pg_conn)

    run_command(
        f"INSERT INTO {table_name} VALUES ('{value}');",
        pg_conn,
    )

    result = run_query(
        f"SELECT lower_bound, upper_bound FROM lake_table.data_file_column_stats "
        f"WHERE table_name = '{table_name}'::regclass ORDER BY field_id",
        pg_conn,
    )

    assert len(result) == 1
    assert result[0][0] == expected_lower
    assert result[0][1] == expected_upper

    run_command("RESET TIME ZONE;", pg_conn)
    pg_conn.rollback()


def test_clamped_nan_numeric_column_stats(
    pg_conn,
    extension,
    app_user,
    s3,
    with_default_location,
    stats_catalog_permission,
):
    """Verify data_file_column_stats has no stats row when a NaN numeric
    value is clamped to NULL (all-NULL columns produce no min/max stats)."""
    table_name = "test_nan_numeric_stats"
    run_command(
        f"CREATE TABLE {table_name} (col numeric(10,2)) "
        f"USING iceberg WITH (out_of_range_values = 'clamp');",
        pg_conn,
    )

    run_command(
        f"INSERT INTO {table_name} VALUES ('NaN');",
        pg_conn,
    )

    result = run_query(
        f"SELECT lower_bound, upper_bound FROM lake_table.data_file_column_stats "
        f"WHERE table_name = '{table_name}'::regclass ORDER BY field_id",
        pg_conn,
    )

    assert len(result) == 0

    pg_conn.rollback()


@pytest.mark.parametrize(
    "col_type",
    ["numeric", "numeric(50,2)"],
    ids=["unbounded", "precision_gt_38"],
)
def test_nan_double_converted_numeric_column_stats(
    pg_conn,
    extension,
    app_user,
    s3,
    with_default_location,
    stats_catalog_permission,
    col_type,
):
    """Unbounded numeric and numeric with precision > 38 are stored as double.
    NaN is not clamped, but Parquet excludes NaN from min/max stats, so
    an all-NaN column produces no stats row."""
    table_name = "test_nan_double_numeric_stats"
    run_command(
        f"CREATE TABLE {table_name} (col {col_type}) USING iceberg;",
        pg_conn,
    )

    run_command(
        f"INSERT INTO {table_name} VALUES ('NaN');",
        pg_conn,
    )

    result = run_query(
        f"SELECT lower_bound, upper_bound FROM lake_table.data_file_column_stats "
        f"WHERE table_name = '{table_name}'::regclass ORDER BY field_id",
        pg_conn,
    )

    assert len(result) == 0

    pg_conn.rollback()


def test_column_stats_roundtrip_into_iceberg_manifest(
    pg_conn, extension, app_user, s3, with_default_location, stats_catalog_permission
):
    """
    Regression test for the PRE_COMMIT split-read in
    GetDataFileMetadataOperations: the bulk catalog scan skips column stats
    and a targeted LoadColumnStatsForFiles() reloads them for just the files
    that are newly added in this transaction. A bug in that split — wrong
    path matching, dedup logic, or NULL handling — would silently drop
    bounds from the Iceberg manifest even though lake_table.data_file_column_stats
    still has the row. We exercise that by reading the manifest directly
    across multiple commits (each commit is a separate PRE_COMMIT pass that
    must hit its own path through LoadColumnStatsForFiles) and confirming
    bounds for every file and every column.
    """
    run_command(
        """
        CREATE TABLE stats_roundtrip (a int, b text, c bigint)
        USING iceberg WITH (column_stats_mode = 'full');
        """,
        pg_conn,
    )
    pg_conn.commit()

    # First commit: a file with multiple rows -> non-trivial min/max.
    run_command(
        "INSERT INTO stats_roundtrip VALUES (1, 'aaa', 100), (5, 'zzz', 500);",
        pg_conn,
    )
    pg_conn.commit()

    # Second commit: another file on a path the commit hook has never seen.
    run_command(
        "INSERT INTO stats_roundtrip VALUES (10, 'mmm', 1000);",
        pg_conn,
    )
    pg_conn.commit()

    stats = run_query(
        "SELECT sequence_number, lower_bounds, upper_bounds "
        "FROM lake_iceberg.data_file_stats("
        "  (SELECT metadata_location FROM iceberg_tables "
        "   WHERE table_name = 'stats_roundtrip')"
        ") ORDER BY sequence_number;",
        pg_conn,
    )

    # One manifest entry per commit, in order. int columns come back as ints,
    # text columns as strings (see test_pg_lake_iceberg_table_skip_min_max for
    # precedent).
    assert stats == [
        [1, {"1": 1, "2": "aaa", "3": 100}, {"1": 5, "2": "zzz", "3": 500}],
        [2, {"1": 10, "2": "mmm", "3": 1000}, {"1": 10, "2": "mmm", "3": 1000}],
    ], (
        f"Manifest bounds do not match what was inserted. Got {stats}. "
        "If some field_ids are missing from the lower_bounds/upper_bounds "
        "dicts, the targeted stats load is dropping (path, field_id) rows "
        "for some combination."
    )

    run_command("DROP TABLE stats_roundtrip", pg_conn)
    pg_conn.commit()


@pytest.fixture(scope="module")
def stats_catalog_permission(app_user, superuser_conn, extension, s3):
    run_command(
        f"GRANT SELECT ON lake_table.data_file_column_stats TO {app_user};",
        superuser_conn,
    )
    superuser_conn.commit()

    yield

    run_command(
        f"REVOKE SELECT ON lake_table.data_file_column_stats FROM {app_user};",
        superuser_conn,
    )
    superuser_conn.commit()


@pytest.mark.parametrize("column_type", ["text", "varchar", "bpchar"])
@pytest.mark.parametrize(
    "truncate_len,value,expected_lower,expected_upper",
    [
        # 2-byte chars: U+00FF -> U+0100
        (4, "\u00ff" * 10, "\u00ff" * 4, "\u00ff" * 3 + "\u0100"),
        # 3-byte chars: U+20AC -> U+20AD
        (2, "\u20ac" * 3, "\u20ac" * 2, "\u20ac\u20ad"),
        # 4-byte chars: U+1F600 -> U+1F601
        (2, "\U0001f600" * 3, "\U0001f600" * 2, "\U0001f600\U0001f601"),
        # incrementing U+D7FF skips the surrogate range
        (2, "a" + "\ud7ff" * 3, "a\ud7ff", "a\ue000"),
        # U+10FFFF cannot be incremented, so the previous char is
        (2, "a" + "\U0010ffff" * 3, "a\U0010ffff", "b"),
        # nothing can be incremented: no upper bound
        (2, "\U0010ffff" * 3, "\U0010ffff" * 2, None),
    ],
)
def test_create_iceberg_table_truncated_stats_utf8(
    pg_conn,
    extension,
    app_user,
    s3,
    with_default_location,
    stats_catalog_permission,
    column_type,
    truncate_len,
    value,
    expected_lower,
    expected_upper,
):
    run_command(
        f"""
        CREATE TABLE test_truncated_stats_utf8 (a {column_type})
        USING iceberg WITH (column_stats_mode = 'truncate({truncate_len})');
        """,
        pg_conn,
    )
    run_command(f"INSERT INTO test_truncated_stats_utf8 VALUES ('{value}');", pg_conn)

    # compare raw bytes, since invalid UTF-8 would not round-trip through text
    result = run_query(
        """
        SELECT lower_bound::bytea, upper_bound::bytea
        FROM lake_table.data_file_column_stats
        WHERE table_name = 'test_truncated_stats_utf8'::regclass
        """,
        pg_conn,
    )
    assert len(result) == 1
    lower, upper = result[0]
    assert bytes(lower) == expected_lower.encode("utf-8")
    if expected_upper is None:
        assert upper is None
    else:
        assert bytes(upper) == expected_upper.encode("utf-8")

    # the bounds must still prune correctly
    result = run_query(
        f"SELECT count(*) FROM test_truncated_stats_utf8 WHERE a = '{value}'::{column_type}",
        pg_conn,
    )
    assert result == [[1]]

    pg_conn.rollback()
