import json
from decimal import Decimal

import pytest
import psycopg2
import time
import duckdb
import math
from utils_pytest import *


def test_struct_map_child_lookup(pg_conn, duckdb_conn, extension):
    # reproduce crash in old repo issues/385

    mapurl = f"s3://{TEST_BUCKET}/test_struct_map_child/data.parquet"

    # create out data basic scalar type
    run_command(
        f"""
    COPY (SELECT {{ 'int': 1, 'map': MAP {{ 'a': 1, 'b': 2 }} }} mystruct) to '{mapurl}'
    """,
        duckdb_conn,
    )

    err = run_command(
        f"""
    CREATE FOREIGN TABLE mymap () SERVER pg_lake OPTIONS (path '{mapurl}');
    """,
        pg_conn,
        raise_error=False,
    )

    assert err == None

    # lookup map for existing value
    res = run_query(
        f"""
    SELECT (mystruct).map->'a' from mymap
    """,
        pg_conn,
    )

    assert res == [[1]]

    # lookup map for non-existing value
    res = run_query(
        f"""
    SELECT (mystruct).map->'c' from mymap
    """,
        pg_conn,
    )

    assert res == [[None]]

    pg_conn.rollback()


def test_struct_map_child_lookup_null(pg_conn, duckdb_conn, extension):
    # reproduce crash in old repo issues/385

    mapurl = f"s3://{TEST_BUCKET}/test_struct_map_child_null/data.parquet"

    # include a row with a NULL map value; auto-detect requires we have a valid entry though
    run_command(
        f"""
    COPY (
        SELECT {{ 'int': 1, 'map': MAP {{ 'a': 1, 'b': 2 }} }} mystruct
        UNION ALL
        SELECT {{ 'int': 1, 'map': NULL }} ) to '{mapurl}'
    """,
        duckdb_conn,
    )

    err = run_command(
        f"""
    CREATE FOREIGN TABLE mymap () SERVER pg_lake OPTIONS (path '{mapurl}');
    """,
        pg_conn,
        raise_error=False,
    )

    assert err == None

    # lookup map for existing value
    res = run_query(
        f"""
    SELECT (mystruct).map->'a' from mymap order by 1 nulls first
    """,
        pg_conn,
    )

    assert res == [[None], [1]]

    # lookup map for non-existing value
    res = run_query(
        f"""
    SELECT (mystruct).map->'c' from mymap
    """,
        pg_conn,
    )

    assert res == [[None], [None]]

    pg_conn.rollback()


def test_struct_from_user_composite_type(pg_conn, extension):
    url = f"s3://{TEST_BUCKET}/test_struct_from_user_composite_type/"

    run_command(
        f"""
    CREATE TYPE custom_composite AS (a int, b float);
    CREATE FOREIGN TABLE test_struct_from_user_composite_type(comp_col custom_composite)
        SERVER pg_lake OPTIONS (location '{url}', writable 'true', format 'parquet');
    """,
        pg_conn,
    )

    run_command(
        """
    INSERT INTO test_struct_from_user_composite_type VALUES ('(1,2.5)'::custom_composite);
    """,
        pg_conn,
    )

    result = run_query(
        """
    SELECT * FROM test_struct_from_user_composite_type WHERE comp_col = '(1,2.5)'::custom_composite;
    """,
        pg_conn,
    )

    # check basic fieldselect in target
    assert_remote_query_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE (comp_col).b = '2.5'
    """,
        'SELECT ("comp_col")."a"',
        pg_conn,
    )

    # check basic fieldselect in where clause
    assert_remote_query_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE (comp_col).b = '2.5'
    """,
        'WHERE (("comp_col")."b"',
        pg_conn,
    )

    # check casting composite is not pushed down
    assert_remote_query_not_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE comp_col = (1,2.5)::custom_composite
    """,
        "custom_composite",
        pg_conn,
    )

    # check casting literal is not pushed down
    assert_remote_query_not_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE comp_col = '(1,2.5)'::custom_composite
    """,
        "custom_composite",
        pg_conn,
    )

    # check coerceioval is not pushed down
    assert_remote_query_not_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE comp_col = ('(1,2.5)'::text)::custom_composite
    """,
        "custom_composite",
        pg_conn,
    )

    # check rowexpr is not pushed down
    assert_remote_query_not_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE comp_col = row(1::int,2.5::float)
    """,
        "ROW",
        pg_conn,
    )

    # check rowexpr with cast is not pushed down
    assert_remote_query_not_contains_expression(
        """
    SELECT (comp_col).a FROM test_struct_from_user_composite_type WHERE comp_col = row(1::int,2.5::float)::custom_composite
    """,
        "custom_composite",
        pg_conn,
    )

    pg_conn.rollback()


def test_struct_decimal_field_keeps_precision(pg_conn, pgduck_conn, s3, extension):
    """The type made for a struct keeps the precision and scale of a decimal
    field, also when a type with the same field as plain numeric exists."""
    url = f"s3://{TEST_BUCKET}/test_struct_decimal_field_keeps_precision/data.parquet"
    run_command(
        f"COPY (SELECT {{'d': 3.141592::DECIMAL(10,6)}} AS s) TO '{url}'",
        pgduck_conn,
    )
    pgduck_conn.commit()

    # a type made for the same struct by a version that dropped the typmod
    run_command("CREATE TYPE lake_struct.d_without_typmod AS (d numeric)", pg_conn)
    run_command(
        f"CREATE FOREIGN TABLE struct_decimal () SERVER pg_lake OPTIONS (path '{url}')",
        pg_conn,
    )

    field_type = run_query(
        """SELECT format_type(field.atttypid, field.atttypmod)
           FROM pg_attribute col
           JOIN pg_type t ON t.oid = col.atttypid
           JOIN pg_attribute field ON field.attrelid = t.typrelid AND field.attnum > 0
           WHERE col.attrelid = 'struct_decimal'::regclass AND col.attname = 's'""",
        pg_conn,
    )
    assert field_type == [["numeric(10,6)"]]

    assert run_query("SELECT (s).d FROM struct_decimal", pg_conn) == [
        [Decimal("3.141592")]
    ]

    pg_conn.rollback()


def test_map_decimal_value_keeps_precision(
    pg_conn, superuser_conn, pgduck_conn, s3, extension
):
    """The type made for a map keeps the precision and scale of a decimal
    value, also when a map type with plain numeric values exists."""
    url = f"s3://{TEST_BUCKET}/test_map_decimal_value_keeps_precision/data.parquet"
    run_command(
        f"COPY (SELECT MAP {{'a': 1.25::DECIMAL(10,2)}} AS m) TO '{url}'",
        pgduck_conn,
    )
    pgduck_conn.commit()

    # the type a version that dropped the typmod made for the same map
    run_command("SELECT map_type.create('text', 'numeric')", superuser_conn)
    superuser_conn.commit()

    run_command(
        f"CREATE FOREIGN TABLE map_decimal () SERVER pg_lake OPTIONS (path '{url}')",
        pg_conn,
    )

    value_type = run_query(
        """SELECT col.atttypid::regtype::text, format_type(val.atttypid, val.atttypmod)
           FROM pg_attribute col
           JOIN pg_type map ON map.oid = col.atttypid
           JOIN pg_type pairs ON pairs.oid = map.typbasetype
           JOIN pg_type pair ON pair.oid = pairs.typelem
           JOIN pg_attribute val ON val.attrelid = pair.typrelid AND val.attname = 'val'
           WHERE col.attrelid = 'map_decimal'::regclass AND col.attname = 'm'""",
        pg_conn,
    )
    assert value_type == [["map_type.key_text_val_numeric_10_2", "numeric(10,2)"]]

    assert run_query("SELECT m->'a' FROM map_decimal", pg_conn) == [[Decimal("1.25")]]

    pg_conn.rollback()


# This test verifies #788 behavior and fix for a MAP type as part of a composite type
def test_map_inside_composite_type(pg_conn, extension, s3):
    url = f"s3://{TEST_BUCKET}/test_map_inside_composite_type/data.parquet"

    map_type_name = create_map_type("int", "text")

    run_command(
        f"""
    CREATE TYPE user_composite AS (a int, b float, map {map_type_name});
    COPY (SELECT ROW(1,2.5,'{{"(1,2)","(2,3)"}}'::{map_type_name})::user_composite) TO '{url}';
    CREATE FOREIGN TABLE test_map_inside_composite_type(comp_col user_composite)
        SERVER pg_lake OPTIONS (path '{url}');
    """,
        pg_conn,
    )

    res = run_query("SELECT COUNT(*) FROM test_map_inside_composite_type", pg_conn)
    assert res[0][0] == 1

    pg_conn.rollback()


def test_array_escaping(pg_conn, extension, s3, with_default_location):
    run_command(
        """
        CREATE TABLE arr (id int, arr text[]) USING iceberg;
        INSERT INTO arr VALUES (1, '{}'), (2, ARRAY['','[a],[b]','{''}','a"b']);
        """,
        pg_conn,
    )

    res = run_query("SELECT arr FROM arr ORDER BY id", pg_conn)
    assert res[0][0] == []
    assert res[1][0] == ["", "[a],[b]", "{'}", 'a"b']

    pg_conn.rollback()


def test_struct_escaping(pg_conn, extension, s3, with_default_location):
    run_command(
        """
        CREATE TYPE pair AS (x text, y text[]);
        CREATE TYPE nest AS (key text, value pair[]);
        CREATE TABLE struct (id int, val nest[]) USING iceberg;
        INSERT INTO struct VALUES (1, ARRAY[(',{)', ARRAY[('v,l', ARRAY['[abc:def] [aa:zz][', ' ', ''''])::pair])::nest]);
        """,
        pg_conn,
    )

    res = run_query(
        "SELECT val[1].key, val[1].value[1].x, val[1].value[1].y FROM struct WHERE id = 1",
        pg_conn,
    )
    assert res[0][0] == ",{)"
    assert res[0][1] == "v,l"
    assert res[0][2] == ["[abc:def] [aa:zz][", " ", "'"]

    pg_conn.rollback()


def test_map_escaping(pg_conn, superuser_conn, extension, s3, with_default_location):
    run_command(
        """
        SELECT map_type.create('text', 'text[]')
        """,
        superuser_conn,
    )
    superuser_conn.commit()

    run_command(
        """
        CREATE TABLE maps (id int, val map_type.key_text_val_text_array) USING iceberg;
        INSERT INTO maps VALUES (1, ARRAY[('{,"}', ARRAY['[','''',']'])]::map_type.key_text_val_text_array);
        """,
        pg_conn,
    )

    res = run_query("SELECT val->'{,\"}' FROM maps WHERE id = 1", pg_conn)
    assert res[0][0] == ["[", "'", "]"]

    pg_conn.rollback()


def test_struct_with_dropped_attribute(pg_conn, extension, s3, with_default_location):
    """Attributes dropped from a composite type are not part of the Iceberg struct."""
    run_command(
        """
        CREATE SCHEMA dropped_attribute;
        SET search_path TO dropped_attribute;
        CREATE TYPE slot AS (junk int, label text, n int);
        ALTER TYPE slot DROP ATTRIBUTE junk;
        CREATE TABLE slots (id int, s slot, l slot[]) USING iceberg;
        INSERT INTO slots VALUES (1, ROW('open', 3)::slot, ARRAY[ROW('closed', 4)::slot]);
        """,
        pg_conn,
    )
    pg_conn.commit()

    res = run_query(
        "SELECT (s).label, (s).n, (l[1]).label, (l[1]).n FROM slots WHERE id = 1",
        pg_conn,
    )
    assert res[0][0] == "open"
    assert res[0][1] == 3
    assert res[0][2] == "closed"
    assert res[0][3] == 4

    results = run_query(
        "SELECT metadata_location FROM lake_iceberg.tables"
        " WHERE table_name = 'slots' AND table_namespace = 'dropped_attribute'",
        pg_conn,
    )
    parsed = json.loads(read_s3_operations(s3, results[0][0]))
    fields = {f["name"]: f["type"] for f in parsed["schemas"][0]["fields"]}
    assert [f["name"] for f in fields["s"]["fields"]] == ["label", "n"]
    assert [f["name"] for f in fields["l"]["element"]["fields"]] == ["label", "n"]

    pg_conn.rollback()
    run_command("DROP SCHEMA IF EXISTS dropped_attribute CASCADE;", pg_conn)
    pg_conn.commit()


def test_struct_default_with_dropped_attribute(
    pg_conn, extension, s3, with_default_location
):
    """A composite-typed default whose type has a dropped attribute round-trips
    through Iceberg initial-default serialization and deserialization.

    Serializing the default runs PGStructIcebergJsonSerialize and reading it
    back for a pre-existing row runs PGStructIcebergJsonDeserialize.  Both walk
    the type's tuple descriptor, which still contains the dropped attribute even
    though the Iceberg struct only has the live fields.
    """
    run_command(
        """
        CREATE SCHEMA dropped_attribute_default;
        SET search_path TO dropped_attribute_default;
        CREATE TYPE slot AS (junk int, label text, n int);
        ALTER TYPE slot DROP ATTRIBUTE junk;
        CREATE TABLE slots (id int) USING iceberg;
        INSERT INTO slots VALUES (1);
        """,
        pg_conn,
    )
    pg_conn.commit()

    # Adding the columns serializes the composite (and array-of-composite)
    # defaults into the Iceberg initial-default.
    run_command(
        """
        ALTER TABLE slots
            ADD COLUMN s slot DEFAULT ROW('open', 3)::slot,
            ADD COLUMN l slot[] DEFAULT ARRAY[ROW('closed', 4)::slot];
        """,
        pg_conn,
    )
    pg_conn.commit()

    # The pre-existing row (id = 1) has no stored value, so it is filled from
    # the initial-default, exercising deserialization.
    res = run_query(
        "SELECT (s).label, (s).n, (l[1]).label, (l[1]).n FROM slots WHERE id = 1",
        pg_conn,
    )
    assert res[0][0] == "open"
    assert res[0][1] == 3
    assert res[0][2] == "closed"
    assert res[0][3] == 4

    # A row inserted after the columns exist must round-trip identically.
    run_command("INSERT INTO slots (id) VALUES (2);", pg_conn)
    pg_conn.commit()
    res = run_query(
        "SELECT (s).label, (s).n, (l[1]).label, (l[1]).n FROM slots WHERE id = 2",
        pg_conn,
    )
    assert res[0][0] == "open"
    assert res[0][1] == 3
    assert res[0][2] == "closed"
    assert res[0][3] == 4

    # The serialized initial-default must contain only the live sub-fields.
    results = run_query(
        "SELECT metadata_location FROM lake_iceberg.tables"
        " WHERE table_name = 'slots' AND table_namespace = 'dropped_attribute_default'",
        pg_conn,
    )
    parsed = json.loads(read_s3_operations(s3, results[0][0]))
    schema = next(
        s for s in parsed["schemas"] if s["schema-id"] == parsed["current-schema-id"]
    )
    fields = {f["name"]: f for f in schema["fields"]}
    assert [sf["name"] for sf in fields["s"]["type"]["fields"]] == ["label", "n"]
    assert sorted(fields["s"]["initial-default"].values(), key=str) == sorted(
        ["open", 3], key=str
    )

    pg_conn.rollback()
    run_command("DROP SCHEMA IF EXISTS dropped_attribute_default CASCADE;", pg_conn)
    pg_conn.commit()


def test_add_column_composite_with_dropped_attribute(
    pg_conn, extension, s3, with_default_location
):
    """ALTER TABLE ADD COLUMN of a composite (and array-of-composite) column whose
    type has a dropped attribute must register field ids that stay consistent with
    the Iceberg metadata.

    RegisterIcebergColumnMapping reads each struct sub-field's PostgreSQL type from
    the tuple descriptor; pairing the live fields with the wrong attributes (because
    of a preceding dropped attribute) made the internal field-id catalog disagree
    with the written metadata, which trips the internal/external consistency assert
    with "internalLeafField and externalLeafField have different types".  No default
    is involved here, unlike test_struct_default_with_dropped_attribute.
    """
    run_command(
        """
        CREATE SCHEMA dropped_attribute_add;
        SET search_path TO dropped_attribute_add;
        CREATE TYPE slot AS (junk int, label text, n int);
        ALTER TYPE slot DROP ATTRIBUTE junk;
        CREATE TABLE slots (id int) USING iceberg;
        INSERT INTO slots VALUES (1);
        ALTER TABLE slots ADD COLUMN s slot;
        ALTER TABLE slots ADD COLUMN l slot[];
        INSERT INTO slots
            VALUES (2, ROW('open', 3)::slot, ARRAY[ROW('closed', 4)::slot]);
        """,
        pg_conn,
    )
    pg_conn.commit()

    res = run_query(
        "SELECT (s).label, (s).n, (l[1]).label, (l[1]).n FROM slots WHERE id = 2",
        pg_conn,
    )
    assert res[0][0] == "open"
    assert res[0][1] == 3
    assert res[0][2] == "closed"
    assert res[0][3] == 4

    # The row inserted before the columns existed reads back as null.
    res = run_query("SELECT s, l FROM slots WHERE id = 1", pg_conn)
    assert res[0][0] is None
    assert res[0][1] is None

    pg_conn.rollback()
    run_command("DROP SCHEMA IF EXISTS dropped_attribute_add CASCADE;", pg_conn)
    pg_conn.commit()


def _parquet_decimal_leaves(superuser_conn, pgduck_conn, qualified_table):
    """
    Return ``{leaf_name: (precision, scale)}`` for every DECIMAL leaf physically
    present in the table's data files, read straight from the Parquet footer.
    """
    files = run_query(
        f"SELECT path FROM lake_table.files "
        f"WHERE table_name = '{qualified_table}'::regclass",
        superuser_conn,
    )
    assert files, f"expected at least one data file for {qualified_table}"

    leaves = {}
    for (path,) in files:
        rows = run_query(
            "SELECT name, precision, scale FROM parquet_schema("
            f"'{path}') WHERE converted_type = 'DECIMAL'",
            pgduck_conn,
        )
        for name, precision, scale in rows:
            leaves[name] = (precision, scale)

    return leaves


def test_numeric_typmod_inside_composite(
    pg_conn, superuser_conn, pgduck_conn, extension, s3, with_default_location
):
    """
    A numeric(p,s) field of a composite type must be written with its own
    precision and scale, not DuckDB's default DECIMAL(18,3), which rounded the
    value and disagreed with the decimal type declared in the Iceberg schema.
    """
    run_command(
        """
        CREATE SCHEMA numeric_typmod;
        SET search_path TO numeric_typmod;
        CREATE TYPE nested_slot AS (deep numeric(10,4));
        CREATE TYPE slot AS (amount numeric(10,4),
                             amounts numeric(10,4)[],
                             sub nested_slot,
                             label text);
        CREATE TABLE slots (
            id integer,
            top numeric(10,4),
            arr numeric(10,4)[],
            nested slot,
            nested_arr slot[]
        ) USING iceberg;
        INSERT INTO slots VALUES (
            1,
            1.2345,
            ARRAY[1.2345::numeric(10,4)],
            ROW(1.2345, ARRAY[1.2345::numeric(10,4)], ROW(1.2345)::nested_slot, 'x')::slot,
            ARRAY[ROW(1.2345, ARRAY[1.2345::numeric(10,4)], ROW(1.2345)::nested_slot, 'y')::slot]
        );
        """,
        pg_conn,
    )
    pg_conn.commit()

    # Every numeric must keep all four fractional digits, wherever it is nested.
    res = run_query(
        """
        SELECT top, arr,
               (nested).amount, (nested).amounts, ((nested).sub).deep,
               (nested_arr[1]).amount, (nested_arr[1]).amounts,
               ((nested_arr[1]).sub).deep
        FROM slots WHERE id = 1
        """,
        pg_conn,
    )
    expected = Decimal("1.2345")
    assert res[0] == [
        expected,
        [expected],
        expected,
        [expected],
        expected,
        expected,
        [expected],
        expected,
    ]

    # The Parquet footer must agree with the numeric(10,4) declared in Postgres
    # (and hence with the decimal(10,4) in the Iceberg schema) for every leaf.
    leaves = _parquet_decimal_leaves(
        superuser_conn, pgduck_conn, "numeric_typmod.slots"
    )
    assert leaves == {
        "top": (10, 4),
        "element": (10, 4),
        "amount": (10, 4),
        "deep": (10, 4),
    }, leaves

    pg_conn.rollback()
    run_command("DROP SCHEMA IF EXISTS numeric_typmod CASCADE;", pg_conn)
    run_command("RESET search_path;", pg_conn)
    pg_conn.commit()


def test_geometric_field_inside_composite(
    pg_conn, superuser_conn, pgduck_conn, extension, s3, with_default_location
):
    """
    The builtin geometric types have no DuckDB equivalent, so they are stored as
    their PostgreSQL text form.  A top-level column always was; a composite
    *field* of such a type used to be refused outright with "composite types
    with a "point" field cannot be exported to data lake", which made the whole
    column unwritable.
    """
    run_command(
        """
        CREATE SCHEMA geom_composite;
        SET search_path TO geom_composite;
        CREATE TYPE inner_t AS (n int, g point);
        CREATE TYPE outer_t AS (label text, inr inner_t);
        CREATE TABLE places (
            id integer,
            top point,
            nested inner_t,
            deep outer_t,
            nested_arr inner_t[]
        ) USING iceberg;
        INSERT INTO places VALUES (
            1,
            '(1,2)',
            ROW(5, '(1,2)')::inner_t,
            ROW('lbl', ROW(6, '(3,4)')::inner_t)::outer_t,
            ARRAY[ROW(7, '(5,6)')::inner_t]
        );
        INSERT INTO places VALUES (2, NULL, NULL, NULL, NULL);
        """,
        pg_conn,
    )
    pg_conn.commit()

    # Every point comes back as itself, at every depth, and the sibling fields
    # of the composite keep their own types.
    res = run_query(
        """
        SELECT top::text, ((nested).g)::text, (((deep).inr).g)::text,
               ((nested_arr[1]).g)::text, (nested).n, (deep).label
        FROM places WHERE id = 1
        """,
        pg_conn,
    )
    assert res[0] == ["(1,2)", "(1,2)", "(3,4)", "(5,6)", 5, "lbl"], res[0]

    res = run_query(
        """
        SELECT top, nested, deep, nested_arr FROM places WHERE id = 2
        """,
        pg_conn,
    )
    assert res[0] == [None, None, None, None], res[0]

    # Physically the point leaves are strings, like the top-level column.
    files = run_query(
        "SELECT path FROM lake_table.files "
        "WHERE table_name = 'geom_composite.places'::regclass",
        superuser_conn,
    )
    assert files, "expected at least one data file for geom_composite.places"
    for (path,) in files:
        leaves = {
            name: (type_, converted)
            for name, type_, converted in run_query(
                "SELECT name, type, converted_type "
                f"FROM parquet_schema('{path}') WHERE num_children IS NULL",
                pgduck_conn,
            )
        }
        assert leaves["top"] == ("BYTE_ARRAY", "UTF8"), leaves
        assert leaves["g"] == ("BYTE_ARRAY", "UTF8"), leaves

    pg_conn.rollback()
    run_command("DROP SCHEMA IF EXISTS geom_composite CASCADE;", pg_conn)
    run_command("RESET search_path;", pg_conn)
    pg_conn.commit()


@pytest.mark.parametrize(
    "keys, values, message",
    [
        ([1, 2], [10], "different number of keys and values"),
        ([1], [10, 20], "different number of keys and values"),
        ([None], [10], "null key"),
    ],
    ids=["few_values", "few_keys", "null_key"],
)
def test_map_default_length_mismatch(
    pg_conn, superuser_conn, extension, s3, with_default_location, keys, values, message
):
    """A map initial-default whose keys and values differ in length errors out."""
    run_command("SELECT map_type.create('int', 'int')", superuser_conn)
    superuser_conn.commit()

    try:
        run_command(
            """
            CREATE SCHEMA map_default_mismatch;
            CREATE TABLE map_default_mismatch.maps (id int) USING iceberg;
            INSERT INTO map_default_mismatch.maps VALUES (1);
            ALTER TABLE map_default_mismatch.maps ADD COLUMN m map_type.key_int_val_int
                DEFAULT ARRAY[(1, 10), (2, 20)]::map_type.key_int_val_int;
            """,
            pg_conn,
        )
        pg_conn.commit()

        metadata_location = run_query(
            "SELECT metadata_location FROM lake_iceberg.tables"
            " WHERE table_name = 'maps' AND table_namespace = 'map_default_mismatch'",
            pg_conn,
        )[0][0]

        metadata = json.loads(read_s3_operations(s3, metadata_location))
        for schema in metadata["schemas"]:
            for field in schema["fields"]:
                if field["name"] == "m":
                    assert field["initial-default"] == {
                        "keys": [1, 2],
                        "values": [10, 20],
                    }
                    field["initial-default"] = {"keys": keys, "values": values}

        bad_location = metadata_location.replace(".metadata.json", ".bad.metadata.json")
        bucket, key = parse_s3_path(bad_location)
        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(metadata).encode())

        error = run_command(
            f"""
            CREATE FOREIGN TABLE map_default_mismatch.ft () SERVER pg_lake OPTIONS (path '{bad_location}');
            SELECT * FROM map_default_mismatch.ft;
            """,
            pg_conn,
            raise_error=False,
        )
        assert message in str(error)
    finally:
        pg_conn.rollback()
        run_command("DROP SCHEMA IF EXISTS map_default_mismatch CASCADE", pg_conn)
        pg_conn.commit()
