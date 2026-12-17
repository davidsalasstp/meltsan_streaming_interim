"""cdc_materialize tests (synthetic events) and sync checks between TABLES, connectors and SQL."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

META = "__op string, __deleted string, _kafka_metadata_partition int, _kafka_metadata_offset long"


def events(spark, rows, data_schema):
    return spark.createDataFrame(rows, f"{data_schema}, {META}")


def state(df):
    return sorted(tuple(r) for r in df.collect())


# ---------------------------------------------------------------------------
# fold_changes
# ---------------------------------------------------------------------------

def test_latest_event_per_key_wins(mat, spark):
    raw = events(spark, [
        (1, "LQ", "c", "false", 0, 10),
        (1, "D",  "u", "false", 0, 11),
        (2, "LQ", "r", "false", 1, 5),
    ], "id int, estado string")
    out = mat.fold_changes(None, raw, ["id"], ["id", "estado"])
    assert state(out) == [(1, "D"), (2, "LQ")]


def test_deletes_remove_rows(mat, spark):
    current = spark.createDataFrame([(1, "LQ"), (2, "LQ"), (3, "LQ")], "id int, estado string")
    raw = events(spark, [
        (1, None, "d", "true", 0, 20),       # delete, rewrite mode: only the key survives
        (2, "D",  "u", "false", 0, 21),
        (4, "LQ", "c", "false", 0, 22),
    ], "id int, estado string")
    out = mat.fold_changes(current, raw, ["id"], ["id", "estado"])
    assert state(out) == [(2, "D"), (3, "LQ"), (4, "LQ")]


def test_session_close_moves_rows_from_day_to_history(mat, spark):
    day = spark.createDataFrame([(1, 20261103, "LQ")], "id int, fecha_operacion int, estado string")
    raw = events(spark, [(1, None, None, "d", "true", 0, 30)],
                 "id int, fecha_operacion int, estado string")
    assert mat.fold_changes(day, raw, ["id"], ["id", "fecha_operacion", "estado"]).count() == 0


def test_partitioned_scope_is_only_touched_partitions(mat, spark):
    cols = ["fecha_operacion", "id", "tipo_orden", "estado"]
    current = spark.createDataFrame(
        [(20261101, 1, "E", "LQ"), (20261101, 2, "R", "LQ"), (20261102, 3, "E", "LQ")],
        "fecha_operacion int, id int, tipo_orden string, estado string")
    raw = events(spark, [(20261101, 2, "R", "RE", "u", "false", 3, 40)],
                 "fecha_operacion int, id int, tipo_orden string, estado string")
    out = mat.fold_changes(current, raw, ["fecha_operacion", "id", "tipo_orden"], cols, "fecha_operacion")
    # only partition 20261101 is rewritten; 20261102 is left as it is by overwritePartitions
    assert state(out) == [(20261101, 1, "E", "LQ"), (20261101, 2, "R", "RE")]


def test_truncate_discards_older_events_and_state(mat, spark):
    current = spark.createDataFrame([(1, "LQ"), (2, "LQ")], "id int, estado string")
    raw = events(spark, [
        (3, "LQ", "c", "false", 0, 50),
        (None, None, "t", None, 0, 51),
        (4, "LQ", "c", "false", 0, 52),
    ], "id int, estado string")
    assert state(mat.fold_changes(current, raw, ["id"], ["id", "estado"])) == [(4, "LQ")]


# ---------------------------------------------------------------------------
# Sync checks
# ---------------------------------------------------------------------------

def props(path):
    out = {}
    for line in (ROOT / path).read_text().splitlines():
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k] = v
    return out


def test_connectors_capture_exactly_the_tables_and_columns(mat):
    src = "spei"
    p = props(f"connectors/dbz-{src}-meltsan.properties")
    expected = {n[len(src) + 1:]: s["columns"] for n, s in mat.TABLES.items() if n.startswith(src + "_")}
    assert p["table.include.list"].split(",") == [f"public.{t}" for t in expected]
    captured = {}
    for item in p["column.include.list"].split(","):
        _, table, column = item.split(".")
        captured.setdefault(table, []).append(column)
    assert captured == expected
    # every primary key column is captured, or deletes could not be applied
    for t, cols in expected.items():
        assert set(mat.TABLES[f"{src}_{t}"]["keys"]) <= set(cols)
    assert not (ROOT / "connectors/dbz-sicli-meltsan.properties").exists()
    assert not any(n.startswith("sicli_") for n in mat.TABLES)


def test_sink_routes_every_table(mat):
    p = props("connectors/iceberg-sink-meltsan.properties")
    assert p["iceberg.tables"].split(",") == [f"meltsan_cdc_raw.{n}" for n in mat.TABLES]
    for n in mat.TABLES:
        assert f"iceberg.table.meltsan_cdc_raw.{n}.route-regex" in p
    assert "sicli" not in p["topics.regex"]


def test_publications_match_tables(mat):
    text = (ROOT / "db/01_spei_prereqs.sql").read_text()
    pub = re.search(r"CREATE PUBLICATION \w+ FOR TABLE(.*?)WITH", text, re.S).group(1)
    published = set(re.findall(r"public\.(\w+)", pub)) - {"debezium_heartbeat", "debezium_signal"}
    assert published == {n[len("spei") + 1:] for n in mat.TABLES if n.startswith("spei_")}
    assert not (ROOT / "db/02_sicli_prereqs.sql").exists()
