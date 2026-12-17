"""Local test harness: stubs the Glue runtime and loads the two job scripts as modules."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# The jobs import awsglue and boto3 at module level; neither runs in these tests.
for name in ("awsglue", "awsglue.utils", "awsglue.context", "awsglue.job", "boto3"):
    sys.modules.setdefault(name, types.ModuleType(name))
sys.modules["awsglue.utils"].getResolvedOptions = None
sys.modules["awsglue.context"].GlueContext = None
sys.modules["awsglue.job"].Job = None


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def etl():
    mod = _load("pld_ordenes_hourly_etl", ROOT / "glue" / "pld_ordenes_hourly_etl.py")
    mod.emit_metric = lambda name, value: None
    return mod


@pytest.fixture(scope="session")
def mat():
    mod = _load("cdc_materialize", ROOT / "glue" / "cdc_materialize.py")
    mod.emit_metric = lambda name, value: None
    return mod


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (
        SparkSession.builder.master("local[2]")
        .appName("meltsan-etl-1.2-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()
