"""Local Spark + Delta session for integration tests. Skipped when pyspark/delta-spark are missing."""
import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    wh = tmp_path_factory.mktemp("warehouse")
    builder = (SparkSession.builder.master("local[2]").appName("lakecheck-it")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(wh))
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false"))
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
