import ctypes
import os
import sys
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def _short_path(path: str) -> str:
    buf = ctypes.create_unicode_buffer(1024)
    if ctypes.windll.kernel32.GetShortPathNameW(path, buf, 1024):
        return buf.value
    return path


def get_spark(app_name: str = "ChicagoFoodLakehouse", memory: str = "4g") -> SparkSession:
    hadoop_home = r"C:\hadoop"
    hadoop_bin = os.path.join(hadoop_home, "bin")
    if os.name == "nt" and os.path.isdir(hadoop_bin):
        os.environ["HADOOP_HOME"] = hadoop_home
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")

    py_exe = _short_path(sys.executable) if os.name == "nt" else sys.executable
    if " " in py_exe:
        py_exe = "python"
    os.environ["PYSPARK_PYTHON"] = py_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = py_exe

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if os.name == "nt" and os.path.isdir(hadoop_bin):
        builder = builder.config("spark.driver.extraJavaOptions", "-Dhadoop.home.dir=C:/hadoop")

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
