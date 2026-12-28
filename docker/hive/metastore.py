"""Serve the Spark-bundled Hive 2.3.10 metastore with persistent embedded Derby."""

import os
from pathlib import Path

import pyspark


def main() -> None:
    jars = Path(pyspark.__file__).parent / "jars"
    os.execvp("java", [
        "java", "-Xmx512m", "-Dhive.async.log.enabled=false", "-cp", str(jars / "*"),
        "org.apache.hadoop.hive.metastore.HiveMetaStore", "-p", "9083",
        "--hiveconf", "javax.jdo.option.ConnectionURL=jdbc:derby:/var/lib/hive/metastore_db;create=true",
        "--hiveconf", "javax.jdo.option.ConnectionDriverName=org.apache.derby.jdbc.EmbeddedDriver",
        "--hiveconf", "datanucleus.schema.autoCreateAll=true",
        "--hiveconf", "hive.metastore.schema.verification=false",
        "--hiveconf", "hive.metastore.warehouse.dir=file:/mnt/marketpulse/spark-warehouse",
        "--hiveconf", "hive.metastore.event.db.notification.api.auth=false",
    ])


if __name__ == "__main__":
    main()
