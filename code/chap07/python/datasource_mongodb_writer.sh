#-----------------------------------------------------------
# This is a shell script to run datasource_mongodb_reader.py
#-----------------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/datasource_mongodb_writer.py"
export MONGODB_COLLECTION_URI="mongodb://127.0.0.1/test.coll66"
# MongoDB Spark connector for Spark 4 / Scala 2.13 (downloaded by --packages)
export MONGODB_CONNECTOR="org.mongodb.spark:mongo-spark-connector_2.13:10.5.0"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit --packages "${MONGODB_CONNECTOR}" $SPARK_PROG ${MONGODB_COLLECTION_URI}
