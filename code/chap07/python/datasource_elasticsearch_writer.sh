#-----------------------------------------------------------
# This is a shell script to run datasource_elasticsearch_writer.py
#-----------------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/datasource_elasticsearch_writer.py"
export ELASTIC_SEARCH_HOST="localhost"
# Elasticsearch connector for Spark 4 / Scala 2.13 (downloaded by --packages)
export ES_CONNECTOR="org.elasticsearch:elasticsearch-spark-30_2.13:9.1.0"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit --packages "${ES_CONNECTOR}" $SPARK_PROG ${ELASTIC_SEARCH_HOST}
