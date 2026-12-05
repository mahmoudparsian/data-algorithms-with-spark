#-----------------------------------------------------
# This is a shell script to run datasource_csv_reader_with_header.py
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export INPUT_FILE="$HERE/sample_with_header.csv"
export SPARK_PROG="$HERE/datasource_csv_reader_with_header.py"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit $SPARK_PROG $INPUT_FILE
