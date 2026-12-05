#-----------------------------------------------------
# This is a shell script to run the following program:
#      partition_data_by_customer_and_year.py
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export INPUT_PATH="$HERE/customers.txt"
export OUTPUT_PATH="/tmp/partition_demo"
export SPARK_PROG="$HERE/partition_data_by_customer_and_year.py"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit $SPARK_PROG $INPUT_PATH $OUTPUT_PATH
