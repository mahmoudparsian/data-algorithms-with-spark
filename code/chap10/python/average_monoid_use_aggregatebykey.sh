# define PySpark program
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export PROG="$HERE/average_monoid_use_aggregatebykey.py"
# define your input path
export INPUT="$HERE/sample_input.txt"
# define your Spark home directory
# run the program
$SPARK_HOME/bin/spark-submit $PROG $INPUT
