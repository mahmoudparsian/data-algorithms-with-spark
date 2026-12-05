#-----------------------------------------------------
# This is a shell script to run minmax_use_mappartitions.py
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export INPUT_PATH="$HERE/sample_numbers.txt"
export SPARK_PROG="$HERE/minmax_force_empty_partitions.py"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit $SPARK_PROG $INPUT_PATH
