#-----------------------------------------------------
# This is a shell script to run top_N_use_mappartitions.py
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/top_N_use_mappartitions.py"
#
# run the PySpark program:
# find Top-3
export N=3
$SPARK_HOME/bin/spark-submit $SPARK_PROG $N
