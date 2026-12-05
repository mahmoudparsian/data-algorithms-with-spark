# define Spark's installed directory
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
#
# define your input path
# (any text file works, for example $SPARK_HOME/NOTICE of a Spark download)
INPUT_PATH="${INPUT_PATH:-$HERE/data/sample_document.txt}"
#
# define your PySpark program
PROG="$HERE/wordcount_by_combinebykey.py"
#
# submit your spark application
$SPARK_HOME/bin/spark-submit ${PROG} ${INPUT_PATH} 
