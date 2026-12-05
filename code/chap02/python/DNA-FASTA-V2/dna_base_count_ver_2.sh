# define Spark's installed directory
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
#
# define your input path
INPUT_PATH="$HERE/../../../../data/chap02/sample.fasta"
#
# define your PySpark program
PROG="$HERE/dna_base_count_ver_2.py"
#
# submit your spark application
$SPARK_HOME/bin/spark-submit $PROG $INPUT_PATH
