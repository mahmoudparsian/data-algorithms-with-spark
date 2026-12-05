#-----------------------------------------------------
# This is a shell script for 
#   1. building a graph using GraphFrames package.
#   2. applying Label Propagation Algorithm (LPA)
#
# Reference: https://en.wikipedia.org/wiki/Label_Propagation_Algorithm
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/label_propagation_algorithm_example.py"
export GRAPH_FRAMES="io.graphframes:graphframes-spark4_2.13:0.12.3"
#
# run the PySpark program:
$SPARK_HOME/bin/spark-submit --packages $GRAPH_FRAMES $SPARK_PROG 
