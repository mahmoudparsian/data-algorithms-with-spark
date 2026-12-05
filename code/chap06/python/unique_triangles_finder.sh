#-----------------------------------------------------
# This is a shell script for building  
#   1. a graph using GraphFrames package.
#   2. find unique Triangles from the built graph
#-----------------------------------------------------
# @author Mahmoud Parsian
#-----------------------------------------------------
# Spark 4.3.0: paths are relative to this script's folder;
# set SPARK_HOME to your Spark installation (default: ~/spark-4.3.0)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
export SPARK_HOME="${SPARK_HOME:-$HOME/spark-4.3.0}"
export SPARK_PROG="$HERE/unique_triangles_finder.py"
export GRAPH_FRAMES="io.graphframes:graphframes-spark4_2.13:0.12.3"
#
export VERTICES_PATH="$HERE/sample_graph_vertices.txt"
export EDGES_PATH="$HERE/sample_graph_edges.txt"
#
# run the PySpark program:
${SPARK_HOME}/bin/spark-submit --packages ${GRAPH_FRAMES} ${SPARK_PROG} ${VERTICES_PATH} ${EDGES_PATH}
