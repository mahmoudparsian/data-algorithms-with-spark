# Running the Programs

All PySpark and Scala programs of *Data Algorithms with Spark* run on
**Apache Spark 4.3.0**. They are tested automatically on every change
(see [Testing](#testing)).

## Requirements

| Software | Version | Notes |
|----------|---------|-------|
| [Apache Spark](https://spark.apache.org/downloads.html) | **4.3.0** | or `pip install pyspark==4.3.0` |
| [Java (JDK)](https://adoptium.net/) | **17, 21, or 25** | Spark runs on the JVM |
| [Python](https://www.python.org/downloads/) | **3.11 or later** | for the PySpark programs |
| [Scala](https://www.scala-lang.org/download/) | **2.13** | for the Scala programs; nothing to install, Gradle downloads it |
| [Gradle](https://gradle.org/) | 8.14.3 | nothing to install: each Scala project has `./gradlew` |

Python packages (also used by a few programs: pandas, scipy, nltk,
GraphFrames) are listed in [`requirements.txt`](../requirements.txt):

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

`pip install pyspark` includes Spark itself. Alternatively, download Spark
4.3.0 from <https://spark.apache.org/downloads.html>, unpack it, and set
`SPARK_HOME`:

```bash
export SPARK_HOME=$HOME/spark-4.3.0
export PATH=$SPARK_HOME/bin:$PATH
```

## Running a PySpark program

Most programs have a shell script with the same name; it runs the program
with `spark-submit` and the right input files, from any folder:

```bash
code/chap01/python/average_by_key_use_combinebykey.sh
```

The scripts use `$SPARK_HOME` (default: `~/spark-4.3.0`). With
`pip install pyspark`, set it to the installed package:

```bash
export SPARK_HOME=$(python3 -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
```

Programs without a script are run directly, with their arguments:

```bash
cd code/bonus_chapters/anagrams/python
spark-submit anagrams_by_reducebykey.py sample_document.txt
```

Each chapter page lists its programs and how to run them; the inputs for
programs without a script are in [`tools/programs.json`](../tools/programs.json).

## Running a Scala program

Each chapter with Scala code has a Gradle project in its `scala/` folder,
and a script per program in `scala/run_spark_applications_scripts/`. Run a
script **from the project folder**:

```bash
cd code/chap01/scala
./run_spark_applications_scripts/average_by_key_use_reduce_by_key.sh
```

The scripts call `./gradlew run -PmainClass=...`: the first run downloads
Gradle, Scala 2.13, and Spark 4.3.0 (a few minutes); later runs are fast.

## External software

| Used by | Software | For Spark 4.3.0 |
|---------|----------|-----------------|
| Chapter 6 (graphs) | [GraphFrames](https://graphframes.io/) | `--packages io.graphframes:graphframes-spark4_2.13:0.12.3` and `pip install graphframes-py==0.12.3` |
| Chapter 7 | MongoDB | `--packages org.mongodb.spark:mongo-spark-connector_2.13:10.5.0`, and a MongoDB server |
| Chapter 7 | Elasticsearch | `--packages org.elasticsearch:elasticsearch-spark-30_2.13:9.1.0`, and an Elasticsearch server |
| Chapter 7 | MySQL (JDBC) | `--packages com.mysql:mysql-connector-j:9.4.0`, and a MySQL server |
| Chapter 7 | Redis | **not available**: spark-redis has no release for Spark 4 / Scala 2.13; the Redis examples need Spark 3.x |

The chapter scripts already include the `--packages` options.

## Large data sets

A few programs are meant for large, real data sets that are not in this
repository. Their scripts read the data from the default path below;
set `INPUT_PATH` to use another location. The automated tests use the
small samples that are included instead.

| Programs | Data set | Default path |
|----------|----------|--------------|
| [Top-N movies](../code/bonus_chapters/Top-N/) | [MovieLens 25M](https://grouplens.org/datasets/movielens/25m/) | `~/Downloads/ml-25m` |
| [Chapter 10 DNA base count](../code/chap10/) | human chromosome Y (`rs_chY.fas`) | `~/Downloads/rs_chY.fas` |
| [Chapter 2 DNA base count](../code/chap02/) (`*_big`, `*_1GB`) | [hg19 FASTA files](http://hgdownload.cse.ucsc.edu/goldenpath/hg19/snp137Mask/) | see the script |

```bash
INPUT_PATH=/data/ml-25m code/bonus_chapters/Top-N/python/Top_N_movies_RDD_using_reduceByKey.sh
```

## Testing

Two tools run every program the way a reader runs it, and report failures:

```bash
python tools/run_programs.py           # all PySpark programs
python tools/run_programs.py chap06    # only programs whose path contains "chap06"
python tools/run_scala.py              # build all Scala projects, run all Scala programs
```

Programs that need a server (MongoDB, Elasticsearch, MySQL, Redis) are
skipped unless `--all` is given. A [GitHub Actions workflow](https://github.com/mahmoudparsian/data-algorithms-with-spark/actions/workflows/tests.yml)
runs both tools on Java 17 and Java 21 for every change.

## Changes since the printed book

The book (2022) used Spark 3.2. The code in this repository has been
updated for Spark 4.3.0; if a listing in the book differs, use the code here.

* **Python 3:** `dict.iteritems()` is `dict.items()`; `map()` returns an
  iterator (use `list(map(...))` to reuse the result).
* **Removed in Spark 4:** `DataFrame.registerTempTable()`; use
  `createOrReplaceTempView()`.
* **GraphFrames 0.12** (chapter 6): the package is now
  `io.graphframes:graphframes-spark4_2.13`, the Python API is the
  `graphframes-py` pip package, and `triangleCount()` needs a storage
  level: `graph.triangleCount(StorageLevel.MEMORY_AND_DISK)`.
* **MongoDB connector 10.x** (chapter 7): the data source is `"mongodb"`
  (not `"com.mongodb.spark.sql.DefaultSource"`), configured with
  `spark.mongodb.read.connection.uri` and `spark.mongodb.write.connection.uri`.
* **MySQL Connector/J 9:** the driver class is `com.mysql.cj.jdbc.Driver`.
* **Scala:** Scala 2.13 only (Spark 4 dropped 2.12); Gradle 8.14.3;
  `build.gradle` sets the Java 17+ JVM options that `spark-submit` would add.
* **Bug fixes:** a few programs had bugs that did not show with small
  inputs or a single partition, for example the cross-partition count in
  `chap04/python/average_by_key_use_aggregatebykey.py` and
  `list.append()` (which returns `None`) inside `combineByKey()` in
  `chap04/python/exact_median_by_key_use_combinebykey.py`.
