# [Data Algorithms with Spark](https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/)
### by [Mahmoud Parsian](https://www.linkedin.com/in/mahmoudparsian/)

[![Spark 4.3.0](https://img.shields.io/badge/Spark-4.3.0-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/releases/)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Scala 2.13](https://img.shields.io/badge/Scala-2.13-DC322F?logo=scala&logoColor=white)](https://www.scala-lang.org/)
[![Java 17+](https://img.shields.io/badge/Java-17%2B-007396?logo=openjdk&logoColor=white)](https://adoptium.net/)
[![Tests](https://github.com/mahmoudparsian/data-algorithms-with-spark/actions/workflows/tests.yml/badge.svg)](https://github.com/mahmoudparsian/data-algorithms-with-spark/actions/workflows/tests.yml)

> **Read it as a website:** <https://mahmoudparsian.github.io/data-algorithms-with-spark/>

<table>
<tr>
<td width="180">
<a href="https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/">
<img src="https://learning.oreilly.com/library/cover/9781492082378/250w/" alt="Data Algorithms with Spark book cover">
</a>
</td>
<td>

> "... This book will be a great resource for both readers looking to
> implement existing algorithms in a scalable fashion and readers who
> are developing new, custom algorithms using Spark. ..."
>
> — [Dr. Matei Zaharia](https://people.eecs.berkeley.edu/~matei/), Original Creator of Apache Spark

[Read the full Foreword by Dr. Matei Zaharia](./docs/FOREWORD_by_Dr_Matei_Zaharia.md)

</td>
</tr>
</table>

* [Goal of this book](./docs/goal_of_book.md)
* [Story of this book](./docs/story_of_book.md)

-------

## About the Book

* This [O'Reilly book](https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/)
  is the successor edition to [*Data Algorithms*](https://www.oreilly.com/library/view/data-algorithms/9781491906170/),
  also published by O'Reilly.
* It uses PySpark throughout — much simpler and more readable than the Java/Scala of the original edition.
* Published: [April 8, 2022](https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/)
* Announcement: [@OReillyMedia on Twitter](https://twitter.com/OReillyMedia/status/1511796122548903938/)

## Author

**Mahmoud Parsian**

[![Email](https://img.shields.io/badge/Email-mahmoud.parsian%40yahoo.com-D14836?logo=gmail&logoColor=white)](mailto:mahmoud.parsian@yahoo.com)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-mahmoudparsian-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/in/mahmoudparsian/)
[![GitHub](https://img.shields.io/badge/GitHub-mahmoudparsian-181717?logo=github&logoColor=white)](https://github.com/mahmoudparsian/)
[![Amazon](https://img.shields.io/badge/Amazon-Author%20Page-FF9900?logo=amazon&logoColor=white)](https://www.amazon.com/author/mahmoudparsian/)

-------

## [GitHub Chapter Solutions](./code/)

This repository hosts all source code and scripts for
[Data Algorithms with Spark](https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/).

Chapter solutions are provided in [PySpark and Scala](./code/):
* [PySpark solutions](./code/) by [Mahmoud Parsian](https://github.com/mahmoudparsian/)
* [Scala solutions](./code/) by [Deepak Kumar](https://github.com/deepakmca05/) and [Biman Mandal](https://github.com/bimanmandal/)
* Each chapter page lists its PySpark and Scala programs and how to run them.
* Sample data for the larger examples: [`data/`](./data/README.md)

## Software

All programs run on, and are tested with, the following software:

| Spark | Python | Scala | Java |
|-------|--------|-------|------|
| [Apache Spark 4.3.0](https://spark.apache.org/downloads.html) | [Python 3.11+](https://www.python.org/downloads/) | [Scala 2.13](https://www.scala-lang.org/download/) | [Java 17, 21, or 25](https://adoptium.net/) |

### Quick start

```bash
git clone https://github.com/mahmoudparsian/data-algorithms-with-spark.git
cd data-algorithms-with-spark
pip install -r requirements.txt          # PySpark 4.3.0 and friends (needs Java 17+)
export SPARK_HOME=$(python3 -c "import pyspark, os; print(os.path.dirname(pyspark.__file__))")
code/chap01/python/average_by_key_use_reducebykey.sh
```

```text
sum_count.collect() =  [('alex', (166, 4)), ('bob', (26, 1)), ('mary', (108, 3))]
averages.collect() =  [('alex', 41.5), ('bob', 26.0), ('mary', 36.0)]
```

See [Running the Programs](./docs/running_the_programs.md) for the Scala
programs, external software (GraphFrames, MongoDB, ...), large data sets,
the automated tests, and the [changes since the printed book](./docs/running_the_programs.md#changes-since-the-printed-book).

-----

## Table of Contents

| Chapter      |      Title       |
|--------------|------------------|
| Glossary     | [Glossary of Big Data, MapReduce, Spark](https://github.com/mahmoudparsian/big-data-mapreduce-course/blob/master/slides/glossary/glossary_of_big_data_and_mapreduce.md) |
| Chapter 1    | [Introduction to Data Algorithms](./code/chap01/) |
| Chapter 2    | [Transformations in Action](./code/chap02/) |
| Chapter 3    | [Mapper Transformations](./code/chap03/) |
| Chapter 4    | [Reductions in Spark](./code/chap04/) |
| Chapter 5    | [Partitioning Data](./code/chap05/) |
| Chapter 6    | [Graph Algorithms](./code/chap06/) |
| Chapter 7    | [Interacting with External Data Sources](./code/chap07/) |
| Chapter 8    | [Ranking Algorithms](./code/chap08/) |
| Chapter 9    | [Fundamental Data Design Patterns](./code/chap09/) |
| Chapter 10   | [Common Data Design Patterns](./code/chap10/) |
| Chapter 11   | [Join Design Patterns](./code/chap11/) |
| Chapter 12   | [Feature Engineering in PySpark](./code/chap12/) |

--------

## Bonus Chapters

| Bonus Chapter                     | Title / Description  |
|------------------------------------|-----------------------|
| Glossary                          | [Glossary of Big Data, MapReduce, Spark](https://github.com/mahmoudparsian/big-data-mapreduce-course/blob/master/slides/glossary/glossary_of_big_data_and_mapreduce.md) |
| Word Count                        | [Solutions for Word Count using RDDs and DataFrames](./code/bonus_chapters/wordcount/) |
| Anagrams                          | [Find words which are anagrams](./code/bonus_chapters/anagrams/) |
| Lambda Expressions                | [Using Lambda Expressions in PySpark programs](./code/bonus_chapters/lambda_expressions/) |
| TF-IDF                            | [Term Frequency - Inverse Document Frequency](./code/bonus_chapters/TF-IDF/) |
| K-mers                            | [K-mers for DNA Sequences](./code/bonus_chapters/k-mers/) |
| Correlation                       | [All vs. All Correlation](./code/bonus_chapters/correlation/) |
| Mapping Partitions                | [`mapPartitions()` Complete Example](./code/bonus_chapters/mappartitions/) |
| UDF                               | [User-Defined Function Examples](./code/bonus_chapters/UDF/) |
| DataFrames Transformations        | [Examples on Creation and Transformation of DataFrames](./code/bonus_chapters/dataframes/) |
| DataFrames Tutorials              | [DataFrames Tutorials: from collections and CSV text files](./code/bonus_chapters/dataframes/) |
| Join Operations                   | [Examples on join of RDDs and DataFrames](./code/bonus_chapters/join/) |
| PySpark Tutorial 101              | [Examples on using PySpark RDDs and DataFrames](./code/bonus_chapters/pyspark_tutorial/) |
| Physical Data Partitioning        | [Tutorial of Physical Data Partitioning](./code/bonus_chapters/physical_partitioning/README.md) |
| Monoids and Combiners             | [Monoid as a Design Principle](https://github.com/mahmoudparsian/data-algorithms-with-spark/blob/master/wiki-spark/docs/monoid/README.md) |

-------

<p align="center">
<a href="https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/"><img alt="Data Algorithms with Spark" src="images/covers/knowledge-is-power.jpg" height="240"></a>
<a href="https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/"><img alt="Data Algorithms with Spark: cover" src="images/covers/data-algorithms-with-spark.jpg" height="240"></a>
</p>
<p align="center">
<a href="https://www.oreilly.com/library/view/data-algorithms-with/9781492082378/"><img alt="Data Algorithms with Spark" src="images/covers/data-algorithms-with-spark-banner.jpg" width="720"></a>
</p>

------

<!---      metadata         -->
<!---   Data Algorithms with Spark, Spark, PySpark, Python -->
<!---   MapReduce, Distributed Algorithms, mappers, reducers, partitioners -->
<!---   Transformations, Actions, RDDs, DataFrames, SQL -->
<!---   Data Design Patterns, monoids -->
<!---   RDD map transformations: map(), flatMap(), mapPartitions() -->
<!---   RDD reducers: groupByKey(), reduceByKey(), combineByKey() -->
<!---   RDD actions: reduce(), collect()  -->
<!---   RDD Tutorial -->
<!---   DataFrame Tutorial -->
<!---   Join operations -->
<!---   RDD reducers -->
<!---   DataFrames creation, manipulation, and transformations -->

-------
