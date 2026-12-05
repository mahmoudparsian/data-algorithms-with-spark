# Sample data for the Top-N programs

A **tiny, made-up** data set in the [MovieLens](https://grouplens.org/datasets/movielens/)
CSV format, so that the Top-N programs can be run and tested quickly:

* `movies.csv`: `movieId,title,genres` (7 real MovieLens movies)
* `ratings.csv`: `userId,movieId,rating,timestamp` (36 invented ratings)

The book uses the real **MovieLens 25M** data set (`ml-25m`, 25 million ratings).
Download it from <https://grouplens.org/datasets/movielens/25m/>, unzip it, and run:

```bash
INPUT_PATH=/path/to/ml-25m ./Top_N_movies_RDD_using_reduceByKey.sh
```
