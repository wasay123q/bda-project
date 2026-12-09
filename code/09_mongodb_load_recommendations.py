"""Phase 9b: load ALS top-10 recommendations from HDFS into MongoDB."""
from pymongo import MongoClient, ASCENDING
from pyspark.sql import SparkSession

RECS = "hdfs:///bda_project/movielens/results/als_top10"
spark = SparkSession.builder.appName("BDA-Phase9b-Recs-to-MongoDB").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

coll = MongoClient("mongodb://localhost:27017")["movielens"]["recommendations"]
coll.drop()
batch, total = [], 0
for row in spark.read.parquet(RECS).toLocalIterator():
    doc = row.asDict(recursive=True)
    doc["_id"] = doc["userId"]
    batch.append(doc)
    if len(batch) == 5000:
        coll.insert_many(batch, ordered=False)
        total += len(batch)
        batch = []
if batch:
    coll.insert_many(batch, ordered=False)
    total += len(batch)
coll.create_index([("recs.movieId", ASCENDING)])
print(f"Loaded {total:,} documents into movielens.recommendations")
print("Indexes:", sorted(coll.index_information().keys()))
spark.stop()
