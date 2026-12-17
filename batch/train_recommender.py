"""
VogueMind — Recommandation personnalisée d'articles avec ALS (Spark MLlib).

Les achats sont un feedback implicite : plus un client achète un article,
plus le signal d'intérêt est élevé. Le job apprend des facteurs latents
client/article avec pyspark.ml.recommendation.ALS.

Entrée : HDFS /voguemind/processed/history/transactions
          HDFS /voguemind/processed/articles (facultatif)
Sorties : modèle, indexeurs et recommandations dans HDFS /voguemind/models/
          CSV pour Streamlit dans results/recommendations_als/
          métriques dans results/als_metrics_<version>.json
"""
import argparse
import datetime as dt
import json
import os
import shutil

from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window, functions as F

BASE = os.environ.get("VOGUEMIND_HDFS_BASE", "hdfs://namenode:9000/voguemind")
RESULTS_DIR = os.environ.get("VOGUEMIND_RESULTS", "/opt/voguemind/results")
OUTPUT_DIR = os.path.join(RESULTS_DIR, "recommendations_als")


def hdfs_exists(spark, path):
    jvm = spark.sparkContext._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(hpath)


def write_local_csv(df, output_dir):
    """Write a Spark CSV directory to the shared results volume."""
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)
    df.coalesce(1).write.mode("overwrite").option("header", True).option("encoding", "UTF-8").csv(
        "file://" + output_dir
    )



def write_postgres_recommendations(df, version):
    """Persist the Top-K output in PostgreSQL for the Streamlit dashboard."""
    import psycopg2
    from psycopg2.extras import execute_values
    pg = {
        "host": os.environ.get("POSTGRES_HOST", "postgres"),
        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "dbname": os.environ.get("POSTGRES_DB", "voguemind"),
        "user": os.environ.get("POSTGRES_USER", "voguemind"),
        "password": os.environ.get("POSTGRES_PASSWORD", "voguemind"),
    }
    columns = ["customer_id", "rank", "article_id", "prod_name",
               "product_type_name", "product_group_name", "colour_group_name", "als_score"]
    rows = [(version,) + tuple(row[c] for c in columns) for row in df.select(*columns).toLocalIterator()]
    create_sql = """
        CREATE TABLE IF NOT EXISTS als_recommendations (
            model_version TEXT NOT NULL, customer_id TEXT NOT NULL,
            rank INTEGER NOT NULL, article_id TEXT NOT NULL, prod_name TEXT,
            product_type_name TEXT, product_group_name TEXT, colour_group_name TEXT,
            als_score DOUBLE PRECISION, generated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (model_version, customer_id, rank)
        )
    """
    insert_sql = """
        INSERT INTO als_recommendations
        (model_version, customer_id, rank, article_id, prod_name,
         product_type_name, product_group_name, colour_group_name, als_score)
        VALUES %s
        ON CONFLICT (model_version, customer_id, rank) DO UPDATE SET
          article_id=EXCLUDED.article_id, prod_name=EXCLUDED.prod_name,
          product_type_name=EXCLUDED.product_type_name,
          product_group_name=EXCLUDED.product_group_name,
          colour_group_name=EXCLUDED.colour_group_name,
          als_score=EXCLUDED.als_score, generated_at=now()
    """
    with psycopg2.connect(**pg, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute(create_sql)
            cur.execute("DELETE FROM als_recommendations WHERE model_version=%s", (version,))
            if rows:
                execute_values(cur, insert_sql, rows, page_size=2000)
    print(f"PostgreSQL: {len(rows)} recommendations saved to als_recommendations.")
    return len(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--version", default="v1")
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--rank", type=int, default=20)
    parser.add_argument("--max-iter", type=int, default=10)
    parser.add_argument("--reg-param", type=float, default=0.1)
    parser.add_argument("--alpha", type=float, default=20.0)
    parser.add_argument("--max-users", type=int, default=10000)
    args = parser.parse_args()
    if args.top_k < 1 or args.max_users < 1:
        parser.error("--top-k and --max-users must be positive")

    spark = SparkSession.builder.appName("voguemind-als-recommender").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tx_path = f"{BASE}/processed/history/transactions"
    if not hdfs_exists(spark, tx_path):
        raise SystemExit(f"Missing {tx_path}. Run batch/load_history.py first.")

    tx = (spark.read.parquet(tx_path)
          .select("customer_id", "article_id", "t_dat")
          .filter(F.col("customer_id").isNotNull() & F.col("article_id").isNotNull()
                  & F.col("t_dat").isNotNull())
          .withColumn("customer_id", F.trim("customer_id"))
          .withColumn("article_id", F.lpad(F.trim("article_id"), 10, "0"))
          .cache())

    bounds = tx.agg(F.min("t_dat").alias("first_day"), F.max("t_dat").alias("last_day")).first()
    last_day = bounds["last_day"]
    cutoff = last_day - dt.timedelta(days=6)
    train_tx = tx.filter(F.col("t_dat") < F.lit(cutoff))
    test_tx = tx.filter(F.col("t_dat") >= F.lit(cutoff))
    if train_tx.limit(1).count() == 0:
        raise SystemExit("No training transactions before the final 7-day holdout window.")

    # ALS requires integer IDs. Indexers convert original string IDs to dense indices.
    customer_indexer = StringIndexer(inputCol="customer_id", outputCol="user_idx_raw",
                                     handleInvalid="skip", stringOrderType="frequencyDesc")
    article_indexer = StringIndexer(inputCol="article_id", outputCol="item_idx_raw",
                                    handleInvalid="skip", stringOrderType="frequencyDesc")
    customer_model = customer_indexer.fit(train_tx.select("customer_id").distinct())
    article_model = article_indexer.fit(train_tx.select("article_id").distinct())

    users_map = spark.createDataFrame(
        [(value, int(index)) for index, value in enumerate(customer_model.labels)],
        ["customer_id", "user_idx"]
    )
    items_map = spark.createDataFrame(
        [(value, int(index)) for index, value in enumerate(article_model.labels)],
        ["article_id", "item_idx"]
    )

    interactions = (train_tx.groupBy("customer_id", "article_id")
                    .agg(F.count("*").alias("purchase_count"))
                    .join(users_map, "customer_id")
                    .join(items_map, "article_id")
                    .withColumn("strength", F.log1p(F.col("purchase_count").cast("double")))
                    .select("user_idx", "item_idx", "strength")
                    .cache())
    if interactions.limit(1).count() == 0:
        raise SystemExit("No indexed client/article interactions were created.")

    als = ALS(
        userCol="user_idx", itemCol="item_idx", ratingCol="strength",
        rank=args.rank, maxIter=args.max_iter, regParam=args.reg_param,
        alpha=args.alpha, implicitPrefs=True, nonnegative=True,
        coldStartStrategy="drop", seed=42
    )
    model = als.fit(interactions)

    # Temporal holdout: score only customers and items known during training.
    test_pairs = (test_tx.select("customer_id", "article_id").distinct()
                  .join(users_map, "customer_id").join(items_map, "article_id")
                  .select("user_idx", "item_idx").distinct())
    eval_users = test_pairs.select("user_idx").distinct()
    eval_recs = (model.recommendForUserSubset(eval_users, args.top_k)
                 .select("user_idx", F.explode("recommendations").alias("rec"))
                 .select("user_idx", F.col("rec.item_idx").alias("item_idx")))
    seen_pairs = interactions.select("user_idx", "item_idx").distinct()
    eval_recs = eval_recs.join(seen_pairs, ["user_idx", "item_idx"], "left_anti")
    hits = eval_recs.join(test_pairs, ["user_idx", "item_idx"], "inner")
    hit_counts = hits.groupBy("user_idx").agg(F.count("*").alias("hits"))
    relevant_counts = test_pairs.groupBy("user_idx").agg(F.count("*").alias("relevant"))
    evaluation = (eval_users.join(hit_counts, "user_idx", "left")
                  .join(relevant_counts, "user_idx", "left")
                  .fillna(0, subset=["hits"])
                  .withColumn("precision_at_k", F.col("hits") / F.lit(float(args.top_k)))
                  .withColumn("recall_at_k", F.when(F.col("relevant") > 0,
                                                     F.col("hits") / F.col("relevant")).otherwise(0.0)))
    eval_summary = evaluation.agg(
        F.avg("precision_at_k").alias("precision_at_k"),
        F.avg("recall_at_k").alias("recall_at_k"),
        F.count("*").alias("evaluated_users")
    ).first()

    # Export a bounded customer sample for the interactive Streamlit page.
    dashboard_users = users_map.orderBy("customer_id").limit(args.max_users)
    raw_recs = (model.recommendForUserSubset(dashboard_users.select("user_idx"), args.top_k)
                .select("user_idx", F.explode("recommendations").alias("rec"))
                .select("user_idx", F.col("rec.item_idx").alias("item_idx"),
                        F.col("rec.rating").alias("als_score")))
    already_bought = interactions.select("user_idx", "item_idx").distinct()
    unseen_recs = raw_recs.join(already_bought, ["user_idx", "item_idx"], "left_anti")

    recs = unseen_recs.join(users_map, "user_idx").join(items_map, "item_idx")
    article_path = f"{BASE}/processed/articles"
    if hdfs_exists(spark, article_path):
        articles = spark.read.parquet(article_path)
        metadata_cols = [c for c in ["article_id", "prod_name", "product_type_name",
                                     "product_group_name", "colour_group_name", "index_name",
                                     "section_name", "detail_desc"] if c in articles.columns]
        recs = recs.join(articles.select(*metadata_cols).dropDuplicates(["article_id"]),
                         "article_id", "left")
    else:
        for column in ["prod_name", "product_type_name", "product_group_name", "colour_group_name"]:
            recs = recs.withColumn(column, F.lit(None).cast("string"))

    recs = (recs.withColumn("rank", F.row_number().over(
                Window.partitionBy("customer_id").orderBy(F.desc("als_score"))))
            .filter(F.col("rank") <= args.top_k)
            .select("customer_id", "rank", "article_id", "prod_name", "product_type_name",
                    "product_group_name", "colour_group_name", "als_score"))

    os.makedirs(RESULTS_DIR, exist_ok=True)
    write_local_csv(recs, OUTPUT_DIR)
    postgres_rows = write_postgres_recommendations(recs, args.version)
    recs.write.mode("overwrite").parquet(f"{BASE}/models/als_{args.version}_recommendations")
    model.write().overwrite().save(f"{BASE}/models/als_{args.version}")
    customer_model.write().overwrite().save(f"{BASE}/models/als_{args.version}_customer_index")
    article_model.write().overwrite().save(f"{BASE}/models/als_{args.version}_article_index")

    metrics = {
        "algorithm": "Spark MLlib ALS",
        "feedback": "implicit purchase feedback",
        "training_start": str(bounds["first_day"]),
        "training_end": str(cutoff - dt.timedelta(days=1)),
        "test_start": str(cutoff),
        "test_end": str(last_day),
        "rank": args.rank, "max_iter": args.max_iter,
        "reg_param": args.reg_param, "alpha": args.alpha, "top_k": args.top_k,
        "training_interactions": interactions.count(),
        "evaluated_users": int(eval_summary["evaluated_users"] or 0),
        "precision_at_k": float(eval_summary["precision_at_k"] or 0.0),
        "recall_at_k": float(eval_summary["recall_at_k"] or 0.0),
        "dashboard_users": int(dashboard_users.count()),
        "postgres_recommendations": int(postgres_rows),
        "model_path": f"{BASE}/models/als_{args.version}"
    }
    with open(os.path.join(RESULTS_DIR, f"als_metrics_{args.version}.json"), "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)

    print("\n=== VogueMind — ALS recommender ===")
    for key, value in metrics.items():
        print(f"{key}: {value}")
    print(f"\nCSV dashboard: {OUTPUT_DIR}")
    print("ALS model and ID mappings saved in HDFS.")
    interactions.unpersist()
    tx.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
