"""Spark jobs for the historical path and the Kafka micro-batches."""
import json
import os
import time
from pathlib import Path
import great_expectations as gx
import mlflow
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.functions import vector_to_array

ROOT = Path(os.environ.get("STATE", "/state"))
CUT = "2018-07-01"
TRAIN_END = "2018-04-01"
MODEL = str(ROOT / "model")
def session():
    return (SparkSession.builder.master("local[2]").appName("Livraisons Olist")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "1g").config("spark.databricks.delta.snapshotPartitions","2").config("spark.ui.enabled","false")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())

def table(name):
    return str(ROOT / "lake" / name)

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(table(name))

def read(sp, name):
    return sp.read.format("delta").load(table(name))

def atomic(name, content):
    path = ROOT / name
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(content, ensure_ascii=False, indent=2), encoding="utf8")
    tmp.replace(path)

def features(df):
    return (df.withColumn("elapsed", (F.unix_timestamp("carrier")-F.unix_timestamp("purchase"))/86400)
        .withColumn("remaining", F.datediff("expected","carrier").cast("double"))
        .withColumn("label", F.when(F.col("delivered").isNotNull(),
             (F.to_date("delivered") > F.to_date("expected")).cast("double"))))

def dated(df):
    for col in ["purchase","carrier","expected","delivered"]:
        df = df.withColumn(col,F.to_timestamp(col))
    return df

def historical(sp):
    raw = sp.read.option("header",True).csv("data/orders.csv").filter(F.col("purchase") < CUT)
    save(raw.withColumn("source",F.lit("olist_csv")).withColumn("ingested",F.current_timestamp()), "bronze_orders")
    # Freeze history at the replay boundary, masking outcomes not yet known.
    df = dated(read(sp,"bronze_orders"))
    for col in ("carrier","delivered"):
        df = df.withColumn(col,F.when(F.col(col)<CUT,F.col(col)))
    check = gx.dataset.SparkDFDataset(df)
    tests = [check.expect_column_values_to_not_be_null("id"),check.expect_column_values_to_be_unique("id"),
             check.expect_column_values_to_match_regex("region","^[A-Z]{2}$")]
    if not all(t.success for t in tests):
        raise ValueError("Contrôle Great Expectations en échec sur les commandes")
    good = ((F.col("expected") >= F.to_date("purchase")) & (F.col("carrier").isNull() | (F.col("carrier") >= F.col("purchase"))) &
        (F.col("delivered").isNull() | (F.col("carrier").isNotNull() & (F.col("delivered") >= F.col("carrier")))))
    save(df.filter(~F.coalesce(good,F.lit(False))),"quarantine")
    save(df.filter(good).select("id","region","purchase","expected","carrier","delivered"), "silver_orders")

def train(sp):
    df = features(read(sp,"silver_orders")).dropna(subset=["carrier","label"]).cache()
    trainset = df.filter(F.col("delivered") < TRAIN_END)
    test = df.filter(F.col("carrier") >= TRAIN_END)
    stages = [StringIndexer(inputCol="region",outputCol="ri",handleInvalid="keep"),
        OneHotEncoder(inputCol="ri",outputCol="region_vec"),
        VectorAssembler(inputCols=["elapsed","remaining","region_vec"],outputCol="features"),
        LogisticRegression(maxIter=35,regParam=0.02)]
    model = Pipeline(stages=stages).fit(trainset)
    model.write().overwrite().save(MODEL)
    scored = model.transform(test).withColumn("risk",vector_to_array("probability")[1])
    by = scored.select("label",(F.col("risk")>=0.20).alias("alert")).groupBy("label","alert").count().collect()
    matrix = {(int(r.label),r.alert):r["count"] for r in by}
    tp,fp,fn,tn = [matrix.get(k,0) for k in [(1,True),(0,True),(1,False),(0,False)]]
    metrics = dict(train=trainset.count(),test=tp+fp+fn+tn,tp=tp,fp=fp,fn=fn,tn=tn,
        precision=tp/max(1,tp+fp),recall=tp/max(1,tp+fn),threshold=0.2)
    mlflow.set_tracking_uri((ROOT/"mlruns").as_uri())
    mlflow.set_experiment("Retards Olist")
    with mlflow.start_run() as run:
        mlflow.log_params(dict(train_end=TRAIN_END,history_end=CUT,regParam=0.02))
        mlflow.log_metrics(metrics)
        mlflow.log_artifacts(MODEL,artifact_path="spark-model")
        metrics["run_id"]=run.info.run_id
    atomic("evaluation.json",metrics)
    df.unpersist()

def publish(sp):
    df = read(sp,"silver_orders")
    model = PipelineModel.load(MODEL)
    scored = model.transform(features(df.filter("carrier is not null"))).select(
        "id",vector_to_array("probability")[1].alias("risk"))
    gold = features(df).join(scored,"id","left")
    save(gold,"gold_orders")
    read(sp,"gold_orders").createOrReplaceTempView("orders")
    cube = sp.sql("""SELECT region, date_format(purchase,'yyyy-MM') AS month, count(*) AS orders,
      count(label) AS completed, sum(label) AS late, avg(label) AS late_rate
      FROM orders GROUP BY region, date_format(purchase,'yyyy-MM')""")
    save(cube,"gold_cube")
    live = gold.filter("risk >= 0.20 and delivered is null").orderBy(F.desc("risk")).limit(30)
    atomic("dashboard.json",dict(updated=time.time(),regions=[r.asDict() for r in
        cube.groupBy("region").agg(F.sum("orders").alias("orders"),F.sum("completed").alias("completed"),
        F.sum("late").alias("late")).orderBy("region").collect()],
        alerts=[r.asDict() for r in live.select("id","region","risk").collect()]))

def ingest(sp, messages):
    # Kafka offsets form the raw audit key, even on retry.
    raw = sp.createDataFrame(messages,"partition int, offset long, payload string, received double")
    path = table("bronze_kafka")
    if DeltaTable.isDeltaTable(sp,path):
        DeltaTable.forPath(sp,path).alias("b").merge(raw.alias("s"),
            "b.partition=s.partition AND b.offset=s.offset").whenNotMatchedInsertAll().execute()
    else:
        save(raw,"bronze_kafka")
    schema = "id string, kind string, ts string, purchase string, expected string, region string"
    parsed = raw.select(F.from_json("payload",schema).alias("e")).select("e.*")
    valid = F.coalesce(F.col("id").rlike("^[0-9a-f]{32}$") & F.col("kind").isin("purchase","carrier","delivered")
        & F.col("region").rlike("^[A-Z]{2}$") & F.to_timestamp("purchase").isNotNull()
        & (F.to_timestamp("ts")>=F.to_timestamp("purchase")) & F.to_timestamp("expected").isNotNull(),F.lit(False))
    clean = parsed.filter(valid)
    gxcheck = gx.dataset.SparkDFDataset(clean)
    if not gxcheck.expect_column_values_to_be_in_set("kind",["purchase","carrier","delivered"]).success:
        raise ValueError("Type d’événement invalide")
    # Repeated milestones collapse by order, including overlap with the batch path.
    updates = clean.groupBy("id","region","purchase","expected").agg(*[
        F.max(F.when(F.col("kind")==c,F.to_timestamp("ts"))).alias(c) for c in ("carrier","delivered")])
    updates = dated(updates)
    target = DeltaTable.forPath(sp,table("silver_orders"))
    target.alias("b").merge(updates.alias("s"),"b.id=s.id").whenMatchedUpdate(set={
        c:f"coalesce(b.{c},s.{c})" for c in ("carrier","delivered")}).whenNotMatchedInsertAll().execute()
    publish(sp)
    atomic("monitor.json",dict(batch=len(messages),rejected=parsed.filter(~valid).count(),
        latency=time.time()-min(m[3] for m in messages),updated=time.time()))

if __name__ == "__main__":
    import sys
    spark=session()
    try:
        for task in sys.argv[1:]:
            {"historical":historical,"train":train,"publish":publish}[task](spark)
    finally:
        spark.stop()


