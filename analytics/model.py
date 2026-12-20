"""Apprentissage MLlib, journalisation MLflow et prévisions de la dernière clôture."""

import os

from mlflow import MlflowClient
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, functions as F

from analytics.features import FEATURES, features, split
from analytics.storage import Storage


def tracking(store: Storage) -> MlflowClient:
    uri = os.environ.get("MLFLOW_TRACKING_URI") or f"sqlite:///{store.root.as_posix()}/mlflow.db"
    return MlflowClient(tracking_uri=uri)


def describe(frame: DataFrame) -> dict:
    return frame.agg(
        F.count("*").alias("rows"), F.countDistinct("symbol").alias("symbols"),
        F.countDistinct("observation_date").alias("sessions"),
        F.min("observation_date").alias("start"), F.max("observation_date").alias("end"),
        F.min("target_date").alias("target_start"), F.max("target_date").alias("target_end"),
    ).first().asDict()


def evaluate(scored: DataFrame) -> dict:
    """Les deux estimateurs partagent strictement les mêmes lignes."""
    metrics = []
    for name, column in [("rf", "prediction"), ("baseline", "volatility")]:
        error = F.col(column) - F.col("label")
        metrics.extend([F.avg(F.abs(error)).alias(name + "_mae"),
                        F.sqrt(F.avg(error * error)).alias(name + "_rmse")])
    return scored.agg(*metrics).first().asDict()


def train(spark: SparkSession, store: Storage, provenance: str) -> dict:
    """Persister le pipeline puis évaluer sa version rechargée avant publication."""
    store.replace(features(store.read(spark, "daily")), "features")
    data = store.read(spark, "features").cache()
    try:
        sets = split(data)
        params = {"provenance": provenance, "features": ",".join(FEATURES),
                  "seed": 42, "numTrees": 32, "maxDepth": 5}
        for name, frame in sets.items():
            stats = describe(frame)
            if not stats["rows"]:
                raise ValueError(f"Jeu {name} vide après contrôle des fenêtres et frontières")
            params.update({f"{name}_{k}": str(v) for k, v in stats.items()})

        client = tracking(store)
        experiment = client.get_experiment_by_name("MarketPulse-Volatility")
        experiment_id = (experiment.experiment_id if experiment else
                         client.create_experiment("MarketPulse-Volatility"))
        run_id = client.create_run(experiment_id).info.run_id
        params["model_id"] = run_id
        try:
            for key, value in params.items():
                client.log_param(run_id, key, value)
            pipeline = Pipeline(stages=[
                VectorAssembler(inputCols=FEATURES, outputCol="features"),
                RandomForestRegressor(seed=params["seed"], numTrees=params["numTrees"],
                                      maxDepth=params["maxDepth"]),
            ])
            path = store.uri(f"models/{run_id}")
            pipeline.fit(sets["train"]).write().save(path)
            model = PipelineModel.load(path)
            metrics = {}
            for name in ("validation", "test"):
                scores = evaluate(model.transform(sets[name]))
                metrics.update({f"{name}_{k}": v for k, v in scores.items()})
            for key, value in metrics.items():
                client.log_metric(run_id, key, value)
            client.set_terminated(run_id, status="FINISHED")
            logged = client.get_run(run_id)
            if (logged.info.status != "FINISHED" or logged.data.metrics != metrics or
                    any(logged.data.params.get(k) != str(v) for k, v in params.items())):
                raise RuntimeError("Run MLflow incomplet à la relecture")
        except Exception:
            client.set_terminated(run_id, status="FAILED")
            raise
        report = {**params, **metrics}
        store.publish("model.json", report)
        return report
    finally:
        data.unpersist()


def predict(spark: SparkSession, store: Storage) -> int:
    """Rafraîchir le snapshot des prévisions, sans reprendre une action obsolète."""
    run_id = store.metadata("model.json")["model_id"]
    model = PipelineModel.load(store.uri(f"models/{run_id}"))
    daily = store.read(spark, "daily")
    latest = daily.where("finished").agg(F.max("session")).first()[0]
    ready = features(daily).where(F.col("observation_date") == latest).na.drop(subset=FEATURES)
    result = model.transform(ready).select(
        "symbol", "observation_date", "target_date", "prediction",
        F.lit(run_id).alias("model_id"), F.current_timestamp().alias("computed_at"),
    )
    store.replace(result, "predictions")
    count = store.read(spark, "predictions").count()
    if not count:
        raise ValueError("Aucune action avec une fenêtre complète à la dernière clôture")
    return count
