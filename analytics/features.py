"""Variables disponibles à la clôture et séparation chronologique commune."""

from pyspark.sql import DataFrame, Window, functions as F

FEATURES = ["volatility", "lag1", "lag2", "mean3", "return1", "relative_volume", "amplitude"]


def features(daily: DataFrame) -> DataFrame:
    """Conserver les lignes incomplètes pour audit, sans décaler J+1 en cas de trou."""
    history = daily.where("finished")
    window = Window.partitionBy("symbol").orderBy("session")
    previous = F.lag("target_date").over(window) == F.col("session")
    continuous = previous & (F.lag("target_date", 2).over(window) ==
                             F.lag("session").over(window))
    past_volume = F.avg("volume").over(window.rowsBetween(-2, -1))
    inputs = history.select(
        "symbol", F.col("session").alias("observation_date"), "target_date", "volatility",
        F.when(previous, F.lag("volatility").over(window)).alias("lag1"),
        F.when(continuous, F.lag("volatility", 2).over(window)).alias("lag2"),
        F.when(previous, F.log(F.col("close") / F.lag("close").over(window))).alias("return1"),
        F.when(continuous & (past_volume > 0), F.col("volume") / past_volume).alias("relative_volume"),
        ((F.col("high") - F.col("low")) / F.col("open")).alias("amplitude"),
    ).withColumn("mean3", (F.col("volatility") + F.col("lag1") + F.col("lag2")) / 3)
    targets = history.select("symbol", F.col("session").alias("target_date"),
                             F.col("volatility").alias("label"))
    return inputs.join(targets, ["symbol", "target_date"], "left")


def split(frame: DataFrame) -> dict[str, DataFrame]:
    """Écarter les paires traversant les frontières 60/20/20."""
    days = [row.observation_date for row in frame.select("observation_date")
            .distinct().orderBy("observation_date").collect()]
    if len(days) < 10:
        raise ValueError("Historique insuffisant, fournir au moins 10 séances terminées")
    validation, test = days[6 * len(days) // 10], days[8 * len(days) // 10]
    usable = frame.na.drop(subset=[*FEATURES, "label"])
    observation, target = F.col("observation_date"), F.col("target_date")
    return {
        "train": usable.where(target < validation),
        "validation": usable.where((observation >= validation) & (target < test)),
        "test": usable.where(observation >= test),
    }
