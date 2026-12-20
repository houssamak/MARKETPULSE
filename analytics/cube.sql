WITH periods AS (
    SELECT symbol, session, trunc(session, 'MM') AS month_start,
           volume, volatility
    FROM daily
)
SELECT symbol, session, month_start,
       grouping_id(symbol, session, month_start) AS level_id,
       sum(volume) AS total_volume,
       avg(volatility) AS mean_daily_volatility,
       count(volatility) AS volatility_count
FROM periods
GROUP BY GROUPING SETS (
    (symbol, session), (symbol, month_start), (session), (month_start), (symbol), ()
)
