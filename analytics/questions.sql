SELECT symbol, session, mean_daily_volatility AS volatility
FROM cube_daily
WHERE level_id = 1 AND session = :day AND mean_daily_volatility IS NOT NULL
ORDER BY volatility DESC, symbol LIMIT 10;

SELECT symbol, month_start, total_volume
FROM cube_daily
WHERE level_id = 2 ORDER BY month_start, symbol;

SELECT session, mean_daily_volatility AS volatility
FROM cube_daily
WHERE level_id = 1 AND symbol = :ticker ORDER BY session;
