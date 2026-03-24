-- Redshift table for transformed BTC daily data
-- Sortkey on date for time-series queries; distkey on date for even distribution

CREATE TABLE IF NOT EXISTS public.btc_daily (
    date          DATE          NOT NULL,
    timestamp     TIMESTAMP     NOT NULL,
    price_usd     DECIMAL(18,2) NOT NULL,
    market_cap_usd DECIMAL(22,2),
    volume_usd    DECIMAL(22,2),
    loaded_at     TIMESTAMP     DEFAULT GETDATE()
)
DISTSTYLE KEY
DISTKEY (date)
SORTKEY (date);

-- View for dashboard consumption: daily aggregates
CREATE OR REPLACE VIEW public.v_btc_daily_summary AS
SELECT
    date,
    AVG(price_usd)        AS avg_price,
    MIN(price_usd)        AS low_price,
    MAX(price_usd)        AS high_price,
    MAX(market_cap_usd)   AS market_cap,
    SUM(volume_usd)       AS total_volume,
    MAX(price_usd) - MIN(price_usd) AS daily_range
FROM public.btc_daily
GROUP BY date
ORDER BY date DESC;
