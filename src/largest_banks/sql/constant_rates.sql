-- What would the last list look like if exchange rates had not moved since the first one?
WITH restated AS (
    SELECT
        bank.name,
        bank.region,
        bank.currency,
        position.rank,
        position.assets_usd_bn,
        position.assets_own_bn / first_rate.units_per_usd AS assets_at_first_rates
    FROM position
    JOIN bank USING (bank)
    JOIN exchange_rate AS first_rate USING (currency)
    WHERE position.year = (SELECT max(year) FROM bank_list)
      AND first_rate.year = (SELECT min(year) FROM bank_list)
)
SELECT
    rank() OVER (ORDER BY assets_at_first_rates DESC) AS rank_at_first_rates,
    *
FROM restated
ORDER BY rank_at_first_rates;
