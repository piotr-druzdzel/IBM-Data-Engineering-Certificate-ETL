-- How are the assets of the twenty largest banks shared between the regions, list by list?
-- The last column has the same balance sheets at the exchange rates of the first list.
SELECT
    position.year,
    bank.region,
    count(*)           AS banks,
    sum(assets_usd_bn) AS assets_usd_bn,
    100 * sum(assets_usd_bn)
        / sum(sum(assets_usd_bn)) OVER (PARTITION BY position.year) AS share_percent,
    sum(assets_own_bn / first_rate.units_per_usd) AS assets_at_first_rates
FROM position
JOIN bank USING (bank)
JOIN exchange_rate AS first_rate USING (currency)
WHERE first_rate.year = (SELECT min(year) FROM bank_list)
GROUP BY position.year, bank.region
ORDER BY position.year, bank.region;
