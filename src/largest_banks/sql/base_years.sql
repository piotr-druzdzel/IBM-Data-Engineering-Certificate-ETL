-- How much does the answer of constant_rates.sql depend on the choice of the first list?
-- The places of the banks that report in yen, at the exchange rates of every list.
WITH restated AS (
    SELECT
        base.year AS rates_of,
        position.bank,
        rank() OVER (
            PARTITION BY base.year
            ORDER BY position.assets_own_bn / base.units_per_usd DESC
        ) AS rank
    FROM position
    JOIN bank USING (bank)
    JOIN exchange_rate AS base USING (currency)
    WHERE position.year = (SELECT max(year) FROM bank_list)
)
SELECT rates_of, name, rank
FROM restated
JOIN bank USING (bank)
WHERE currency = 'JPY'
ORDER BY rates_of, rank;
