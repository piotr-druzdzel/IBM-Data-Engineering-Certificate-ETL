-- The clean table: one line for each bank in each list.
SELECT
    year,
    bank_list.balance_sheet_date,
    position.rank,
    bank.name AS bank,
    bank.region,
    position.assets_usd_bn,
    bank.currency,
    exchange_rate.units_per_usd,
    position.assets_own_bn,
    bank_list.source,
    bank_list.revision AS wikipedia_revision
FROM position
JOIN bank USING (bank)
JOIN bank_list USING (year)
JOIN exchange_rate USING (year, currency)
ORDER BY year, position.rank;
