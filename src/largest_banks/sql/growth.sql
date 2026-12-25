-- How much did a bank grow in dollars, and how much in the currency in which it reports?
-- Every bank that is in the top twenty of the first and of the last list.
SELECT
    bank.name,
    bank.region,
    bank.currency,
    last.rank AS last_rank,
    100 * (last.assets_usd_bn / first.assets_usd_bn - 1) AS growth_usd_percent,
    100 * (last.assets_own_bn / first.assets_own_bn - 1) AS growth_own_percent
FROM position AS first
JOIN position AS last USING (bank)
JOIN bank USING (bank)
WHERE first.year = (SELECT min(year) FROM bank_list)
  AND last.year = (SELECT max(year) FROM bank_list)
ORDER BY last_rank;
