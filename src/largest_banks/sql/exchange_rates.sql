-- What did one US dollar cost on the date of each list?
SELECT year, currency, units_per_usd
FROM exchange_rate
ORDER BY currency, year;
