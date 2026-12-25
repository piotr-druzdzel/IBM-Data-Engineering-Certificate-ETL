-- Which revisions of the article do the lists come from?
SELECT year, balance_sheet_date, source, revision, saved, count(*) AS banks
FROM bank_list
JOIN position USING (year)
GROUP BY year
ORDER BY year;
