-- Who climbed and who fell between the first and the last list?
-- Every bank that was in the top ten of one of the two. No rank means: not in the top twenty.
WITH ends AS (
    SELECT min(year) AS first_year, max(year) AS last_year FROM bank_list
)
SELECT
    bank.name,
    bank.region,
    max(rank) FILTER (WHERE year = first_year) AS first_rank,
    max(rank) FILTER (WHERE year = last_year)  AS last_rank,
    count(*) FILTER (WHERE rank <= 10)         AS lists_in_top_ten
FROM position
JOIN bank USING (bank)
CROSS JOIN ends
GROUP BY bank
HAVING min(rank) FILTER (WHERE year IN (first_year, last_year)) <= 10
ORDER BY last_rank IS NULL, last_rank, first_rank;
