-- How close are the figures in the lists to what the banks reported themselves?
WITH compared AS (
    SELECT
        bank,
        year,
        100 * (position.assets_own_bn / reported_total.amount_bn - 1) AS difference_percent
    FROM reported_total
    JOIN bank_list USING (balance_sheet_date)
    JOIN position USING (year, bank)
)
SELECT
    bank.name,
    bank.currency,
    count(*)                AS lists,
    min(difference_percent) AS lowest_percent,
    max(difference_percent) AS highest_percent
FROM compared
JOIN bank USING (bank)
GROUP BY bank
ORDER BY max(abs(difference_percent));
