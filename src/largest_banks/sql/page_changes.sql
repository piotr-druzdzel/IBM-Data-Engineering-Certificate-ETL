-- Which figures in the top ten of a year-end page differ from the list, and by how much?
-- `reported_for`: the date of the bank's own report that has the new figure, if we know it.
SELECT
    page.year,
    shown.rank,
    listed.rank AS listed_rank,
    bank.name,
    listed.assets_usd_bn AS listed_usd_bn,
    shown.assets_usd_bn  AS shown_usd_bn,
    100 * (shown.assets_usd_bn / listed.assets_usd_bn - 1) AS change_percent,
    reported_total.balance_sheet_date AS reported_for
FROM year_end_page AS page
JOIN year_end_position AS shown ON shown.year = page.year AND shown.rank <= 10
JOIN position AS listed ON listed.year = page.shows AND listed.bank = shown.bank
JOIN bank ON bank.bank = shown.bank
LEFT JOIN reported_total
    ON reported_total.bank = shown.bank
    AND bank.currency = 'USD'
    AND round(reported_total.amount_bn, 2) = shown.assets_usd_bn
WHERE shown.assets_usd_bn <> listed.assets_usd_bn
ORDER BY page.year, shown.rank;
