-- At the end of each year, did the top ten on the page still match the list that it shows?
SELECT
    page.year,
    page.saved,
    page.column_header,
    bank_list.balance_sheet_date,
    count(*) FILTER (WHERE shown.assets_usd_bn IS NOT listed.assets_usd_bn) AS changed_figures,
    count(*) FILTER (WHERE shown.rank IS NOT listed.rank)                   AS changed_ranks
FROM year_end_page AS page
JOIN bank_list ON bank_list.year = page.shows
JOIN year_end_position AS shown ON shown.year = page.year AND shown.rank <= 10
LEFT JOIN position AS listed ON listed.year = page.shows AND listed.bank = shown.bank
GROUP BY page.year
ORDER BY page.year;
