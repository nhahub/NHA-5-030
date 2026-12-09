-- COMMAND ----------
-- DBTITLE 1,1. YoY Renewable Capacity Growth
WITH yearly_capacity AS (
    SELECT
        year,
        total_renewable_capacity_mw,
        LAG(total_renewable_capacity_mw) OVER (ORDER BY year) AS prev_year_capacity
    FROM workspace.gold.obt_egypt_energy
    WHERE total_renewable_capacity_mw IS NOT NULL
)
SELECT
    year,
    total_renewable_capacity_mw,
    ROUND(
        (total_renewable_capacity_mw - prev_year_capacity)
        / NULLIF(prev_year_capacity, 0) * 100,
        2
    ) AS yoy_growth_pct
FROM yearly_capacity
ORDER BY year DESC;

-- COMMAND ----------
-- DBTITLE 2,2. Solar and Wind Share of Renewable Capacity
SELECT
    year,
    total_renewable_capacity_mw,
    solar_capacity_mw,
    wind_capacity_mw,
    hydro_capacity_mw,
    ROUND(solar_capacity_mw / NULLIF(total_renewable_capacity_mw, 0) * 100, 2) AS solar_share_pct,
    ROUND(wind_capacity_mw  / NULLIF(total_renewable_capacity_mw, 0) * 100, 2) AS wind_share_pct
FROM workspace.gold.obt_egypt_energy
WHERE total_renewable_capacity_mw IS NOT NULL
ORDER BY year DESC;

-- COMMAND ----------
-- DBTITLE 3,3. Decade Averages for World Bank Indicators
SELECT
    decade,
    ROUND(AVG(electricity_access_pct), 2) AS avg_electricity_access_pct,
    ROUND(AVG(renewable_consumption_pct), 2) AS avg_renewable_consumption_pct,
    ROUND(AVG(energy_use_kg_oil_eq_pc), 2) AS avg_energy_use_kg_oil_eq_pc
FROM workspace.gold.obt_egypt_energy
GROUP BY decade
ORDER BY decade DESC;

-- COMMAND ----------
-- DBTITLE 4,4. Latest 15 Rows Preview
SELECT *
FROM workspace.gold.obt_egypt_energy
ORDER BY year DESC
LIMIT 15;
