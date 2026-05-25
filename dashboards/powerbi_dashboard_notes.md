# Power BI Dashboard Notes

Use the Gold tables or dbt mart models as Power BI sources through Databricks SQL Warehouse.

## Page 1: Executive Sales Overview

Recommended visuals:

- KPI card: monthly revenue
- KPI card: total orders
- KPI card: average order value
- Line chart: revenue trend by month
- Bar chart: total orders by month
- Slicer: order month

Recommended source:

- `gold_monthly_revenue`
- `fct_monthly_revenue`

## Page 2: Product Performance

Recommended visuals:

- Bar chart: top products by item revenue
- Bar chart: top categories by revenue
- Table: product rank, items sold, orders count, item revenue, freight revenue
- Slicer: product category

Recommended source:

- `gold_top_products`

## Page 3: Customer Analytics

Recommended visuals:

- KPI card: total customers
- KPI card: average customer lifetime value
- Histogram or bar chart: orders per customer
- Map or filled map: customers by state
- Table: highest value customers

Recommended source:

- `gold_customer_lifetime_value`
- `dim_customers`

## Page 4: Delivery Performance

Recommended visuals:

- KPI card: average delivery time
- KPI card: late deliveries
- Stacked bar chart: delivery status by month
- Map or bar chart: late deliveries by state
- Line chart: average delivery delay trend

Recommended source:

- `gold_delivery_performance`

## Suggested Measures

Example Power BI measures:

```DAX
Total Revenue = SUM(fct_monthly_revenue[monthly_revenue])

Total Orders = SUM(fct_monthly_revenue[total_orders])

Average Order Value = DIVIDE([Total Revenue], [Total Orders])

Late Deliveries = SUM(gold_delivery_performance[late_deliveries])

Average Delivery Days = AVERAGE(gold_delivery_performance[average_delivery_days])
```

## Design Notes

- Keep the Executive page simple and KPI-focused.
- Use product and customer pages for drill-down analysis.
- Use delivery metrics to connect operational performance with customer experience.
- Add slicers for month, state, category, and delivery status.
