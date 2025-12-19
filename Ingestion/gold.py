from ingestion import spark
from pyspark.sql.functions import sum,count
customers_silver = spark.read.parquet('Ingestion/silver/customers')
orders_silver = spark.read.parquet('Ingestion/silver/orders')
order_items_silver = spark.read.parquet('Ingestion/silver/order_items')
payments_silver = spark.read.parquet('Ingestion/silver/payments')
payments_silver = spark.read.parquet('Ingestion/silver/payments')

jdbc_url = "jdbc:postgresql://postgres:5432/warehouse"
properties = {
    "user": "spark",
    "password": "spark",
    "driver": "org.postgresql.Driver"
}

print('✅ Start orders')
fact_order = (
    orders_silver
    .join(order_items_silver,'order_id')
    .groupBy(
        'order_id',
        'customer_id',
        'order_purchase_timestamp'
    )
    .agg(
        sum('price').alias('order_revenue'),
        count('order_item_id').alias('items_count')
    )
)
# fact_order.write.mode('overwrite').parquet(f'Ingestion/gold/fact_orders')
fact_order.write.mode('overwrite').jdbc(url=jdbc_url,table='fact_order',properties=properties)
print("🛑 End Orders")


# print("🛑 End Orders")
# fact_orders = spark.sql("""
#     SELECT
#         o.order_id,
#         o.customer_id,
#         o.order_purchase_timestamp,
#         SUM(oi.price)        AS order_revenue,
#         COUNT(oi.order_item_id) AS items_count
#     FROM orders_silver o
#     JOIN order_items_silver oi
#         ON o.order_id = oi.order_id
#     GROUP BY
#         o.order_id,
#         o.customer_id,
#         o.order_purchase_timestamp
# """)
print('✅ Start Customer')
dim_customer = customers_silver.select(
    "customer_id","customer_unique_id",
    "customer_city","customer_state"
)
fact_order.write.mode('overwrite').jdbc(url=jdbc_url,table='dim_cutomers',properties=properties)
# dim_customer.write.mode('overwrite').parquet(f'Ingestion/gold/dim_customer')



print("🛑 End Customer")
spark.stop()
print("🛑 Spark stopped")