from ingestion import spark
from pyspark.sql.functions import col,to_timestamp


customers_bronze = spark.read.parquet('Ingestion/bronze/customers')
orders_bronze = spark.read.parquet('Ingestion/bronze/orders')
order_items_bronze = spark.read.parquet('Ingestion/bronze/order_items')
payments_bronze = spark.read.parquet('Ingestion/bronze/payments')
payments_bronze = spark.read.parquet('Ingestion/bronze/payments')
products_bronze = spark.read.parquet('Ingestion/bronze/products')
reviews_bronze = spark.read.parquet('Ingestion/bronze/reviews')
sellers_bronze = spark.read.parquet('Ingestion/bronze/sellers')

print('✅ Start Customers')
customers_silver = (
    customers_bronze
    .dropDuplicates(['customer_id'])
    .filter(col('customer_unique_id').isNotNull())
)
customers_silver.write.mode('overwrite').parquet(f'Ingestion/silver/customers')
print("🛑 End Customers")

print('✅ Start Orders')
orders_silver = (
    orders_bronze
    .dropDuplicates(['order_id'])
    .filter(col('customer_id').isNotNull())  
)

dates = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]
for c in dates:
   orders_silver = orders_silver.withColumn(c,to_timestamp(c)) 
orders_silver.write.mode('overwrite').parquet(f'Ingestion/silver/orders')
print("🛑 End Orders")

print('✅ Start order_items')
order_items_silver = (
    order_items_bronze
    .dropDuplicates(['order_id','order_item_id'])
    .filter(col('price').isNotNull())
    .withColumn('shipping_limit_date',to_timestamp('shipping_limit_date'))
)
order_items_silver.write.mode('overwrite').parquet(f'Ingestion/silver/order_items')
print("🛑 End order_items")

"order_id","payment_sequential","payment_type","payment_installments","payment_value"
print('✅ Start payments')
payments_silver = (
    payments_bronze
    .dropDuplicates(['order_id'])
    .filter(col('payment_type').isNotNull())
)
payments_silver.write.mode('overwrite').parquet(f'Ingestion/silver/payments')
print("🛑 End payments")

spark.stop()
print("🛑 Spark stopped")
