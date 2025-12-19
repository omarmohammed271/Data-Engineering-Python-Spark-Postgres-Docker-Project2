from ingestion import spark

base_path = "/app/datasets/"


tables = {
    'customers': 'customers.csv',
    'orders': 'orders.csv',
    'order_items': 'order_items.csv',
    'payments': 'payments.csv',
    'products': 'products.csv',
    'reviews': 'reviews.csv',
    'sellers': 'sellers.csv',
}

for name, file in tables.items():
    print(f"▶️ Start {name}")

    df = (
        spark.read
        .option('header', True)
        .option('inferSchema', True)
        .csv(base_path + file)
    )

    df.write.mode('overwrite').parquet(f'Ingestion/bronze/{name}')

    print(f"✅ End {name}")

spark.stop()
print("🛑 Spark stopped")
