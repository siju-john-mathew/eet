# Generate DEV CREATE TABLE scripts using PROD schemas
# Read-only: does not modify PROD or DEV
 
TABLES = [
    "aspect.silver_daily_price_report",
    "reuters.natgas_forex_eur_usd",
    "reuters.natgas_eur_usd"
]
 
for table_name in TABLES:
 
    prod_path = get_table_path(
        PROD_WORKSPACE_ID,
        PROD_LAKEHOUSE_ID,
        table_name
    )
 
    df = spark.read.format("delta").load(prod_path)
 
    columns = []
 
    for field in df.schema.fields:
        data_type = field.dataType.simpleString()
        nullable = "" if field.nullable else " NOT NULL"
 
        columns.append(
            f"    `{field.name}` {data_type}{nullable}"
        )
 
    schema_name, short_name = table_name.split(".", 1)
 
    create_sql = f"""
CREATE TABLE IF NOT EXISTS `{schema_name}`.`{short_name}` (
{",\n".join(columns)}
)
USING DELTA;
"""
 
    print(f"\n-- {table_name}")
    print(create_sql)