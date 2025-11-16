"""
Consumer PySpark per processing eventi CDC da Kafka
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, lit, current_timestamp, 
    to_date, year, month, dayofmonth, dayofweek, 
    quarter, date_format, when, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, BooleanType
)
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))

from loguru import logger
import json
from config import config


class SparkCDCProcessor:
    
    def __init__(self):
        self.spark = None
        self.initialize_spark()
        
    def initialize_spark(self):
        """Inizializza Spark Session con configurazioni ottimizzate"""
        logger.info("Inizializzazione Spark Session")
        
        self.spark = SparkSession.builder \
            .appName(config.spark.app_name) \
            .master(config.spark.master) \
            .config("spark.sql.streaming.checkpointLocation", config.spark.checkpoint_dir) \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.jars.packages", 
                   "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                   "org.postgresql:postgresql:42.7.0") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .config("spark.streaming.stopGracefullyOnShutdown", "true") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark Session inizializzata")
    
    def get_cdc_schema(self):
        """
        Schema per eventi CDC Debezium
        
        Debezium produce eventi con struttura:
        {
            "before": {...},  # Stato prima del cambiamento
            "after": {...},   # Stato dopo il cambiamento
            "source": {...},  # Metadata sorgente
            "op": "c|u|d|r", # Operation: create, update, delete, read
            "ts_ms": 123456  # Timestamp
        }
        """
        return StructType([
            StructField("before", StringType(), True),
            StructField("after", StringType(), True),
            StructField("source", StructType([
                StructField("db", StringType(), True),
                StructField("table", StringType(), True),
                StructField("ts_ms", StringType(), True),
            ]), True),
            StructField("op", StringType(), True),
            StructField("ts_ms", StringType(), True),
        ])
    
    def read_kafka_stream(self):
        """Legge lo stream da Kafka"""
        logger.info(f"Connessione a Kafka: {config.kafka.bootstrap_servers}")
        
        try:
            stream_df = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", config.kafka.bootstrap_servers) \
                .option("subscribe", config.kafka.topic) \
                .option("startingOffsets", "latest") \
                .option("failOnDataLoss", "false") \
                .option("maxOffsetsPerTrigger", "1000") \
                .load()
            
            logger.info("Stream Kafka connesso")
            return stream_df
        except Exception as e:
            logger.error(f"Errore connessione Kafka: {e}")
            raise
    
    def parse_cdc_events(self, stream_df):
        """
        Parsifica gli eventi CDC dal formato Debezium
        Gestisce gracefully input malformato
        """
        logger.info("Parsing eventi CDC")
        
        # Converti value da bytes a string
        parsed_df = stream_df.selectExpr(
            "CAST(key AS STRING) as key",
            "CAST(value AS STRING) as value",
            "topic",
            "partition",
            "offset",
            "timestamp as kafka_timestamp"
        )
        
        # Parse JSON con gestione errori
        schema = self.get_cdc_schema()
        
        parsed_df = parsed_df.withColumn(
            "parsed_value",
            from_json(col("value"), schema)
        )
        
        # Estrai campi CDC
        parsed_df = parsed_df.select(
            col("key"),
            col("kafka_timestamp"),
            col("parsed_value.before").alias("before"),
            col("parsed_value.after").alias("after"),
            col("parsed_value.source.db").alias("source_db"),
            col("parsed_value.source.table").alias("source_table"),
            col("parsed_value.op").alias("operation"),
            col("parsed_value.ts_ms").alias("event_timestamp")
        )
        
        # Filter eventi validi (gestione malformed input)
        parsed_df = parsed_df.filter(
            col("operation").isNotNull() & 
            col("source_table").isNotNull()
        )
        
        logger.info("Eventi CDC parsificati")
        return parsed_df
    
    def process_customers(self, cdc_df):
        """Processa eventi customers e aggiorna dim_customers"""
        customers_df = cdc_df.filter(col("source_table") == "customers")
        
        # Parse del campo 'after' (contiene i nuovi dati)
        customer_schema = StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("email", StringType(), True),
            StructField("name", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("address", StringType(), True),
        ])
        
        processed = customers_df.withColumn(
            "customer_data",
            from_json(col("after"), customer_schema)
        ).select(
            col("customer_data.customer_id").alias("customer_id"),
            col("customer_data.email").alias("email"),
            col("customer_data.name").alias("name"),
            col("customer_data.phone").alias("phone"),
            col("customer_data.address").alias("address"),
            col("operation"),
            current_timestamp().alias("processed_at")
        ).filter(col("customer_id").isNotNull())
        
        return processed
    
    def process_products(self, cdc_df):
        """Processa eventi products e aggiorna dim_products"""
        products_df = cdc_df.filter(col("source_table") == "products")
        
        product_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("sku", StringType(), True),
            StructField("name", StringType(), True),
            StructField("description", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("category", StringType(), True),
        ])
        
        processed = products_df.withColumn(
            "product_data",
            from_json(col("after"), product_schema)
        ).select(
            col("product_data.product_id").alias("product_id"),
            col("product_data.sku").alias("sku"),
            col("product_data.name").alias("name"),
            col("product_data.description").alias("description"),
            col("product_data.price").alias("price"),
            col("product_data.category").alias("category"),
            col("operation"),
            current_timestamp().alias("processed_at")
        ).filter(col("product_id").isNotNull())
        
        return processed
    
    def process_orders(self, cdc_df):
        """Processa eventi orders e aggiorna fact_orders"""
        orders_df = cdc_df.filter(col("source_table") == "orders")
        
        order_schema = StructType([
            StructField("order_id", IntegerType(), True),
            StructField("customer_id", IntegerType(), True),
            StructField("order_date", StringType(), True),
            StructField("status", StringType(), True),
            StructField("total_amount", DoubleType(), True),
        ])
        
        processed = orders_df.withColumn(
            "order_data",
            from_json(col("after"), order_schema)
        ).select(
            col("order_data.order_id").alias("order_id"),
            col("order_data.customer_id").alias("customer_id"),
            col("order_data.order_date").alias("order_date"),
            col("order_data.status").alias("status"),
            col("order_data.total_amount").alias("total_amount"),
            col("operation"),
            current_timestamp().alias("processed_at")
        ).filter(col("order_id").isNotNull())
        
        # Aggiungi date key per dim_date
        processed = processed.withColumn(
            "order_date_key",
            date_format(to_date(col("order_date")), "yyyyMMdd").cast(IntegerType())
        )
        
        return processed
    
    def process_order_items(self, cdc_df):
        """Processa eventi order_items e aggiorna fact_order_items"""
        items_df = cdc_df.filter(col("source_table") == "order_items")
        
        item_schema = StructType([
            StructField("order_item_id", IntegerType(), True),
            StructField("order_id", IntegerType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("subtotal", DoubleType(), True),
            StructField("created_at", StringType(), True),
        ])
        
        processed = items_df.withColumn(
            "item_data",
            from_json(col("after"), item_schema)
        ).select(
            col("item_data.order_item_id").alias("order_item_id"),
            col("item_data.order_id").alias("order_id"),
            col("item_data.product_id").alias("product_id"),
            col("item_data.quantity").alias("quantity"),
            col("item_data.unit_price").alias("unit_price"),
            col("item_data.subtotal").alias("subtotal"),
            col("item_data.created_at").alias("created_at"),
            col("operation"),
            current_timestamp().alias("processed_at")
        ).filter(col("order_item_id").isNotNull())
        
        # Aggiungi date key
        processed = processed.withColumn(
            "order_date_key",
            date_format(to_date(col("created_at")), "yyyyMMdd").cast(IntegerType())
        )
        
        return processed
    
    def write_to_postgres(self, batch_df, batch_id, table_name):
        """
        Scrive batch nel PostgreSQL Data Warehouse
        Usa upsert per gestire duplicati
        """
        if batch_df.isEmpty():
            logger.debug(f"Batch {batch_id} vuoto per {table_name}")
            return
        
        try:
            logger.info(f"Scrittura batch {batch_id} in {table_name}: {batch_df.count()} record")
            
            # JDBC URL
            jdbc_url = f"jdbc:postgresql://{config.postgres_dw.host}:{config.postgres_dw.port}/{config.postgres_dw.database}"
            
            properties = {
                "user": config.postgres_dw.user,
                "password": config.postgres_dw.password,
                "driver": "org.postgresql.Driver"
            }
            
            # Write con mode append (gestione upsert a livello DB)
            batch_df.write \
                .jdbc(url=jdbc_url, table=table_name, mode="append", properties=properties)
            
            logger.info(f"Batch {batch_id} scritto in {table_name}")
            
        except Exception as e:
            logger.error(f"Errore scrittura batch {batch_id} in {table_name}: {e}")
            raise
    
    def start_streaming(self):
        """
        Avvia il processing streaming
        Gestisce tutti i tipi di tabelle
        """
        logger.info("🎬 Avvio streaming pipeline...")
        
        try:
            # Leggi stream Kafka
            kafka_stream = self.read_kafka_stream()
            
            # Parse CDC events
            cdc_events = self.parse_cdc_events(kafka_stream)
            
            # Processa customers
            customers_query = self.process_customers(cdc_events) \
                .writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                             self.write_to_postgres(batch_df, batch_id, "dim_customers")) \
                .outputMode("append") \
                .option("checkpointLocation", f"{config.spark.checkpoint_dir}/customers") \
                .start()
            
            # Processa products
            products_query = self.process_products(cdc_events) \
                .writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                             self.write_to_postgres(batch_df, batch_id, "dim_products")) \
                .outputMode("append") \
                .option("checkpointLocation", f"{config.spark.checkpoint_dir}/products") \
                .start()
            
            # Processa orders
            orders_query = self.process_orders(cdc_events) \
                .writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                             self.write_to_postgres(batch_df, batch_id, "fact_orders")) \
                .outputMode("append") \
                .option("checkpointLocation", f"{config.spark.checkpoint_dir}/orders") \
                .start()
            
            # Processa order items
            items_query = self.process_order_items(cdc_events) \
                .writeStream \
                .foreachBatch(lambda batch_df, batch_id: 
                             self.write_to_postgres(batch_df, batch_id, "fact_order_items")) \
                .outputMode("append") \
                .option("checkpointLocation", f"{config.spark.checkpoint_dir}/order_items") \
                .start()
            
            logger.info("Tutte le query streaming avviate")
            logger.info("In attesa di eventi CDC")
            
            # Attendi terminazione
            self.spark.streams.awaitAnyTermination()
            
        except KeyboardInterrupt:
            logger.info("Streaming interrotto dall'utente")
        except Exception as e:
            logger.error(f"Errore nel streaming: {e}")
            raise
        finally:
            self.stop()
    
    def stop(self):
        """Ferma Spark Session"""
        if self.spark:
            logger.info("Arresto Spark Session")
            self.spark.stop()
            logger.info("Spark Session arrestata")


def main():
    logger.info("=" * 60)
    logger.info("SPARK CDC PROCESSOR - Real-Time ETL Pipeline")
    logger.info("=" * 60)
    
    processor = SparkCDCProcessor()
    processor.start_streaming()


if __name__ == "__main__":
    main()

