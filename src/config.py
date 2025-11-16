"""
Configurazione centralizzata per la pipeline ETL
"""
import os
from pydantic import BaseModel
from dotenv import load_dotenv

load_dotenv()


class PostgresConfig(BaseModel):
    """Configurazione PostgreSQL"""
    host: str
    port: int
    database: str
    user: str
    password: str

    @property
    def connection_string(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


class KafkaConfig(BaseModel):
    """Configurazione Kafka"""
    bootstrap_servers: str
    topic: str
    group_id: str = "spark-consumer-group"


class SparkConfig(BaseModel):
    """Configurazione Spark"""
    master: str
    app_name: str = "CDC-ETL-Pipeline"
    checkpoint_dir: str


class Config:
    """Configurazione globale dell'applicazione"""
    
    # PostgreSQL Source
    postgres_source = PostgresConfig(
        host=os.getenv("POSTGRES_SOURCE_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_SOURCE_PORT", 5432)),
        database=os.getenv("POSTGRES_SOURCE_DB", "source_db"),
        user=os.getenv("POSTGRES_SOURCE_USER", "postgres"),
        password=os.getenv("POSTGRES_SOURCE_PASSWORD", "postgres")
    )
    
    # PostgreSQL Data Warehouse
    postgres_dw = PostgresConfig(
        host=os.getenv("POSTGRES_DW_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_DW_PORT", 5432)),
        database=os.getenv("POSTGRES_DW_DB", "warehouse_db"),
        user=os.getenv("POSTGRES_DW_USER", "postgres"),
        password=os.getenv("POSTGRES_DW_PASSWORD", "postgres")
    )
    
    # Kafka
    kafka = KafkaConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_TOPIC", "cdc.events")
    )
    
    # Spark
    spark = SparkConfig(
        master=os.getenv("SPARK_MASTER", "local[*]"),
        checkpoint_dir=os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints")
    )


config = Config()

