import sys
import os
from dotenv import load_dotenv
import boto3
from pyspark.sql import SparkSession
from sqlalchemy import create_engine
from pymongo import MongoClient
import pandas as pd

class ProjectInfrastructure:
    """Simplified infrastructure for DISS project"""

    def __init__(self):
        self.bucket = "diss-project-x23267356"
        self.spark = None
        load_dotenv()
        # Database configurations
        self.postgres_config = {
            'host': 'localhost',
            'database': 'diss_results',
            'user': os.getenv("postgres_user"), 
            'password': os.getenv("postgres_password")
        }
        self.mongo_url = os.getenv("mongo_url")
        self.mongo_db_name = os.getenv("mogo_db_name")

    
    def create_spark_session(self, name="Analysis"):
        """Create Spark session with S3 support"""
        
        # Set environment paths
        os.environ["SPARK_HOME"] = "C:/spark/spark-3.4.0-bin-hadoop3"
        os.environ["HADOOP_HOME"] = "C:/hadoop"
        os.environ["PYSPARK_PYTHON"] = sys.executable
        
        # Create Spark session
        self.spark = SparkSession.builder \
            .appName(name) \
            .master("local[*]") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.ui.enabled", "false") \
            .config("spark.driver.host", "localhost") \
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("s3a_access_key")) \
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("s3a_secret_key")) \
            .config("spark.hadoop.fs.s3a.endpoint", "s3.eu-west-1.amazonaws.com") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("ERROR")
        
        # Store both for compatibility
        self.sc = self.spark.sparkContext
        self.sqlContext = self.spark
        
        print(f"Spark session created: {name}")
        print(f"Using {self.spark.sparkContext.defaultParallelism} CPU cores")
        
        # Return both for backward compatibility
        return self.sc, self.sqlContext
    
    def read_csv_from_s3(self, filename):
        """Read CSV from S3 blob storage"""
        s3_path = f"s3a://{self.bucket}/raw_data/{filename}"
        df = self.spark.read.csv(s3_path, header=True, inferSchema=True)
        print(f"Loaded from S3: {filename} ({df.count():,} rows)")
        return df
    
    def read_json_from_s3(self, filename):

        """Read JSON from S3 blob storage"""
        s3_path = f"s3a://{self.bucket}/raw_data/{filename}"
        df = self.spark.read.option("multiLine", True).json(s3_path)
        print(f"Loaded JSON from S3: {filename} ({df.count():,} rows)")
        return df
    
    def get_postgres_engine(self):
        """Returns a SQLAlchemy engine connected to PostgreSQL"""
        config = self.postgres_config
        url = f"postgresql://{config['user']}:{config['password']}@{config['host']}/{config['database']}"
        return create_engine(url)
    
    def get_mongo_db(self):
        """Return MongoDB database connection"""
        client = MongoClient(self.mongo_url)
        return client[self.mongo_db_name]
    
    def save_dataframe_to_postgres(self, df, table_name):
        """Save DataFrame to PostgreSQL"""
        try:
            # Convert Spark DataFrame to Pandas if needed
            if hasattr(df, 'toPandas'):
                pandas_df = df.toPandas()
            else:
                pandas_df = df
            
            # Create connection string
            conn_str = f"postgresql://{self.postgres_config['user']}:{self.postgres_config['password']}@{self.postgres_config['host']}/{self.postgres_config['database']}"
            engine = create_engine(conn_str)
            
            # Save to PostgreSQL
            pandas_df.to_sql(table_name, engine, if_exists='replace', index=False)
            print(f"Saved {len(pandas_df)} rows to PostgreSQL table: {table_name}")
            
        except Exception as e:
            print(f"PostgreSQL save error: {e}")
    
    def save_dict_to_mongo(self, data, collection_name):
        """Save data to MongoDB"""
        try:
            client = MongoClient(self.mongo_url)
            db = client['diss_results']
            collection = db[collection_name]
            
            if isinstance(data, list):
                result = collection.insert_many(data)
                print(f"Saved {len(result.inserted_ids)} documents to MongoDB: {collection_name}")
            else:
                result = collection.insert_one(data)
                print(f"Saved 1 document to MongoDB: {collection_name}")
                
        except Exception as e:
            print(f"MongoDB save error: {e}")
    
    def stop_and_exit(self):
        """Stop Spark and exit cleanly without SUCCESS messages"""
        try:
            if hasattr(self, 'spark') and self.spark:
                self.spark.stop()
                print("Spark session stopped")
            elif hasattr(self, 'sc') and self.sc:
                self.sc.stop()
                print("Spark session stopped")
        except:
            pass
        
        print("Analysis completed")
        # Simple exit without subprocess messages
        import sys
        sys.exit(1)

# Test setup
if __name__ == "__main__":
    print("DISS Project Infrastructure Setup")
    print("Configuration ready for analysis")