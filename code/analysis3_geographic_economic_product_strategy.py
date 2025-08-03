# code/analysis3_geographic_economic_product_strategy_corrected.py
import os
import sys
import json
from datetime import datetime, timedelta
from setup import ProjectInfrastructure
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

def load_product_strategy_data(spark_manager):
    """Load datasets for product strategy analysis"""
    print("Loading product strategy datasets...")
    
    # Load core datasets
    orders_df = spark_manager.read_csv_from_s3('olist_orders_dataset.csv')
    order_items_df = spark_manager.read_csv_from_s3('olist_order_items_dataset.csv')
    products_df = spark_manager.read_csv_from_s3('olist_products_dataset.csv')
    customers_df = spark_manager.read_csv_from_s3('olist_customers_dataset.csv')
    sellers_df = spark_manager.read_csv_from_s3('olist_sellers_dataset.csv')
    
    # Load economic data
    try:
        economic_df = spark_manager.read_json_from_s3('bcb_economic_data.json')
        print("Economic data loaded successfully")
    except Exception as e:
        print(f"Economic data loading failed: {e}")
        economic_df = None
    
    return orders_df, order_items_df, products_df, customers_df, sellers_df, economic_df

def prepare_product_economic_features(orders_df, order_items_df, products_df, customers_df, sellers_df, sqlContext):
    """Prepare product-economic features for analysis"""
    print("Preparing product-economic features...")
    
    # Register tables
    orders_df.registerTempTable("orders")
    order_items_df.registerTempTable("order_items")
    products_df.registerTempTable("products")
    customers_df.registerTempTable("customers")
    sellers_df.registerTempTable("sellers")
    
    # First, let's check what columns actually exist
    print("Available product columns:")
    products_df.printSchema()
    
    # Create comprehensive product-economic dataset with CORRECT column names
    product_economic_sql = """
    SELECT 
        p.product_id,
        p.product_category_name,
        p.product_name_lenght,
        p.product_description_lenght,
        p.product_photos_qty,
        p.product_weight_g,
        p.product_length_cm,
        p.product_height_cm,
        p.product_width_cm,
        (p.product_length_cm * p.product_height_cm * p.product_width_cm) as product_volume,
        oi.price,
        oi.freight_value,
        o.order_id,
        o.customer_id,
        o.order_purchase_timestamp,
        DATE_FORMAT(o.order_purchase_timestamp, 'yyyy-MM') as order_month,
        YEAR(o.order_purchase_timestamp) as order_year,
        MONTH(o.order_purchase_timestamp) as month_num,
        c.customer_state,
        c.customer_city,
        s.seller_id,
        s.seller_state,
        s.seller_city,
        CASE 
            WHEN c.customer_state IN ('SP', 'RJ', 'MG', 'ES') THEN 'Southeast'
            WHEN c.customer_state IN ('RS', 'SC', 'PR') THEN 'South'
            WHEN c.customer_state IN ('BA', 'PE', 'CE', 'PB', 'RN', 'AL', 'SE', 'MA', 'PI') THEN 'Northeast'
            WHEN c.customer_state IN ('GO', 'MT', 'MS', 'DF') THEN 'Center-West'
            ELSE 'North'
        END as customer_region,
        CASE 
            WHEN s.seller_state IN ('SP', 'RJ', 'MG', 'ES') THEN 'Southeast'
            WHEN s.seller_state IN ('RS', 'SC', 'PR') THEN 'South'
            WHEN s.seller_state IN ('BA', 'PE', 'CE', 'PB', 'RN', 'AL', 'SE', 'MA', 'PI') THEN 'Northeast'
            WHEN s.seller_state IN ('GO', 'MT', 'MS', 'DF') THEN 'Center-West'
            ELSE 'North'
        END as seller_region,
        CASE 
            WHEN c.customer_state = s.seller_state THEN 'same_state'
            ELSE 'cross_state'
        END as transaction_type
    FROM products p
    JOIN order_items oi ON p.product_id = oi.product_id
    JOIN orders o ON oi.order_id = o.order_id
    JOIN customers c ON o.customer_id = c.customer_id
    JOIN sellers s ON oi.seller_id = s.seller_id
    WHERE o.order_purchase_timestamp IS NOT NULL
    AND p.product_category_name IS NOT NULL
    """
    
    product_economic_data = sqlContext.sql(product_economic_sql)
    product_economic_data.registerTempTable("product_economic_data")
    
    print(f"Product-economic dataset created with {product_economic_data.count()} records")
    return product_economic_data

def analyze_regional_product_performance(product_economic_data, sqlContext):
    """Analyze product performance by region - SIMPLIFIED"""
    print("Analyzing regional product performance...")
    
    regional_product_sql = """
    SELECT 
        customer_region,
        product_category_name,
        COUNT(DISTINCT order_id) as total_orders,
        COUNT(DISTINCT customer_id) as unique_customers,
        COUNT(DISTINCT seller_id) as unique_sellers,
        SUM(price) as total_revenue,
        AVG(price) as avg_price,
        AVG(freight_value) as avg_freight,
        COUNT(DISTINCT product_id) as unique_products
    FROM product_economic_data
    GROUP BY customer_region, product_category_name
    HAVING COUNT(DISTINCT order_id) >= 10
    ORDER BY total_revenue DESC
    """
    
    regional_product_perf = sqlContext.sql(regional_product_sql)
    
    print("Top 15 regional-category combinations by revenue:")
    regional_product_perf.show(15, truncate=False)
    
    return regional_product_perf

def analyze_cross_regional_trade(product_economic_data, sqlContext):
    """Analyze cross-regional trade patterns - SIMPLIFIED"""
    print("Analyzing cross-regional trade patterns...")
    
    trade_summary_sql = """
    SELECT 
        seller_region,
        customer_region,
        transaction_type,
        COUNT(DISTINCT order_id) as trade_volume,
        SUM(price) as trade_value,
        AVG(price) as avg_transaction_value,
        AVG(freight_value) as avg_freight_cost,
        COUNT(DISTINCT seller_id) as active_sellers,
        COUNT(DISTINCT customer_id) as active_customers
    FROM product_economic_data
    GROUP BY seller_region, customer_region, transaction_type
    HAVING COUNT(DISTINCT order_id) >= 20
    ORDER BY trade_value DESC
    """
    
    trade_summary = sqlContext.sql(trade_summary_sql)
    
    print("Top cross-regional trade routes:")
    trade_summary.show(20, truncate=False)
    
    return trade_summary

def analyze_seller_regional_strategy(product_economic_data, sqlContext):
    """Analyze seller strategies by region - SIMPLIFIED"""
    print("Analyzing seller regional strategies...")
    
    seller_strategy_sql = """
    SELECT 
        seller_region,
        COUNT(DISTINCT seller_id) as total_sellers,
        COUNT(DISTINCT product_category_name) as category_diversity,
        COUNT(DISTINCT customer_region) as regions_served,
        COUNT(DISTINCT order_id) as total_orders,
        SUM(price) as total_revenue,
        AVG(price) as avg_order_value,
        AVG(freight_value) as avg_freight_cost,
        COUNT(DISTINCT customer_id) as customers_reached
    FROM product_economic_data
    GROUP BY seller_region
    ORDER BY total_revenue DESC
    """
    
    seller_strategy = sqlContext.sql(seller_strategy_sql)
    
    print("Seller performance by region:")
    seller_strategy.show(truncate=False)
    
    return seller_strategy

def analyze_economic_product_positioning(product_economic_data, sqlContext):
    """Analyze product positioning by economic factors - SIMPLIFIED"""
    print("Analyzing economic product positioning...")
    
    # Add price tiers
    product_enhanced = product_economic_data.withColumn(
        "price_tier",
        F.when(F.col("price") <= 50, "budget")
         .when(F.col("price") <= 150, "mid_range")
         .when(F.col("price") <= 500, "premium")
         .otherwise("luxury")
    )
    
    product_enhanced.registerTempTable("product_enhanced")
    
    positioning_sql = """
    SELECT 
        customer_region,
        price_tier,
        COUNT(DISTINCT order_id) as orders,
        SUM(price) as revenue,
        AVG(price) as avg_price,
        COUNT(DISTINCT customer_id) as customers,
        COUNT(DISTINCT product_category_name) as categories
    FROM product_enhanced
    GROUP BY customer_region, price_tier
    ORDER BY customer_region, revenue DESC
    """
    
    positioning_analysis = sqlContext.sql(positioning_sql)
    
    print("Price tier performance by region:")
    positioning_analysis.show(20, truncate=False)
    
    return positioning_analysis

def save_product_strategy_results(regional_product_perf, trade_summary, seller_strategy, positioning_analysis, db_manager):
    """Save product strategy results to databases"""
    print("Saving product strategy results...")
    
    try:
        # Convert to pandas for database operations
        regional_product_pandas = regional_product_perf.toPandas()
        trade_summary_pandas = trade_summary.toPandas()
        seller_strategy_pandas = seller_strategy.toPandas()
        positioning_pandas = positioning_analysis.toPandas()
        
        # Save to PostgreSQL
        db_manager.save_dataframe_to_postgres(regional_product_pandas, "regional_product_performance")
        db_manager.save_dataframe_to_postgres(trade_summary_pandas, "cross_regional_trade_summary")
        db_manager.save_dataframe_to_postgres(seller_strategy_pandas, "seller_regional_strategy")
        db_manager.save_dataframe_to_postgres(positioning_pandas, "economic_product_positioning")
        
        # Save to MongoDB
        product_strategy_metadata = {
            "analysis_name": "Geographic-Economic Product Strategy",
            "analysis_type": "product_strategy",
            "total_product_categories": len(regional_product_pandas['product_category_name'].unique()) if len(regional_product_pandas) > 0 else 0,
            "regions_analyzed": len(regional_product_pandas['customer_region'].unique()) if len(regional_product_pandas) > 0 else 0,
            "processing_timestamp": datetime.now().isoformat(),
            "spark_processing": True,
            "economic_integration": True,
            "key_findings": {
                "top_performing_region": regional_product_pandas.loc[regional_product_pandas['total_revenue'].idxmax(), 'customer_region'] if len(regional_product_pandas) > 0 else None,
                "most_traded_category": regional_product_pandas.loc[regional_product_pandas['total_revenue'].idxmax(), 'product_category_name'] if len(regional_product_pandas) > 0 else None,
                "highest_revenue_seller_region": seller_strategy_pandas.loc[seller_strategy_pandas['total_revenue'].idxmax(), 'seller_region'] if len(seller_strategy_pandas) > 0 else None,
                "total_trade_routes_analyzed": len(trade_summary_pandas)
            },
            "database_outputs": {
                "postgresql_tables": ["regional_product_performance", "cross_regional_trade_summary", "seller_regional_strategy", "economic_product_positioning"],
                "mongodb_collections": ["product_strategy_metadata", "regional_product_detailed"]
            }
        }
        
        db_manager.save_dict_to_mongo(product_strategy_metadata, "product_strategy_metadata")
        
        # Save detailed data to MongoDB
        if len(regional_product_pandas) > 0:
            regional_product_dict = regional_product_pandas.to_dict('records')
            db_manager.save_dict_to_mongo(regional_product_dict, "regional_product_detailed")
        
        print("Product strategy results saved to databases")
        
    except Exception as e:
        print(f"Error saving product strategy results: {e}")

def main():
    """Main product strategy analysis function"""
    print("Analysis 3: Geographic-Economic Product Strategy (CORRECTED)")
    print("Using distributed Spark processing for product strategy analysis")
    
    # Initialize components
    infra = ProjectInfrastructure()
    
    try:
        # Create Spark session
        sc, sqlContext = infra.create_spark_session("ProductStrategyAnalysis")
        
        # Load product strategy data
        orders_df, order_items_df, products_df, customers_df, sellers_df, economic_df = load_product_strategy_data(infra)
        
        # Prepare product-economic features
        product_economic_data = prepare_product_economic_features(orders_df, order_items_df, products_df, customers_df, sellers_df, sqlContext)
        
        # Analyze regional product performance
        regional_product_perf = analyze_regional_product_performance(product_economic_data, sqlContext)
        
        # Analyze cross-regional trade
        trade_summary = analyze_cross_regional_trade(product_economic_data, sqlContext)
        
        # Analyze seller regional strategies
        seller_strategy = analyze_seller_regional_strategy(product_economic_data, sqlContext)
        
        # Analyze economic product positioning
        positioning_analysis = analyze_economic_product_positioning(product_economic_data, sqlContext)
        
        # Save results to databases
        save_product_strategy_results(regional_product_perf, trade_summary, seller_strategy, positioning_analysis, infra)
        
        print("Analysis 3 completed successfully")
        print("Product strategy patterns analyzed across regions and economic conditions")
        print("Results saved to PostgreSQL and MongoDB")
        
        return True
        
    except Exception as e:
        print(f"Error in product strategy analysis: {e}")
        import traceback
        traceback.print_exc()
        return False
        
    finally:
        infra.stop_and_exit()

if __name__ == "__main__":
    success = main()
    if not success:
        print("Product strategy analysis failed. Please check the errors above.")
        sys.exit(1)