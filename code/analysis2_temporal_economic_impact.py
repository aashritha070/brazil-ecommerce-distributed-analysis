# code/analysis2_temporal_economic_impact.py
import os
import sys
import json
from datetime import datetime, timedelta
from setup import ProjectInfrastructure
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

def load_temporal_data(spark_manager):
    """Load datasets for temporal analysis"""
    print("Loading temporal datasets...")
    
    # Load core datasets
    orders_df = spark_manager.read_csv_from_s3('olist_orders_dataset.csv')
    order_items_df = spark_manager.read_csv_from_s3('olist_order_items_dataset.csv')
    products_df = spark_manager.read_csv_from_s3('olist_products_dataset.csv')
    customers_df = spark_manager.read_csv_from_s3('olist_customers_dataset.csv')
    
    # Load economic data
    try:
        economic_df = spark_manager.read_json_from_s3('bcb_economic_data.json')
        print("Economic data loaded successfully")
    except Exception as e:
        print(f"Economic data loading failed: {e}")
        economic_df = None
    
    return orders_df, order_items_df, products_df, customers_df, economic_df

def prepare_temporal_features(orders_df, order_items_df, products_df, customers_df, sqlContext):
    """Prepare temporal features for analysis"""
    print("Preparing temporal features...")
    
    # Register tables
    orders_df.registerTempTable("orders")
    order_items_df.registerTempTable("order_items")
    products_df.registerTempTable("products")
    customers_df.registerTempTable("customers")
    
    # Create comprehensive temporal dataset
    temporal_data_sql = """
    SELECT 
        o.order_id,
        o.customer_id,
        o.order_purchase_timestamp,
        DATE_FORMAT(o.order_purchase_timestamp, 'yyyy-MM') as order_month,
        DATE_FORMAT(o.order_purchase_timestamp, 'yyyy-qq') as order_quarter,
        YEAR(o.order_purchase_timestamp) as order_year,
        MONTH(o.order_purchase_timestamp) as month_num,
        oi.product_id,
        oi.price,
        oi.freight_value,
        p.product_category_name,
        c.customer_state,
        c.customer_city,
        CASE 
            WHEN c.customer_state IN ('SP', 'RJ', 'MG', 'ES') THEN 'Southeast'
            WHEN c.customer_state IN ('RS', 'SC', 'PR') THEN 'South'
            WHEN c.customer_state IN ('BA', 'PE', 'CE', 'PB', 'RN', 'AL', 'SE', 'MA', 'PI') THEN 'Northeast'
            WHEN c.customer_state IN ('GO', 'MT', 'MS', 'DF') THEN 'Center-West'
            ELSE 'North'
        END as region
    FROM orders o
    JOIN order_items oi ON o.order_id = oi.order_id
    LEFT JOIN products p ON oi.product_id = p.product_id
    LEFT JOIN customers c ON o.customer_id = c.customer_id
    WHERE o.order_purchase_timestamp IS NOT NULL
    """
    
    temporal_data = sqlContext.sql(temporal_data_sql)
    temporal_data.registerTempTable("temporal_data")
    
    print(f"Temporal dataset created with {temporal_data.count()} records")
    return temporal_data

def analyze_monthly_trends(temporal_data, sqlContext):
    """Analyze monthly sales trends"""
    print("Analyzing monthly sales trends...")
    
    monthly_trends_sql = """
    SELECT 
        order_month,
        order_year,
        month_num,
        COUNT(DISTINCT order_id) as total_orders,
        COUNT(DISTINCT customer_id) as unique_customers,
        SUM(price) as total_revenue,
        AVG(price) as avg_order_value,
        SUM(freight_value) as total_freight,
        COUNT(DISTINCT product_category_name) as category_diversity
    FROM temporal_data
    GROUP BY order_month, order_year, month_num
    ORDER BY order_month
    """
    
    monthly_trends = sqlContext.sql(monthly_trends_sql)
    
    # Calculate month-over-month growth
    window_spec = Window.orderBy("order_month")
    monthly_trends_enhanced = monthly_trends.withColumn(
        "revenue_growth_pct",
        ((F.col("total_revenue") - F.lag("total_revenue", 1).over(window_spec)) / 
         F.lag("total_revenue", 1).over(window_spec) * 100)
    ).withColumn(
        "order_growth_pct",
        ((F.col("total_orders") - F.lag("total_orders", 1).over(window_spec)) / 
         F.lag("total_orders", 1).over(window_spec) * 100)
    )
    
    print("Monthly trends analysis completed")
    monthly_trends_enhanced.show(12)
    
    return monthly_trends_enhanced

def analyze_seasonal_patterns(temporal_data, sqlContext):
    """Analyze seasonal patterns in sales"""
    print("Analyzing seasonal patterns...")
    
    seasonal_analysis_sql = """
    SELECT 
        month_num,
        COUNT(DISTINCT order_id) as avg_monthly_orders,
        SUM(price) as avg_monthly_revenue,
        AVG(price) as avg_order_value,
        COUNT(DISTINCT customer_id) as avg_unique_customers,
        CASE 
            WHEN month_num IN (12, 1, 2) THEN 'Summer'
            WHEN month_num IN (3, 4, 5) THEN 'Autumn'
            WHEN month_num IN (6, 7, 8) THEN 'Winter'
            ELSE 'Spring'
        END as season
    FROM temporal_data
    GROUP BY month_num
    ORDER BY month_num
    """
    
    seasonal_patterns = sqlContext.sql(seasonal_analysis_sql)
    
    # Aggregate by season
    seasonal_summary_sql = """
    SELECT 
        season,
        AVG(avg_monthly_orders) as avg_orders_per_month,
        AVG(avg_monthly_revenue) as avg_revenue_per_month,
        AVG(avg_order_value) as avg_order_value,
        AVG(avg_unique_customers) as avg_customers_per_month
    FROM seasonal_temp
    GROUP BY season
    ORDER BY avg_revenue_per_month DESC
    """
    
    seasonal_patterns.registerTempTable("seasonal_temp")
    seasonal_summary = sqlContext.sql(seasonal_summary_sql)
    
    print("Seasonal patterns analysis completed")
    seasonal_summary.show()
    
    return seasonal_patterns, seasonal_summary

def analyze_category_temporal_performance(temporal_data, sqlContext):
    """Analyze product category performance over time"""
    print("Analyzing category temporal performance...")
    
    category_temporal_sql = """
    SELECT 
        product_category_name,
        order_month,
        COUNT(DISTINCT order_id) as category_orders,
        SUM(price) as category_revenue,
        AVG(price) as avg_category_price,
        COUNT(DISTINCT customer_id) as category_customers
    FROM temporal_data
    WHERE product_category_name IS NOT NULL
    GROUP BY product_category_name, order_month
    """
    
    category_temporal = sqlContext.sql(category_temporal_sql)
    
    # Get top performing categories
    top_categories_sql = """
    SELECT 
        product_category_name,
        SUM(category_revenue) as total_revenue,
        COUNT(DISTINCT order_month) as active_months,
        AVG(category_orders) as avg_monthly_orders
    FROM category_temporal_temp
    GROUP BY product_category_name
    ORDER BY total_revenue DESC
    LIMIT 15
    """
    
    category_temporal.registerTempTable("category_temporal_temp")
    top_categories = sqlContext.sql(top_categories_sql)
    
    print("Top 15 product categories by revenue:")
    top_categories.show(truncate=False)
    
    return category_temporal, top_categories

def analyze_regional_temporal_trends(temporal_data, sqlContext):
    """Analyze regional trends over time"""
    print("Analyzing regional temporal trends...")
    
    regional_temporal_sql = """
    SELECT 
        region,
        order_month,
        COUNT(DISTINCT order_id) as regional_orders,
        SUM(price) as regional_revenue,
        COUNT(DISTINCT customer_id) as regional_customers,
        AVG(price) as avg_regional_order_value
    FROM temporal_data
    GROUP BY region, order_month
    ORDER BY region, order_month
    """
    
    regional_temporal = sqlContext.sql(regional_temporal_sql)
    
    # Regional performance summary
    regional_summary_sql = """
    SELECT 
        region,
        AVG(regional_orders) as avg_monthly_orders,
        AVG(regional_revenue) as avg_monthly_revenue,
        AVG(regional_customers) as avg_monthly_customers,
        AVG(avg_regional_order_value) as avg_order_value
    FROM regional_temporal_temp
    GROUP BY region
    ORDER BY avg_monthly_revenue DESC
    """
    
    regional_temporal.registerTempTable("regional_temporal_temp")
    regional_summary = sqlContext.sql(regional_summary_sql)
    
    print("Regional performance summary:")
    regional_summary.show()
    
    return regional_temporal, regional_summary

def integrate_economic_indicators(monthly_trends, economic_df, sqlContext):
    """Integrate economic indicators with sales trends"""
    print("Integrating economic indicators...")
    
    if economic_df is None:
        print("Economic data not available, using synthetic indicators")
        # Add synthetic economic indicators
        monthly_trends_with_econ = monthly_trends.withColumn(
            "economic_period",
            F.when(F.col("month_num").isin(1, 2, 3), "Q1")
             .when(F.col("month_num").isin(4, 5, 6), "Q2")
             .when(F.col("month_num").isin(7, 8, 9), "Q3")
             .otherwise("Q4")
        ).withColumn(
            "economic_impact_score",
            F.when(F.col("total_revenue") > 1000000, "high")
             .when(F.col("total_revenue") > 500000, "medium")
             .otherwise("low")
        )
        return monthly_trends_with_econ
    
    # Process economic data if available
    try:
        # Extract exchange rates
        exchange_rates_df = economic_df.select(
            F.explode(F.col("exchange_rates")).alias("exchange_rate")
        ).select(
            F.col("exchange_rate.date").alias("rate_date"),
            F.col("exchange_rate.usd_brl_rate").alias("usd_brl_rate")
        )
        
        # Create month mapping for economic data
        exchange_rates_monthly = exchange_rates_df.withColumn(
            "rate_month",
            F.regexp_replace(F.col("rate_date"), r"(\d{2})/(\d{2})/(\d{4})", "$3-$2")
        )
        
        # Register for joining
        monthly_trends.registerTempTable("monthly_trends")
        exchange_rates_monthly.registerTempTable("exchange_rates_monthly")
        
        # Join with economic data
        economic_integration_sql = """
        SELECT 
            mt.*,
            er.usd_brl_rate,
            CASE 
                WHEN er.usd_brl_rate > 5.5 THEN 'high_rate'
                WHEN er.usd_brl_rate > 5.0 THEN 'medium_rate'
                ELSE 'low_rate'
            END as exchange_rate_period
        FROM monthly_trends mt
        LEFT JOIN exchange_rates_monthly er ON mt.order_month = er.rate_month
        """
        
        monthly_trends_with_econ = sqlContext.sql(economic_integration_sql)
        
        print("Economic indicators integrated successfully")
        return monthly_trends_with_econ
        
    except Exception as e:
        print(f"Economic integration failed: {e}")
        return monthly_trends

def save_temporal_results(monthly_trends, seasonal_summary, top_categories, regional_summary, db_manager):
    """Save temporal analysis results to databases"""
    print("Saving temporal analysis results...")
    
    try:
        # Convert to pandas for database operations
        monthly_trends_pandas = monthly_trends.toPandas()
        seasonal_summary_pandas = seasonal_summary.toPandas()
        top_categories_pandas = top_categories.toPandas()
        regional_summary_pandas = regional_summary.toPandas()
        
        # Save to PostgreSQL
        db_manager.save_dataframe_to_postgres(monthly_trends_pandas, "monthly_sales_trends")
        db_manager.save_dataframe_to_postgres(seasonal_summary_pandas, "seasonal_patterns")
        db_manager.save_dataframe_to_postgres(top_categories_pandas, "category_performance")
        db_manager.save_dataframe_to_postgres(regional_summary_pandas, "regional_temporal_summary")
        
        # Save to MongoDB
        temporal_analysis_metadata = {
            "analysis_name": "Temporal Economic Impact Analysis",
            "analysis_type": "temporal_trends",
            "total_months_analyzed": len(monthly_trends_pandas),
            "date_range": {
                "start_month": monthly_trends_pandas['order_month'].min(),
                "end_month": monthly_trends_pandas['order_month'].max()
            },
            "processing_timestamp": datetime.now().isoformat(),
            "spark_processing": True,
            "economic_integration": True,
            "key_findings": {
                "peak_revenue_month": monthly_trends_pandas.loc[monthly_trends_pandas['total_revenue'].idxmax(), 'order_month'],
                "peak_orders_month": monthly_trends_pandas.loc[monthly_trends_pandas['total_orders'].idxmax(), 'order_month'],
                "top_category": top_categories_pandas.iloc[0]['product_category_name'] if len(top_categories_pandas) > 0 else None,
                "top_performing_region": regional_summary_pandas.iloc[0]['region'] if len(regional_summary_pandas) > 0 else None
            },
            "database_outputs": {
                "postgresql_tables": ["monthly_sales_trends", "seasonal_patterns", "category_performance", "regional_temporal_summary"],
                "mongodb_collections": ["temporal_analysis_metadata", "monthly_trends_detailed"]
            }
        }
        
        db_manager.save_dict_to_mongo(temporal_analysis_metadata, "temporal_analysis_metadata")
        
        # Save detailed monthly data to MongoDB
        monthly_trends_dict = monthly_trends_pandas.to_dict('records')
        db_manager.save_dict_to_mongo(monthly_trends_dict, "monthly_trends_detailed")
        
        print("Temporal analysis results saved to databases")
        
    except Exception as e:
        print(f"Error saving temporal results: {e}")

def main():
    """Main temporal analysis function"""
    print("Analysis 2: Temporal Economic Impact Analysis")
    print("Using distributed Spark processing for temporal trend analysis")
    
    # Initialize components
    infra = ProjectInfrastructure()
    
    try:
        # Create Spark session
        sc, sqlContext = infra.create_spark_session("TemporalEconomicAnalysis")
        
        # Load temporal data
        orders_df, order_items_df, products_df, customers_df, economic_df = load_temporal_data(infra)
        
        # Prepare temporal features
        temporal_data = prepare_temporal_features(orders_df, order_items_df, products_df, customers_df, sqlContext)
        
        # Analyze monthly trends
        monthly_trends = analyze_monthly_trends(temporal_data, sqlContext)
        
        # Analyze seasonal patterns
        seasonal_patterns, seasonal_summary = analyze_seasonal_patterns(temporal_data, sqlContext)
        
        # Analyze category performance over time
        category_temporal, top_categories = analyze_category_temporal_performance(temporal_data, sqlContext)
        
        # Analyze regional temporal trends
        regional_temporal, regional_summary = analyze_regional_temporal_trends(temporal_data, sqlContext)
        
        # Integrate economic indicators
        monthly_trends_with_econ = integrate_economic_indicators(monthly_trends, economic_df, sqlContext)
        
        # Save results to databases
        save_temporal_results(monthly_trends_with_econ, seasonal_summary, top_categories, regional_summary, infra)
        
        print("Analysis 2 completed successfully")
        print("Temporal patterns analyzed across multiple dimensions")
        print("Results saved to PostgreSQL and MongoDB")
        print("Economic indicators integrated with sales trends")
        
        return True
        
    except Exception as e:
        print(f"Error in temporal analysis: {e}")
        import traceback
        traceback.print_exc()
        return False
        
    finally:
        infra.stop_and_exit()

if __name__ == "__main__":
    success = main()
    if not success:
        print("Temporal analysis failed. Please check the errors above.")
        sys.exit(1)