import pandas as pd
import os
from setup import ProjectInfrastructure
from sqlalchemy import text
import json
from datetime import datetime

def create_output_directory():
    """Create directory for CSV exports"""
    output_dir = "../output/csv_exports"
    os.makedirs(output_dir, exist_ok=True)
    return output_dir

def extract_postgresql_to_csv(db_manager, output_dir):
    """Extract all PostgreSQL tables to CSV files"""
    print("Extracting PostgreSQL tables to CSV...")
    
    # Define all tables from 4 analyses
    tables = [
        # Analysis 1: Regional Economic Customer Segmentation
        "customer_segments",
        "cluster_summary", 
        "regional_analysis",
        
        # Analysis 2: Temporal Economic Impact Analysis
        "monthly_sales_trends",
        "seasonal_patterns",
        "category_performance",
        "regional_temporal_summary",
        
        # Analysis 3: Geographic-Economic Product Strategy
        "regional_product_performance",
        "cross_regional_trade_summary",
        "seller_regional_strategy",
        "economic_product_positioning",
    ]
    
    extracted_files = []
    
    try:
        engine = db_manager.get_postgres_engine()
        
        for table_name in tables:
            try:
                with engine.connect() as conn:
                    # Check if table exists
                    result = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}"))
                    row_count = result.scalar()
                    
                    if row_count > 0:
                        # Extract table to DataFrame
                        df = pd.read_sql(f"SELECT * FROM {table_name}", conn)
                        
                        # Save to CSV
                        csv_path = os.path.join(output_dir, f"{table_name}.csv")
                        df.to_csv(csv_path, index=False)
                        
                        print(f"Extracted {table_name}: {row_count} rows -> {csv_path}")
                        extracted_files.append({
                            "table": table_name,
                            "rows": row_count,
                            "columns": len(df.columns),
                            "file": csv_path
                        })
                        
                    else:
                        print(f"Skipped {table_name}: empty table")
                        
            except Exception as e:
                print(f"Error extracting {table_name}: {e}")
        
        return extracted_files
        
    except Exception as e:
        print(f"PostgreSQL extraction error: {e}")
        return []

def extract_mongodb_to_csv(db_manager, output_dir):
    """Extract MongoDB collections to CSV files"""
    print("Extracting MongoDB collections to CSV...")
    
    collections = [
    "analysis_metadata",
    "customer_segments_detailed",
    "temporal_analysis_metadata", 
    "monthly_trends_detailed",
    "product_strategy_metadata",
    "regional_product_detailed"
]
    
    extracted_files = []
    
    try:
        db = db_manager.get_mongo_db()
        
        for collection_name in collections:
            try:
                collection = db[collection_name]
                doc_count = collection.count_documents({})
                
                if doc_count > 0:
                    # Convert MongoDB documents to DataFrame
                    documents = list(collection.find())
                    
                    # Remove MongoDB _id field and flatten nested documents
                    for doc in documents:
                        if '_id' in doc:
                            del doc['_id']
                    
                    df = pd.json_normalize(documents)
                    
                    # Save to CSV
                    csv_path = os.path.join(output_dir, f"{collection_name}.csv")
                    df.to_csv(csv_path, index=False)
                    
                    print(f"Extracted {collection_name}: {doc_count} documents -> {csv_path}")
                    extracted_files.append({
                        "collection": collection_name,
                        "documents": doc_count,
                        "columns": len(df.columns),
                        "file": csv_path
                    })
                    
                else:
                    print(f"Skipped {collection_name}: empty collection")
                    
            except Exception as e:
                print(f"Error extracting {collection_name}: {e}")
        
        return extracted_files
        
    except Exception as e:
        print(f"MongoDB extraction error: {e}")
        return []

def create_integrated_datasets(db_manager, output_dir):
    """Create integrated datasets combining multiple analyses"""
    print("Creating integrated cross-analysis datasets...")
    
    integrated_files = []
    
    try:
        engine = db_manager.get_postgres_engine()
        
        # Integrated Dataset 1: Regional Economic Overview
        regional_overview_sql = """
        SELECT 
            cs.customer_region,
            cs.cluster_label,
            COUNT(cs.customer_id) as customers_in_segment,
            AVG(cs.total_spent) as avg_customer_value,
            rpp.total_revenue as regional_product_revenue,
            rpp.unique_products as product_diversity,
            res.monthly_revenue as recent_monthly_revenue,
            res.revenue_growth_pct as revenue_growth_rate
        FROM customer_segments cs
        LEFT JOIN regional_product_performance rpp ON cs.customer_region = rpp.customer_region
        LEFT JOIN regional_economic_sensitivity res ON cs.customer_region = res.customer_region
        GROUP BY cs.customer_region, cs.cluster_label, rpp.total_revenue, rpp.unique_products, res.monthly_revenue, res.revenue_growth_pct
        """
        
        try:
            with engine.connect() as conn:
                regional_df = pd.read_sql(regional_overview_sql, conn)
                regional_csv = os.path.join(output_dir, "integrated_regional_overview.csv")
                regional_df.to_csv(regional_csv, index=False)
                
                print(f"Created integrated regional overview: {len(regional_df)} rows -> {regional_csv}")
                integrated_files.append({
                    "dataset": "integrated_regional_overview",
                    "rows": len(regional_df),
                    "file": regional_csv
                })
        except Exception as e:
            print(f"Could not create regional overview: {e}")
        
        # Integrated Dataset 2: Temporal Economic Patterns
        temporal_pattern_sql = """
        SELECT 
            mst.order_month,
            mst.order_year,
            mst.total_revenue as monthly_revenue,
            mst.revenue_growth_pct as monthly_growth,
            sp.season,
            sp.avg_revenue_per_month as seasonal_average,
            cp.product_category_name,
            cp.total_revenue as category_revenue
        FROM monthly_sales_trends mst
        LEFT JOIN seasonal_patterns sp ON mst.order_month LIKE CONCAT(sp.season, '%')
        LEFT JOIN category_performance cp ON mst.order_month = cp.order_month
        WHERE mst.order_month IS NOT NULL
        """
        
        try:
            with engine.connect() as conn:
                temporal_df = pd.read_sql(temporal_pattern_sql, conn)
                temporal_csv = os.path.join(output_dir, "integrated_temporal_patterns.csv")
                temporal_df.to_csv(temporal_csv, index=False)
                
                print(f"Created integrated temporal patterns: {len(temporal_df)} rows -> {temporal_csv}")
                integrated_files.append({
                    "dataset": "integrated_temporal_patterns", 
                    "rows": len(temporal_df),
                    "file": temporal_csv
                })
        except Exception as e:
            print(f"Could not create temporal patterns: {e}")
        
        
        # Integrated Dataset 4: Cross-Analysis Summary Metrics
        summary_metrics = []
        
        # Get summary from each analysis
        analysis_tables = [
            ("customer_segments", "Analysis 1: Customer Segmentation"),
            ("monthly_sales_trends", "Analysis 2: Temporal Analysis"),
            ("regional_product_performance", "Analysis 3: Product Strategy"),
        ]
        
        for table, analysis_name in analysis_tables:
            try:
                with engine.connect() as conn:
                    count_result = conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
                    row_count = count_result.scalar()
                    
                    # Get sample statistics
                    if table == "customer_segments":
                        stats_query = "SELECT AVG(total_spent) as avg_value, COUNT(DISTINCT customer_region) as regions FROM customer_segments"
                    elif table == "monthly_sales_trends":
                        stats_query = "SELECT AVG(total_revenue) as avg_value, COUNT(DISTINCT order_month) as periods FROM monthly_sales_trends"
                    elif table == "regional_product_performance":
                        stats_query = "SELECT AVG(total_revenue) as avg_value, COUNT(DISTINCT customer_region) as regions FROM regional_product_performance"
                    else:
                        stats_query = "SELECT AVG(total_revenue) as avg_value, COUNT(DISTINCT customer_region) as regions FROM temporal_purchasing_patterns"
                    
                    stats_result = conn.execute(text(stats_query))
                    stats = stats_result.fetchone()
                    
                    summary_metrics.append({
                        "analysis_name": analysis_name,
                        "table_name": table,
                        "total_records": row_count,
                        "avg_value": float(stats[0]) if stats[0] else 0,
                        "dimension_count": int(stats[1]) if stats[1] else 0,
                        "extraction_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    })
                    
            except Exception as e:
                print(f"Could not get stats for {table}: {e}")
        
        # Save summary metrics
        if summary_metrics:
            summary_df = pd.DataFrame(summary_metrics)
            summary_csv = os.path.join(output_dir, "cross_analysis_summary.csv")
            summary_df.to_csv(summary_csv, index=False)
            
            print(f"Created cross-analysis summary: {len(summary_df)} rows -> {summary_csv}")
            integrated_files.append({
                "dataset": "cross_analysis_summary",
                "rows": len(summary_df),
                "file": summary_csv
            })
        
        return integrated_files
        
    except Exception as e:
        print(f"Integrated dataset creation error: {e}")
        return []

def create_visualization_ready_datasets(output_dir):
    """Create specific datasets optimized for visualization tools"""
    print("Creating visualization-ready datasets...")
    
    viz_files = []
    
    try:
        # Dataset for Geographic Heatmaps
        # Combine regional data for mapping
        regional_files = [
            "customer_segments.csv",
            "regional_product_performance.csv", 
        ]
        
        geographic_data = []
        
        for file in regional_files:
            file_path = os.path.join(output_dir, file)
            if os.path.exists(file_path):
                df = pd.read_csv(file_path)
                if 'customer_region' in df.columns:
                    # Aggregate by region
                    regional_summary = df.groupby('customer_region').agg({
                        col: 'mean' if df[col].dtype in ['float64', 'int64'] else 'count'
                        for col in df.columns if col != 'customer_region'
                    }).reset_index()
                    
                    regional_summary['data_source'] = file.replace('.csv', '')
                    geographic_data.append(regional_summary)
        
        if geographic_data:
            # Combine all regional data
            combined_geographic = pd.concat(geographic_data, ignore_index=True)
            geo_csv = os.path.join(output_dir, "visualization_geographic_heatmap.csv")
            combined_geographic.to_csv(geo_csv, index=False)
            
            print(f"Created geographic heatmap dataset: {len(combined_geographic)} rows -> {geo_csv}")
            viz_files.append({
                "dataset": "visualization_geographic_heatmap",
                "rows": len(combined_geographic),
                "file": geo_csv
            })
        
        # Dataset for Time Series Analysis
        temporal_files = [
            "monthly_sales_trends.csv",
            "seasonal_patterns.csv"
        ]
        
        time_series_data = []
        
        for file in temporal_files:
            file_path = os.path.join(output_dir, file)
            if os.path.exists(file_path):
                df = pd.read_csv(file_path)
                df['data_source'] = file.replace('.csv', '')
                time_series_data.append(df)
        
        if time_series_data:
            combined_temporal = pd.concat(time_series_data, ignore_index=True)
            temporal_csv = os.path.join(output_dir, "visualization_time_series.csv")
            combined_temporal.to_csv(temporal_csv, index=False)
            
            print(f"Created time series dataset: {len(combined_temporal)} rows -> {temporal_csv}")
            viz_files.append({
                "dataset": "visualization_time_series",
                "rows": len(combined_temporal),
                "file": temporal_csv
            })
        
        return viz_files
        
    except Exception as e:
        print(f"Visualization dataset creation error: {e}")
        return []

def generate_extraction_report(pg_files, mongo_files, integrated_files, viz_files, output_dir):
    """Generate comprehensive extraction report"""
    print("Generating extraction report...")
    
    report = {
        "extraction_summary": {
            "extraction_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "total_postgresql_tables": len(pg_files),
            "total_mongodb_collections": len(mongo_files),
            "total_integrated_datasets": len(integrated_files),
            "total_visualization_datasets": len(viz_files),
            "output_directory": output_dir
        },
        "postgresql_extractions": pg_files,
        "mongodb_extractions": mongo_files,
        "integrated_datasets": integrated_files,
        "visualization_datasets": viz_files,
        "next_steps": [
            "Import CSV files into Tableau, PowerBI, R, or Python",
            "Use geographic datasets for regional heatmaps",
            "Use time series datasets for temporal trend analysis",
            "Use integrated datasets for cross-analysis insights",
            "Create executive dashboard combining all analyses"
        ],
        "recommended_visualizations": [
            "Regional economic resilience heatmap using geographic datasets",
            "Customer segment performance over time using integrated temporal data",
            "Cross-analysis correlation matrix using sensitivity datasets",
            "Executive summary dashboard combining all key metrics"
        ]
    }
    
    # Save report as JSON and CSV
    report_json = os.path.join(output_dir, "extraction_report.json")
    with open(report_json, 'w') as f:
        json.dump(report, f, indent=2)
    
    # Create CSV summary for easy viewing
    all_files = []
    
    for file_info in pg_files:
        all_files.append({
            "source": "PostgreSQL",
            "name": file_info["table"],
            "records": file_info["rows"],
            "columns": file_info["columns"],
            "file_path": file_info["file"]
        })
    
    for file_info in mongo_files:
        all_files.append({
            "source": "MongoDB", 
            "name": file_info["collection"],
            "records": file_info["documents"],
            "columns": file_info["columns"],
            "file_path": file_info["file"]
        })
    
    for file_info in integrated_files:
        all_files.append({
            "source": "Integrated",
            "name": file_info["dataset"],
            "records": file_info["rows"],
            "columns": "multiple",
            "file_path": file_info["file"]
        })
    
    for file_info in viz_files:
        all_files.append({
            "source": "Visualization",
            "name": file_info["dataset"], 
            "records": file_info["rows"],
            "columns": "multiple",
            "file_path": file_info["file"]
        })
    
    summary_df = pd.DataFrame(all_files)
    summary_csv = os.path.join(output_dir, "extraction_summary.csv")
    summary_df.to_csv(summary_csv, index=False)
    
    print(f"Extraction report saved: {report_json}")
    print(f"Extraction summary saved: {summary_csv}")
    
    return report

def main():
    """Main extraction function"""
    print("DISS PROJECT: CSV DATA EXTRACTION FOR FOLLOW-UP ANALYSIS")
    print("Extracting all analysis results for import into visualization tools")
    
    # Initialize database manager
    db_manager = ProjectInfrastructure()
    
    
    # Create output directory
    output_dir = create_output_directory()
    print(f"Output directory created: {output_dir}")
    
    # Extract PostgreSQL tables to CSV
    pg_files = extract_postgresql_to_csv(db_manager, output_dir)
    
    # Extract MongoDB collections to CSV
    mongo_files = extract_mongodb_to_csv(db_manager, output_dir)
    
    # Create integrated datasets
    integrated_files = create_integrated_datasets(db_manager, output_dir)
    
    # Create visualization-ready datasets
    viz_files = create_visualization_ready_datasets(output_dir)
    
    # Generate extraction report
    report = generate_extraction_report(pg_files, mongo_files, integrated_files, viz_files, output_dir)
    
    # Print summary
    total_files = len(pg_files) + len(mongo_files) + len(integrated_files) + len(viz_files)
    total_records = sum(f.get("rows", f.get("documents", 0)) for f in pg_files + mongo_files + integrated_files + viz_files)
    
    print(f"\nEXTRACTION COMPLETED SUCCESSFULLY")
    print(f"Total CSV files created: {total_files}")
    print(f"Total records extracted: {total_records:,}")
    print(f"Output location: {output_dir}")
    
    print(f"\nFOLLOW-UP ANALYSIS READY")
    print(f"Import CSV files into:")
    print(f"- Tableau for interactive dashboards")
    print(f"- PowerBI for business intelligence")
    print(f"- R/Python for statistical analysis")
    print(f"- Excel for quick visualization")
    
    return True

if __name__ == "__main__":
    success = main()
    
    if success:
        print("\nDATA EXTRACTION: SUCCESSFUL")
        print("Ready for follow-up analysis and visualization")
    else:
        print("\nDATA EXTRACTION: FAILED")
        print("Please check database connections and re-run")