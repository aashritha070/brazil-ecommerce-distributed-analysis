import pandas as pd
import numpy as np
import os
import json
from datetime import datetime
import matplotlib.pyplot as plt
import seaborn as sns

def setup_output_directories():
    base_dir = "../output"
    dirs = ["visualizations", "csv_exports", "reports", "charts"]
    created_dirs = {}

    for dir_name in dirs:
        dir_path = os.path.join(base_dir, dir_name)
        os.makedirs(dir_path, exist_ok=True)
        created_dirs[dir_name] = dir_path
        print(f"Output directory ready: {dir_path}")

    return created_dirs

def load_and_analyze_data(csv_dir="../output/csv_exports"):
    print("Loading and analyzing extracted data...")
    datasets = {}

    key_files = [
        "customer_segments",
        "monthly_sales_trends",
        "regional_product_performance",
        "cluster_summary",
        "seasonal_patterns",
        "category_performance"
    ]

    for file_name in key_files:
        file_path = os.path.join(csv_dir, f"{file_name}.csv")
        if os.path.exists(file_path):
            try:
                df = pd.read_csv(file_path)
                datasets[file_name] = df
                print(f"Loaded {file_name}: {len(df)} rows")
            except Exception as e:
                print(f"Error loading {file_name}: {e}")

    print(f"Successfully loaded {len(datasets)} datasets")
    return datasets

def create_regional_analysis_visualization(datasets, output_dirs):
    print("Creating regional analysis visualizations...")
    charts_created = []

    df = datasets.get("regional_product_performance")
    if df is not None and "customer_region" in df.columns and "total_revenue" in df.columns:
        regional_revenue = df.groupby("customer_region")["total_revenue"].sum().sort_values(ascending=False)

        plt.figure(figsize=(12, 8))
        bars = plt.bar(regional_revenue.index, regional_revenue.values)
        plt.title("Total Revenue by Region", fontsize=16, fontweight='bold')
        plt.xlabel("Region")
        plt.ylabel("Total Revenue (R$)")
        plt.xticks(rotation=45)

        for bar in bars:
            height = bar.get_height()
            plt.text(bar.get_x() + bar.get_width() / 2., height, f'R${height:,.0f}', ha='center', va='bottom')

        plt.tight_layout()
        chart_path = os.path.join(output_dirs["charts"], "regional_revenue_analysis.png")
        plt.savefig(chart_path, dpi=300, bbox_inches='tight')
        plt.close()

        charts_created.append(("Regional Revenue Analysis", chart_path))
        print(f"Saved: {chart_path}")

        regional_summary = pd.DataFrame({
            "Region": regional_revenue.index,
            "Total_Revenue": regional_revenue.values,
            "Market_Share_Pct": (regional_revenue.values / regional_revenue.sum() * 100).round(2)
        })
        summary_path = os.path.join(output_dirs["csv_exports"], "regional_analysis_summary.csv")
        regional_summary.to_csv(summary_path, index=False)
        print(f"Saved data: {summary_path}")

    return charts_created

def create_temporal_analysis_visualization(datasets, output_dirs):
    print("Creating temporal analysis visualizations...")
    charts_created = []

    df = datasets.get("monthly_sales_trends")
    if df is not None and "order_month" in df.columns and "total_revenue" in df.columns:
        df_sorted = df.sort_values("order_month")

        plt.figure(figsize=(14, 8))
        plt.plot(range(len(df_sorted)), df_sorted["total_revenue"], marker='o', linewidth=2)
        plt.title("Monthly Revenue Trends", fontsize=16, fontweight='bold')
        plt.xlabel("Month")
        plt.ylabel("Total Revenue (R$)")
        plt.xticks(range(len(df_sorted)), df_sorted["order_month"], rotation=45)

        z = np.polyfit(range(len(df_sorted)), df_sorted["total_revenue"], 1)
        p = np.poly1d(z)
        plt.plot(range(len(df_sorted)), p(range(len(df_sorted))), "r--", label="Trend Line")

        plt.legend()
        plt.grid(True, alpha=0.3)
        plt.tight_layout()

        chart_path = os.path.join(output_dirs["charts"], "monthly_revenue_trends.png")
        plt.savefig(chart_path, dpi=300, bbox_inches='tight')
        plt.close()

        charts_created.append(("Monthly Revenue Trends", chart_path))
        print(f"Saved: {chart_path}")

    sp_df = datasets.get("seasonal_patterns")
    if sp_df is not None and "season" in sp_df.columns and "avg_revenue_per_month" in sp_df.columns:
        plt.figure(figsize=(10, 6))
        bars = plt.bar(sp_df["season"], sp_df["avg_revenue_per_month"])
        plt.title("Average Revenue by Season", fontsize=16, fontweight='bold')
        plt.xlabel("Season")
        plt.ylabel("Average Monthly Revenue (R$)")

        for bar in bars:
            height = bar.get_height()
            plt.text(bar.get_x() + bar.get_width() / 2., height, f'R${height:,.0f}', ha='center', va='bottom')

        plt.tight_layout()
        chart_path = os.path.join(output_dirs["charts"], "seasonal_revenue_patterns.png")
        plt.savefig(chart_path, dpi=300, bbox_inches='tight')
        plt.close()

        charts_created.append(("Seasonal Revenue Patterns", chart_path))
        print(f"Saved: {chart_path}")

    return charts_created

def create_customer_analysis_visualization(datasets, output_dirs):
    print("Creating customer analysis visualizations...")
    charts_created = []

    df = datasets.get("cluster_summary")
    if df is not None:
        if "cluster_label" in df.columns and "cluster_size" in df.columns:
            plt.figure(figsize=(12, 8))

            plt.subplot(1, 2, 1)
            plt.pie(df["cluster_size"], labels=df["cluster_label"], autopct='%1.1f%%')
            plt.title("Customer Segment Distribution", fontweight='bold')

            plt.subplot(1, 2, 2)
            bars = plt.bar(df["cluster_label"], df["cluster_size"])
            plt.title("Customer Segment Sizes", fontweight='bold')
            plt.xlabel("Segment")
            plt.ylabel("Number of Customers")
            plt.xticks(rotation=45)

            for bar in bars:
                height = bar.get_height()
                plt.text(bar.get_x() + bar.get_width() / 2., height, f'{int(height):,}', ha='center', va='bottom')

            plt.tight_layout()
            chart_path = os.path.join(output_dirs["charts"], "customer_segment_analysis.png")
            plt.savefig(chart_path, dpi=300, bbox_inches='tight')
            plt.close()

            charts_created.append(("Customer Segment Analysis", chart_path))
            print(f"Saved: {chart_path}")

        if "avg_spent" in df.columns:
            plt.figure(figsize=(10, 6))
            bars = plt.bar(df["cluster_label"], df["avg_spent"])
            plt.title("Average Customer Value by Segment", fontsize=16, fontweight='bold')
            plt.xlabel("Customer Segment")
            plt.ylabel("Average Spending (R$)")
            plt.xticks(rotation=45)

            for bar in bars:
                height = bar.get_height()
                plt.text(bar.get_x() + bar.get_width() / 2., height, f'R${height:,.0f}', ha='center', va='bottom')

            plt.tight_layout()
            chart_path = os.path.join(output_dirs["charts"], "customer_value_by_segment.png")
            plt.savefig(chart_path, dpi=300, bbox_inches='tight')
            plt.close()

            charts_created.append(("Customer Value by Segment", chart_path))
            print(f"Saved: {chart_path}")

    return charts_created

def create_category_popularity_chart(datasets, output_dirs):
    print("Creating simplified product category popularity chart...")
    df = datasets.get("category_performance")
    if df is None:
        print("Missing dataset: category_performance")
        return []

    df_sorted = df.sort_values("avg_monthly_orders", ascending=False)

    plt.figure(figsize=(12, 6))
    sns.barplot(data=df_sorted, x="product_category_name", y="avg_monthly_orders", palette="viridis")
    plt.title("Top Product Categories by Average Monthly Orders", fontsize=16, fontweight='bold')
    plt.xlabel("Product Category")
    plt.ylabel("Avg Monthly Orders")
    plt.xticks(rotation=45, ha='right')
    plt.tight_layout()

    chart_path = os.path.join(output_dirs["charts"], "fig7_category_popularity_overall.png")
    plt.savefig(chart_path, dpi=300, bbox_inches='tight')
    plt.close()

    print(f"Saved: {chart_path}")
    return [("Top Product Categories (No Region Breakdown)", chart_path)]

def create_seller_customer_heatmap(datasets, output_dirs):
    print("Creating seller-to-customer ratio heatmap...")
    df = datasets.get("regional_product_performance")
    if df is None:
        print("Missing dataset: regional_product_performance")
        return []

    agg_df = df.groupby("customer_region")[["unique_customers", "unique_sellers"]].sum().reset_index()
    agg_df["seller_customer_ratio"] = agg_df["unique_sellers"] / agg_df["unique_customers"]
    heat_df = pd.DataFrame(agg_df.set_index("customer_region")["seller_customer_ratio"])
    heat_df.columns = ["Seller/Customer Ratio"]

    plt.figure(figsize=(8, 6))
    sns.heatmap(heat_df, annot=True, cmap="YlGnBu", fmt=".2f")
    plt.title("Figure 6: Seller-to-Customer Ratio by Region", fontsize=14, fontweight="bold")
    plt.ylabel("")
    plt.tight_layout()

    chart_path = os.path.join(output_dirs["charts"], "fig6_seller_customer_heatmap.png")
    plt.savefig(chart_path, dpi=300, bbox_inches="tight")
    plt.close()

    print(f"Saved: {chart_path}")
    return [("Seller-to-Customer Heatmap", chart_path)]

def create_cross_analysis_insights(datasets, output_dirs):
    print("Generating cross-analysis insights...")
    insights = {
        "analysis_timestamp": datetime.now().isoformat(),
        "datasets_analyzed": list(datasets.keys()),
        "key_findings": {},
        "recommendations": []
    }

    # Regional
    if "regional_product_performance" in datasets:
        df = datasets["regional_product_performance"]
        regional_revenue = df.groupby("customer_region")["total_revenue"].sum().sort_values(ascending=False)
        insights["key_findings"]["regional_analysis"] = {
            "top_performing_region": regional_revenue.index[0],
            "top_region_revenue": float(regional_revenue.iloc[0]),
            "total_regions": len(regional_revenue),
            "revenue_concentration": float((regional_revenue.iloc[0] / regional_revenue.sum()) * 100)
        }
        insights["recommendations"].append(f"Focus on expanding success model in {regional_revenue.index[0]}")

    # Customer
    if "cluster_summary" in datasets:
        df = datasets["cluster_summary"]
        top_segment = df.loc[df["avg_spent"].idxmax()]
        insights["key_findings"]["customer_analysis"] = {
            "most_valuable_segment": top_segment["cluster_label"],
            "highest_avg_spending": float(top_segment["avg_spent"]),
            "total_segments": len(df)
        }
        insights["recommendations"].append(f"Develop retention programs for {top_segment['cluster_label']} segment")

    # Temporal
    if "monthly_sales_trends" in datasets:
        df = datasets["monthly_sales_trends"]
        insights["key_findings"]["temporal_analysis"] = {
            "total_revenue_analyzed": float(df["total_revenue"].sum()),
            "average_monthly_revenue": float(df["total_revenue"].mean()),
            "months_analyzed": len(df)
        }

    path = os.path.join(output_dirs["reports"], "cross_analysis_insights.json")
    with open(path, "w") as f:
        json.dump(insights, f, indent=2)
    print(f"Insights saved: {path}")

    # Executive summary
    summary = []
    for analysis, metrics in insights["key_findings"].items():
        for metric, value in metrics.items():
            summary.append({
                "Analysis_Type": analysis,
                "Metric": metric,
                "Value": value,
                "Category": "Key_Finding"
            })
    for i, rec in enumerate(insights["recommendations"]):
        summary.append({
            "Analysis_Type": "Strategic",
            "Metric": f"Recommendation_{i+1}",
            "Value": rec,
            "Category": "Business_Action"
        })
    summary_df = pd.DataFrame(summary)
    summary_path = os.path.join(output_dirs["csv_exports"], "executive_summary.csv")
    summary_df.to_csv(summary_path, index=False)
    print(f"Executive summary saved: {summary_path}")

    return insights

def generate_final_report(all_charts, insights, output_dirs):
    print("Generating final comprehensive report...")

    report = {
        "report_title": "DISS Project: Follow-up Analysis Results",
        "generation_timestamp": datetime.now().isoformat(),
        "analysis_summary": {
            "total_visualizations_created": len(all_charts),
            "datasets_analyzed": len(insights["datasets_analyzed"]),
            "key_findings_count": len(insights["key_findings"]),
            "recommendations_count": len(insights["recommendations"])
        },
        "visualizations_created": all_charts,
        "key_insights": insights["key_findings"],
        "business_recommendations": insights["recommendations"],
        "files_generated": output_dirs
    }

    path = os.path.join(output_dirs["reports"], "comprehensive_followup_report.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
    print(f"Comprehensive report saved: {path}")

    return report

def main():
    print("COMPLETE FOLLOW-UP ANALYSIS WITH VISUALIZATIONS")
    output_dirs = setup_output_directories()
    datasets = load_and_analyze_data()

    if not datasets:
        print("ERROR: No datasets loaded.")
        return False

    all_charts = []
    all_charts += create_regional_analysis_visualization(datasets, output_dirs)
    all_charts += create_temporal_analysis_visualization(datasets, output_dirs)
    all_charts += create_customer_analysis_visualization(datasets, output_dirs)
    all_charts += create_category_popularity_chart(datasets, output_dirs)
    all_charts += create_seller_customer_heatmap(datasets, output_dirs)

    insights = create_cross_analysis_insights(datasets, output_dirs)
    generate_final_report(all_charts, insights, output_dirs)

    print("SUCCESS: Follow-up analysis completed.")
    return True

if __name__ == "__main__":
    if main():
        print("\nALL FILES READY FOR SUBMISSION")
    else:
        print("\nFOLLOW-UP ANALYSIS FAILED")
