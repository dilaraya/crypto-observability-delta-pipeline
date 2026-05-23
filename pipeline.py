import pandas as pd
from datetime import datetime
import os
import great_expectations as gx
from deltalake.writer import write_deltalake

def fetch_crypto_data(scenario="bozuk"):
    # step 1: simulate api response with mock data
    if scenario == "temiz":
        mock_api_response = {
            "coin_id": ["bitcoin", "ethereum", "solana", "cardano", "ripple"],
            "price_usd": [65000.0, 3400.0, 145.20, 0.45, 0.55],
            "volume_24h": [28000000000, 15000000000, 3500000000, 400000000, 800000000],
            "fetched_at": [datetime.now().isoformat() for _ in range(5)]
        }
    else:
        mock_api_response = {
            "coin_id": ["bitcoin", "ethereum", "solana", "cardano", "ripple"],
            "price_usd": [65000.0, 3400.0, 0.0, 0.45, None],
            "volume_24h": [28000000000, 15000000000, 3500000000, 400000000, 800000000],
            "fetched_at": [datetime.now().isoformat() for _ in range(5)]
        }
    return pd.DataFrame(mock_api_response)

def send_slack_alert(alert_message):
    print(f"\n[alert system triggered]: {alert_message}")

def validate_data(df: pd.DataFrame) -> bool:
    # step 2: data quality control layer via great expectations
    print("\n--- starting data quality checks... ---")
    gx_df = gx.from_pandas(df)
    results = []
    
    # price column validation rules
    res1 = gx_df.expect_column_values_to_not_be_null(column="price_usd")
    results.append(res1)
    
    res2 = gx_df.expect_column_values_to_be_between(column="price_usd", min_value=0.00001, max_value=1000000.0)
    results.append(res2)
    
    all_passed = all(res["success"] for res in results)
    
    if not all_passed:
        failed_tests = []
        for res in results:
            if not res["success"]:
                rule_name = res["expectation_config"]["expectation_type"]
                unexpected_count = res["result"].get("unexpected_count", "unknown")
                failed_tests.append(f"- {rule_name} (failed row count: {unexpected_count})")
        
        error_details = "\n".join(failed_tests)
        send_slack_alert(f"data quality issue detected! failed tests:\n{error_details}")
    else:
        print("data validation passed successfully.")
        
    return all_passed

def write_to_postgres(df: pd.DataFrame):
    # step 3a: write clean data to relational database
    print("\nwriting data to postgresql...")
    try:
        from sqlalchemy import create_engine
        engine = create_engine('postgresql://postgres:1234@localhost:5433/crypto_db')
        df.to_sql('daily_crypto_prices', engine, if_exists='append', index=False)
        print("postgresql write operation successful!")
    except Exception as e:
        print(f"postgresql connection failed, skipping step. error: {e}")

def write_to_delta_lake(df: pd.DataFrame):
    # step 3b: save data to local data lake using delta format with partitioning
    print("\nwriting data to delta lake format...")
    
    df['fetched_at_dt'] = pd.to_datetime(df['fetched_at'])
    df['year'] = df['fetched_at_dt'].dt.strftime('%Y')
    df['month'] = df['fetched_at_dt'].dt.strftime('%m')
    df['day'] = df['fetched_at_dt'].dt.strftime('%d')
    df = df.drop(columns=['fetched_at_dt'])
    
    storage_path = "./data_lake/crypto_delta_table"
    
    write_deltalake(
        table_or_uri=storage_path,
        data=df,
        partition_by=["year", "month", "day"],
        mode="append"
    )
    print(f"delta lake write operation successful! destination: {storage_path}")

if __name__ == "__main__":
    # options: "temiz" or "bozuk"
    SECILEN_SENARYO = "temiz" 
    
    print(f"=== pipeline started (scenario: {SECILEN_SENARYO.upper()}) ===")
    
    raw_data = fetch_crypto_data(scenario=SECILEN_SENARYO)
    
    if validate_data(raw_data):
        print("\nveri temiz! dagitim islemleri baslatiliyor...")
        
        write_to_postgres(raw_data)
        write_to_delta_lake(raw_data)
        
        print("\ntum surec basariyla tamamlandi")
    else:
        print("\npipeline durduruldu! veritabanlarina hicbir veri yazilmadi")