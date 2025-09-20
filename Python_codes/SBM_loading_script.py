import cx_Oracle
import pandas as pd
import numpy as np
import os
import sys
from datetime import datetime

# =========================
# Oracle Client Init
# =========================
ORACLE_CLIENT_LIB_DIR = r"C:\Oracle\instantclient-basic-windows.x64-21.19.0.0.0dbru\instantclient_21_19"

try:
    cx_Oracle.init_oracle_client(lib_dir=ORACLE_CLIENT_LIB_DIR)
    print(f"Oracle Client initialized from: {ORACLE_CLIENT_LIB_DIR}")
except Exception as e:
    print(f"Oracle client initialization error: {e}")
    sys.exit(1)


# =========================
# Load Master CSVs
# =========================
def load_masters():
    input_master = pd.read_csv(r'C:\Users\Admin\OneDrive - TREOHM ANALYTICS PRIVATE LIMITED\Documents\Pyspark_codes\input_master.csv')
    output_master = pd.read_csv(r'C:\Users\Admin\OneDrive - TREOHM ANALYTICS PRIVATE LIMITED\Documents\Pyspark_codes\output_master.csv')
    connection_master = pd.read_csv(r'C:\Users\Admin\OneDrive - TREOHM ANALYTICS PRIVATE LIMITED\Documents\Pyspark_codes\connection_master.csv')
    run_param = pd.read_csv(r'C:\Users\Admin\OneDrive - TREOHM ANALYTICS PRIVATE LIMITED\Documents\Pyspark_codes\run_parameter.csv')
    return input_master, output_master, connection_master, run_param


# =========================
# Get Connection Details
# =========================
def get_connection_details(db_name, connection_master):
    conn = connection_master[(connection_master['DB_NAME'] == db_name) &
                             (connection_master['IS_ACTIVE'].astype(str).str.upper().isin(['Y', '1']))]
    if conn.empty:
        raise Exception(f"No active connection found for DB: {db_name}")
    return conn.iloc[0].to_dict()


# =========================
# Create Oracle Connection
# =========================
def create_oracle_conn(conn_details):
    dsn = cx_Oracle.makedsn(
        conn_details['HOST'],
        int(conn_details['PORT']),
        service_name=conn_details['SERVICE_NAME']
    )
    conn = cx_Oracle.connect(
        user=conn_details['USERNAME'],
        password=conn_details['PASSWORD'],
        dsn=dsn
    )
    return conn


# =========================
# Convert DataFrame to cx_Oracle-safe list
# =========================
def df_to_oracle_safe(df):
    safe_rows = []
    for row in df.itertuples(index=False, name=None):
        safe_row = []
        for val in row:
            if pd.isna(val):
                safe_row.append(None)
            elif isinstance(val, (np.integer, int)):
                safe_row.append(int(val))
            elif isinstance(val, (np.floating, float)):
                safe_row.append(float(val))
            elif isinstance(val, (np.bool_, bool)):
                safe_row.append(bool(val))
            else:
                safe_row.append(str(val))
        safe_rows.append(safe_row)
    return safe_rows


# =========================
# Extract Data
# =========================
def extract_data(input_row, connection_master):
    source_db = input_row['SOURCE_DB_NAME']
    conn_details = get_connection_details(source_db, connection_master)

    if conn_details['DB_TYPE'] == 'Oracle':
        conn = create_oracle_conn(conn_details)
        cursor = conn.cursor()
        query = f"SELECT * FROM {input_row['SOURCE_SCHEMA']}.{input_row['SOURCE_TABLE_NAME']}"
        cursor.execute(query)

        columns = [desc[0] for desc in cursor.description]

        rows = []
        while True:
            chunk = cursor.fetchmany(10000)
            if not chunk:
                break
            rows.extend(chunk)

        df = pd.DataFrame(rows, columns=columns)
        cursor.close()
        conn.close()
        return df

    elif conn_details['DB_TYPE'] == 'CSV':
        csv_path = f"{input_row['SOURCE_TABLE_NAME']}.csv"
        return pd.read_csv(csv_path)

    else:
        raise Exception(f"Unsupported source DB_TYPE: {conn_details['DB_TYPE']}")


# =========================
# Load Data
# =========================
def load_data(df, output_row, connection_master):
    if output_row['OUTPUT_TYPE'] == 'DB':
        target_db = output_row['TARGET_DB_NAME']
        conn_details = get_connection_details(target_db, connection_master)
        if conn_details['DB_TYPE'] != 'Oracle':
            raise Exception("Only Oracle DB supported for DB load currently")

        conn = create_oracle_conn(conn_details)
        cursor = conn.cursor()

        # Create table if not exists (all VARCHAR2)
        columns = [f"{col} VARCHAR2(4000)" for col in df.columns]
        create_sql = f"CREATE TABLE {output_row['TARGET_SCHEMA']}.{output_row['TARGET_TABLE_NAME']} ({','.join(columns)})"
        try:
            cursor.execute(create_sql)
        except cx_Oracle.DatabaseError:
            pass  # Table exists

        # Insert data safely
        safe_rows = df_to_oracle_safe(df)
        cols = ",".join(df.columns)
        values = ",".join([":" + str(i + 1) for i in range(len(df.columns))])
        insert_sql = f"INSERT INTO {output_row['TARGET_SCHEMA']}.{output_row['TARGET_TABLE_NAME']} ({cols}) VALUES ({values})"
        cursor.executemany(insert_sql, safe_rows)

        conn.commit()
        cursor.close()
        conn.close()

    elif output_row['OUTPUT_TYPE'] == 'CSV':
        output_path = output_row['OUTPUT_FILE_PATH']
        os.makedirs(output_path, exist_ok=True)
        filename = os.path.join(output_path, f"{output_row['INPUT_ID']}_{output_row['TARGET_TABLE_NAME'] or 'output'}.csv")
        df.to_csv(filename, index=False)

    else:
        raise Exception(f"Unsupported OUTPUT_TYPE: {output_row['OUTPUT_TYPE']}")


# =========================
# Update Run Parameter
# =========================
def update_run_param(run_param_df, input_id, db_name, status):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    new_row = {
        'RUN_PARAM_ID': len(run_param_df) + 1,
        'INPUT_ID': input_id,
        'DB_NAME': db_name,
        'LAST_LCHG_TIME': now,
        'RUN_DATETIME': now,
        'STATUS': status
    }
    run_param_df = pd.concat([run_param_df, pd.DataFrame([new_row])], ignore_index=True)
    run_param_df.to_csv("run_parameter.csv", index=False)


# =========================
# Main ETL
# =========================
def main():
    input_master, output_master, connection_master, run_param = load_masters()

    for _, input_row in input_master[input_master['ACTIVE_FLAG'] == 'Y'].iterrows():
        try:
            print(f"Processing Input_ID: {input_row['INPUT_ID']}")
            df = extract_data(input_row, connection_master)

            out_rows = output_master[output_master['INPUT_ID'] == input_row['INPUT_ID']]
            for _, out_row in out_rows.iterrows():
                load_data(df, out_row, connection_master)

            update_run_param(run_param, input_row['INPUT_ID'], input_row['SOURCE_DB_NAME'], "SUCCESS")

        except Exception as e:
            print(f"Error processing Input_ID {input_row['INPUT_ID']}: {e}")
            update_run_param(run_param, input_row['INPUT_ID'], input_row['SOURCE_DB_NAME'], "FAILED")


if __name__ == "__main__":
    main()
