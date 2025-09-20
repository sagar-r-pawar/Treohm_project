import sys
import cx_Oracle
import os
from datetime import datetime
import csv
import argparse
import time
from contextlib import contextmanager
import threading

# Path to your Oracle Instant Client directory
ORACLE_CLIENT_LIB_DIR = r"C:\Oracle\instantclient-basic-windows.x64-21.19.0.0.0dbru\instantclient_21_19"

try:
    cx_Oracle.init_oracle_client(lib_dir=ORACLE_CLIENT_LIB_DIR)
    print(f"Oracle Client initialized from: {ORACLE_CLIENT_LIB_DIR}")
except Exception as e:
    print(f"Oracle client initialization error: {e}")
    sys.exit(1)

# Configuration
DSN = cx_Oracle.makedsn("20.197.21.120", "1521", service_name="PDB1")
LOG_FILE = r"D:\Treohm_Repository\Treohm_project-1\Logs\execution_log.csv"

# Thread-safe logging
_log_lock = threading.Lock()


class DatabaseManager:
    """Manages database connections with connection pooling"""

    def __init__(self, pool_size=5):
        self.pool = cx_Oracle.SessionPool(
            user="BII_dev",
            password="Pune2023",
            dsn=DSN,
            # mode=cx_Oracle.SYSDBA,
            min=1,
            max=pool_size,
            increment=1,
            threaded=True,
            getmode=cx_Oracle.SPOOL_ATTRVAL_NOWAIT
        )

    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        conn = None
        try:
            conn = self.pool.acquire()
            yield conn
        finally:
            if conn:
                self.pool.release(conn)

    def close_pool(self):
        """Close the connection pool"""
        if hasattr(self, 'pool'):
            self.pool.close()


# Global database manager instance
db_manager = None


def initialize_db_manager(pool_size=5):
    """Initialize global database manager"""
    global db_manager
    if db_manager is None:
        db_manager = DatabaseManager(pool_size)
    return db_manager


def cleanup_db_manager():
    """Cleanup global database manager"""
    global db_manager
    if db_manager:
        db_manager.close_pool()
        db_manager = None


def log_execution(table_name, flag, table_count, process_start, process_end,
                  query_start, query_end, file_write_start, file_write_end,
                  file_count, session, status):
    """Thread-safe logging function"""
    try:
        with _log_lock:
            file_exists = os.path.isfile(LOG_FILE)
            with open(LOG_FILE, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)

                if not file_exists:
                    writer.writerow([
                        "table_name", "flag", "table_count",
                        "process_start_time", "process_end_time", "process_duration_sec",
                        "query_start_time", "query_end_time", "query_duration_sec",
                        "file_write_start_time", "file_write_end_time", "file_write_duration_sec",
                        "File_count", "session", "status"
                    ])

                # Calculate durations
                process_duration = (process_end - process_start).total_seconds()
                query_duration = (query_end - query_start).total_seconds() if query_start and query_end else 0
                file_write_duration = (
                            file_write_end - file_write_start).total_seconds() if file_write_start and file_write_end else 0

                writer.writerow([
                    table_name,
                    flag,
                    table_count,
                    process_start.strftime("%H:%M:%S.%f")[:-3],
                    process_end.strftime("%H:%M:%S.%f")[:-3],
                    f"{process_duration:.6f}",
                    query_start.strftime("%H:%M:%S.%f")[:-3] if query_start else "",
                    query_end.strftime("%H:%M:%S.%f")[:-3] if query_end else "",
                    f"{query_duration:.6f}",
                    file_write_start.strftime("%H:%M:%S.%f")[:-3] if file_write_start else "",
                    file_write_end.strftime("%H:%M:%S.%f")[:-3] if file_write_end else "",
                    f"{file_write_duration:.6f}",
                    file_count,
                    session,
                    status
                ])
    except Exception as e:
        print(f"Error writing to log file: {e}")


def get_row_count(cursor, table_name):
    """Optimized row count function"""
    query_start = datetime.now()
    cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
    count = cursor.fetchone()[0]
    query_end = datetime.now()
    return count, query_start, query_end


def extract_data_optimized(table_name, output_path):
    """Optimized data extraction with connection pooling"""
    global db_manager

    if db_manager is None:
        raise RuntimeError("Database manager not initialized")

    try:
        with db_manager.get_connection() as conn:
            cursor = conn.cursor()

            # Use array size for better fetch performance
            cursor.arraysize = 10000

            # Get row count
            table_count, count_start, count_end = get_row_count(cursor, table_name)

            # Execute main query with optimized fetch
            query_start = datetime.now()
            cursor.execute(f"SELECT * FROM {table_name}")
            col_names = [desc[0] for desc in cursor.description]

            # Write to file with streaming approach for large tables
            file_write_start = datetime.now()
            os.makedirs(os.path.dirname(output_path), exist_ok=True)

            file_count = 0
            with open(output_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(col_names)

                # Fetch in chunks for memory efficiency
                while True:
                    rows = cursor.fetchmany(cursor.arraysize)
                    if not rows:
                        break
                    writer.writerows(rows)
                    file_count += len(rows)

            query_end = datetime.now()
            file_write_end = datetime.now()

            cursor.close()
            return table_count, query_start, query_end, file_write_start, file_write_end, file_count

    except Exception as e:
        print(f"Error extracting {table_name}: {e}")
        raise


def process_table(table_name, output_dir, flag, session="Session-1"):
    """Process single table with optimized extraction"""
    process_start = datetime.now()

    # Create filename with sanitized table name
    safe_table_name = table_name.replace('.', '_').replace('/', '_').replace('\\', '_')
    output_file = os.path.join(output_dir, f"{safe_table_name}_{process_start.strftime('%Y%m%d_%H%M%S')}.csv")

    try:
        table_count, query_start, query_end, file_write_start, file_write_end, file_count = extract_data_optimized(
            table_name, output_file)
        process_end = datetime.now()

        status = "Success" if table_count == file_count else "Mismatch"
        if table_count == 0:
            status = "Success (Empty Table)"

        log_execution(
            table_name, flag, table_count, process_start, process_end,
            query_start, query_end, file_write_start, file_write_end,
            file_count, session, status
        )

        print(f"{table_name} | {session} | {status} | Rows: {table_count} | "
              f"Process: {(process_end - process_start).total_seconds():.3f}s | "
              f"Query: {(query_end - query_start).total_seconds():.3f}s | "
              f"Write: {(file_write_end - file_write_start).total_seconds():.3f}s")

        return True

    except Exception as e:
        process_end = datetime.now()
        log_execution(
            table_name, flag, 0, process_start, process_end,
            None, None, None, None, 0, session, f"Failed: {str(e)}"
        )
        print(f"Failed {table_name} ({session}): {e}")
        return False


def process_multiple_tables(table_list, output_dir, session="Session-1"):
    """Process multiple tables in sequence - for use by controller"""
    initialize_db_manager()

    try:
        results = []
        for table_name, flag in table_list:
            success = process_table(table_name, output_dir, flag, session)
            results.append((table_name, success))
        return results
    finally:
        cleanup_db_manager()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Oracle Table Extractor")
    parser.add_argument("--table", required=True, help="Table name to extract")
    parser.add_argument("--output", required=True, help="Output directory")
    parser.add_argument("--flag", required=True, help="Extraction flag (Y/N)")
    parser.add_argument("--session", default="Session-1", help="Session identifier")

    args = parser.parse_args()
    os.makedirs(args.output, exist_ok=True)

    initialize_db_manager(pool_size=1)  # Single connection for standalone use

    try:
        process_table(args.table, args.output, args.flag, args.session)
    finally:
        cleanup_db_manager()