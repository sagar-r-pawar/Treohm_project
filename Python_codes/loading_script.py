import os
import csv
import pandas as pd
import threading
from queue import Queue, Empty
import time
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import importlib.util
import sys

# Configuration
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
MASTER_CSV_PATH = r"D:\Treohm_Repository\Treohm_project-1\Python_Master\TABLE_MASTER.csv"
TABLE_NAME_COLUMN = "Table_Name"
FLAG_COLUMN = "Flag"
MAIN_SCRIPT_PATH = os.path.join(SCRIPT_DIR, "main_code_version10.py")
OUTPUT_FOLDER = r"D:\Treohm_Repository\Treohm_project-1\Python_Output"
LOG_FILE = r"D:\Treohm_Repository\Treohm_project-1\Logs\execution_log.csv"
MAX_PARALLEL_SESSIONS = 8  # Reduced from 15 for better resource management

# Thread-safe logging
log_lock = threading.Lock()


def load_main_module():
    """Dynamically load the main extraction module"""
    try:
        spec = importlib.util.spec_from_file_location("main_extractor", MAIN_SCRIPT_PATH)
        main_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(main_module)
        return main_module
    except Exception as e:
        print(f"Error loading main module: {e}")
        return None


def read_master_list():
    """Read and validate master CSV file"""
    try:
        if not os.path.exists(MASTER_CSV_PATH):
            raise FileNotFoundError(f"Master CSV not found at {MASTER_CSV_PATH}")

        # Use more efficient pandas reading
        df = pd.read_csv(MASTER_CSV_PATH, usecols=[TABLE_NAME_COLUMN, FLAG_COLUMN])

        if FLAG_COLUMN not in df.columns:
            raise ValueError(f"Flag column '{FLAG_COLUMN}' missing")

        # Filter and clean data
        filtered_df = df[df[FLAG_COLUMN].str.strip().str.upper() == 'Y'].dropna()

        return filtered_df[[TABLE_NAME_COLUMN, FLAG_COLUMN]].values.tolist()

    except Exception as e:
        print(f"Error reading master list: {e}")
        return []


def init_log_file():
    """Initialize log file with headers if it doesn't exist"""
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "table_name", "flag", "table_count",
                "process_start_time", "process_end_time", "process_duration_sec",
                "query_start_time", "query_end_time", "query_duration_sec",
                "file_write_start_time", "file_write_end_time", "file_write_duration_sec",
                "File_count", "session", "status"
            ])


def chunk_tables(table_list, chunk_size):
    """Divide tables into chunks for batch processing"""
    for i in range(0, len(table_list), chunk_size):
        yield table_list[i:i + chunk_size]


def process_table_batch(table_batch, session_id, main_module):
    """Process a batch of tables in a single session"""
    session_name = f"Session-{session_id}"

    try:
        with log_lock:
            print(f"\n=== {session_name} started with {len(table_batch)} tables ===")
            print(f"Tables: {[table[0] for table in table_batch]}")

        # Process tables using the loaded module (no subprocess overhead)
        results = main_module.process_multiple_tables(table_batch, OUTPUT_FOLDER, session_name)

        with log_lock:
            successful = sum(1 for _, success in results if success)
            print(f"=== {session_name} completed: {successful}/{len(table_batch)} successful ===")

        return results

    except Exception as e:
        with log_lock:
            print(f"=== {session_name} failed: {str(e)} ===")
        return [(table[0], False) for table in table_batch]


def run_parallel_extractions_optimized(max_sessions=MAX_PARALLEL_SESSIONS, batch_size=3):
    """
    Optimized parallel extraction with batching and thread pooling

    Args:
        max_sessions: Maximum number of parallel sessions
        batch_size: Number of tables to process per batch
    """
    # Load main module once
    main_module = load_main_module()
    if not main_module:
        print("Failed to load main extraction module")
        return

    # Read table list
    table_list = read_master_list()
    if not table_list:
        print("No tables with Flag='Y' found")
        return

    # Initialize
    init_log_file()
    os.makedirs(OUTPUT_FOLDER, exist_ok=True)

    print(f"\nStarting optimized extraction:")
    print(f"- Total tables: {len(table_list)}")
    print(f"- Max parallel sessions: {max_sessions}")
    print(f"- Batch size: {batch_size}")
    print(f"- Start time: {datetime.now().strftime('%H:%M:%S.%f')[:-3]}")

    # Create batches
    table_batches = list(chunk_tables(table_list, batch_size))
    print(f"- Total batches: {len(table_batches)}")

    # Process batches using thread pool
    start_time = datetime.now()
    all_results = []

    with ThreadPoolExecutor(max_workers=max_sessions, thread_name_prefix="ExtractorSession") as executor:
        # Submit all batches
        future_to_session = {
            executor.submit(process_table_batch, batch, i + 1, main_module): i + 1
            for i, batch in enumerate(table_batches)
        }

        # Collect results as they complete
        for future in as_completed(future_to_session):
            session_id = future_to_session[future]
            try:
                batch_results = future.result(timeout=3600)  # 1 hour timeout per batch
                all_results.extend(batch_results)
            except Exception as e:
                print(f"Session-{session_id} failed with exception: {e}")

    end_time = datetime.now()
    total_duration = (end_time - start_time).total_seconds()

    # Summary
    successful_tables = sum(1 for _, success in all_results if success)
    failed_tables = len(all_results) - successful_tables

    print(f"\n=== EXTRACTION SUMMARY ===")
    print(f"Total tables processed: {len(all_results)}")
    print(f"Successful: {successful_tables}")
    print(f"Failed: {failed_tables}")
    print(f"Total duration: {total_duration:.2f} seconds")
    print(f"Average time per table: {total_duration / len(all_results):.2f} seconds")
    print(f"End time: {end_time.strftime('%H:%M:%S.%f')[:-3]}")

    if failed_tables > 0:
        print(f"\nFailed tables:")
        for table_name, success in all_results:
            if not success:
                print(f"  - {table_name}")


def run_legacy_parallel_extractions(max_sessions=MAX_PARALLEL_SESSIONS):
    """
    Legacy parallel extraction using subprocess (kept for compatibility)
    """
    import subprocess

    table_list = read_master_list()
    if not table_list:
        print("No tables with Flag='Y' found")
        return

    init_log_file()
    os.makedirs(OUTPUT_FOLDER, exist_ok=True)

    print(f"\nStarting legacy extraction of {len(table_list)} tables with {max_sessions} parallel sessions")
    print(f"Start time: {datetime.now().strftime('%H:%M:%S.%f')[:-3]}")

    def run_extraction(table_name, flag, session_id):
        session_name = f"Session-{session_id}"
        try:
            cmd = [
                "python", MAIN_SCRIPT_PATH,
                "--table", table_name,
                "--output", OUTPUT_FOLDER,
                "--flag", flag,
                "--session", session_name
            ]

            result = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=3600
            )

            with log_lock:
                print(f"\n=== {session_name} === {table_name} ===")
                if result.stdout.strip():
                    print(result.stdout)
                if result.stderr.strip():
                    print(f"ERROR: {result.stderr}")

        except subprocess.TimeoutExpired:
            with log_lock:
                print(f"{session_name} | {table_name} timed out after 1 hour")
        except Exception as e:
            with log_lock:
                print(f"{session_name} | {table_name} failed: {str(e)}")

    def worker(table_queue, session_id):
        while not table_queue.empty():
            try:
                table_name, flag = table_queue.get_nowait()
                run_extraction(table_name, flag, session_id)
                table_queue.task_done()
            except Empty:
                break

    table_queue = Queue()
    for table_name, flag in table_list:
        table_queue.put((table_name, flag))

    threads = []
    for session_id in range(1, max_sessions + 1):
        time.sleep(0.01)
        thread = threading.Thread(target=worker, args=(table_queue, session_id))
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()

    print(f"\nAll extractions completed at {datetime.now().strftime('%H:%M:%S.%f')[:-3]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Optimized Parallel Oracle Table Extractor")
    parser.add_argument("--sessions", type=int, default=MAX_PARALLEL_SESSIONS,
                        help=f"Number of parallel sessions (default: {MAX_PARALLEL_SESSIONS})")
    parser.add_argument("--batch-size", type=int, default=3,
                        help="Number of tables to process per batch (default: 3)")
    parser.add_argument("--legacy", action="store_true",
                        help="Use legacy subprocess-based extraction")

    args = parser.parse_args()

    if args.legacy:
        print("Using legacy subprocess-based extraction...")
        run_legacy_parallel_extractions(args.sessions)
    else:
        print("Using optimized in-process extraction...")
        run_parallel_extractions_optimized(args.sessions, args.batch_size)