import pandas as pd
import re
import os
import time
import logging
import json
import threading
import queue
import signal
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeout
from urllib.parse import quote

# === KONFIGURASI GROQ ===
API_KEY = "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"
GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
MODEL_NAME = "llama-3.1-8b-instant"
current_delay = 7 # Adjusted for 6000 TPM Limit (approx 75 rows/min)

# Setup logging dengan file
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('scraping_log.txt'),
        logging.StreamHandler()
    ]
)

# Thread Lock for shared resources (DataFrame updates and console prints)
df_lock = threading.Lock()
print_lock = threading.Lock()
processed_global_count = 0  # Global counter for auto-save
processed_count_lock = threading.Lock()

# Queue for AI Processing (Producer-Consumer Pattern)
ai_queue = queue.Queue()
ai_processing_done = threading.Event()
shutdown_flag = threading.Event()

# Statistics tracking
stats_lock = threading.Lock()
stats = {
    'maps_scraped': 0,
    'ai_processed': 0,
    'ai_failed': 0,
    'ai_success': 0,
    'queue_added': 0
}

# Global references for graceful shutdown
global_df = None
global_output_file = None

def safe_print(msg):
    with print_lock:
        print(msg)
        logging.info(msg)

def update_stats(key, increment=1):
    """Thread-safe statistics update"""
    with stats_lock:
        stats[key] += increment

def print_stats():
    """Print current statistics"""
    with stats_lock:
        safe_print(f"\n=== STATISTICS ===")
        safe_print(f"Maps Scraped: {stats['maps_scraped']}")
        safe_print(f"Queue Added: {stats['queue_added']}")
        safe_print(f"AI Processed: {stats['ai_processed']}")
        safe_print(f"AI Success: {stats['ai_success']}")
        safe_print(f"AI Failed: {stats['ai_failed']}")
        safe_print(f"Queue Size: {ai_queue.qsize()}")
        safe_print(f"==================\n")

def save_dataframe_atomic(df, filename):
    """
    Save DataFrame to a temporary file first, then replace the target file.
    This prevents file corruption if the process is interrupted (Ctrl+C) during save.
    """
    temp_file = filename + ".tmp.xlsx"
    try:
        df.to_excel(temp_file, index=False)
        os.replace(temp_file, filename)
        safe_print(f"✓ File saved successfully: {filename}")
    except Exception as e:
        safe_print(f"✗ Error saving file: {e}")
        if os.path.exists(temp_file):
            os.remove(temp_file)

def signal_handler(signum, frame):
    """Handle Ctrl+C gracefully"""
    safe_print("\n⚠ ⚠ ⚠  INTERRUPT DETECTED (Ctrl+C) ⚠ ⚠ ⚠")
    safe_print("Saving progress before shutdown...")
    
    shutdown_flag.set()
    ai_processing_done.set()
    
    # Save current state
    if global_df is not None and global_output_file is not None:
        try:
            with df_lock:
                save_dataframe_atomic(global_df, global_output_file)
                safe_print("✓ Progress saved successfully!")
        except Exception as e:
            safe_print(f"✗ Error saving on interrupt: {e}")
    
    print_stats()
    safe_print("\n✓ You can resume by running the script again.")
    safe_print("The script will automatically continue from where it stopped.\n")
    sys.exit(0)

# Register signal handler
signal.signal(signal.SIGINT, signal_handler)

def search_maps_city(page, query):
    """
    Search Maps using Playwright and return Name + All Visible Info for matching context.
    """
    try:
        search_url = f"https://www.google.com/maps/search/{quote(query)}"
        page.goto(search_url, timeout=20000)
        
        # Small delay to let content load
        time.sleep(2)
        
        try:
            # 1. Coba deteksi Detail Page
            page.wait_for_selector("h1.DUwDvf", timeout=5000)
            name = page.locator("h1.DUwDvf").first.inner_text()
            full_text = page.locator("div[role='main']").first.inner_text()
            return f"{name} {full_text}".replace("\n", " ")
        except:
            # 2. Jika List Card
            try:
                page.wait_for_selector("a.hfpxzc", timeout=5000)
                # Get first card
                first_card = page.locator("div.Nv2PK").first
                if first_card.count() > 0:
                    return first_card.inner_text().replace("\n", " ")
            except:
                pass
    except Exception as e:
        logging.debug(f"Error searching '{query}': {e}")
        pass
    return ""

def get_llm_judgment(batch_data, retry_attempt=0):
    """
    Meminta penilaian LLM untuk satu batch data.
    AI mensimulasikan pencarian Google Maps untuk verifikasi kota dan detail alamat.
    """
    prompt = """
Kamu adalah asisten verifikasi data profesional. Tugasmu adalah memeriksa KELENGKAPAN STRUKTUR ALAMAT pada kolom 'alamat_usaha_matchapro'.
Konteks: Alamat ini SUDAH DIPASTIKAN berada di SURABAYA oleh sistem lain.
Tugasmu HANYA menentukan apakah alamat ini CUKUP LENGKAP untuk ditemukan secara presisi (bukan cuma nama jalan).

ATURAN PENILAIAN (WAJIB DIIKUTI):

Berikan nilai **1** (LENGKAP) jika alamat memiliki SETIDAKNYA SATU dari elemen berikut:
1. NOMOR RUMAH/GEDUNG: Angka biasa ('No. 60', 'No 5'), Angka dengan Huruf ('37-D', '98A'), atau Angka dengan Garis Miring ('II/2', '4/25').
2. BLOK/KAVLING: 'Blok A', 'Kav. 27', 'Kavling 5', 'Komplek X'.
3. DETAIL LOKASI: 'Ruko ... No ...', 'Gedung ... Lt ...', 'Apartemen ... Unit ...'.
4. RT/RW: 'RT 1 RW 10', 'RT05'.

Berikan nilai **99** (TIDAK LENGKAP) jika:
1. HANYA berupa Nama Jalan saja (Contoh: 'JL JEMUR WONOSARI', 'JL INDRAGIRI').
2. HANYA berupa Nama Gedung/Komplek tanpa nomor/blok (Contoh: 'RUKO PERMATA BINTORO', 'PASAR ATOM').
3. HANYA berupa nama Kelurahan/Kecamatan (Contoh: 'PERAK BARAT', 'WONOKROMO').
4. Alamat sangat abstrak atau hanya kode/koordinat.

CONTOH PENILAIAN:
- 'JL.TANJUNG KARANG II/2, PERAK BARAT' -> 1 (Ada nomor II/2)
- 'RUKO BEST LAND JALAN DUPAK 61 BLOK A3-A5' -> 1 (Ada nomor 61 dan Blok A3-A5)
- 'JL JEMUR WONOSARI' -> 99 (Hanya nama jalan, tidak ada nomor)
- 'RUKO PERMATA BINTORO KETAMPON' -> 99 (Hanya nama komplek, tidak ada nomor ruko/blok)

Data yang harus diperiksa:
"""
    for item in batch_data:
        prompt += f"\n- ID: {item['id']} | Alamat: {item['alamat']}"

    prompt += "\n\nOutput JSON: {\"results\": [{\"id\": \"...\", \"kode\": 1}, ...]}"
    
    retry_count = 0
    max_retries = 5
    wait_time = 10 # Faster retry for TPM limits

    global current_delay
    
    headers = {
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json"
    }
    
    payload = {
        "model": MODEL_NAME,
        "messages": [
            {"role": "system", "content": "You are a JSON generator. You always return valid JSON."},
            {"role": "user", "content": prompt}
        ],
        "temperature": 0.1,
        "response_format": {"type": "json_object"}
    }

    while retry_count < max_retries:
        if shutdown_flag.is_set():
            return None
            
        try:
            # Proactive delay
            time.sleep(current_delay) 
            
            response = requests.post(GROQ_URL, headers=headers, json=payload, timeout=60)
            
            if response.status_code != 200:
                safe_print(f"✗ Error LLM (Groq) Status: {response.status_code}")
                safe_print(f"✗ Error Body: {response.text}")
                
                if response.status_code == 401:
                    safe_print("✗ CRITICAL: Invalid API Key!")
                    return None
                
                response.raise_for_status()

            try:
                data = response.json()
            except json.JSONDecodeError as json_err:
                safe_print(f"✗ Error LLM (Groq) JSON Decode Error: {json_err}")
                safe_print(f"✗ Raw Response Body: {response.text}")
                raise json_err

            content = data['choices'][0]['message']['content']
            
            try:
                # Sanitasi markdown jika ada
                if "```json" in content: 
                    content = content.split("```json")[1].split("```")[0]
                elif "```" in content: 
                    content = content.split("```")[1].split("```")[0]
                
                parsed = json.loads(content.strip())
                if "results" not in parsed:
                    safe_print(f"✗ Warning: No 'results' key in response")
                    return None
                    
                return parsed["results"]
                
            except json.JSONDecodeError as json_err:
                safe_print(f"✗ Error LLM (Groq) Content Parsing Error: {json_err}")
                safe_print(f"✗ Raw AI Content: {content}")
                return None
            
        except requests.exceptions.Timeout:
            safe_print(f"✗ Request timeout. Retrying... (Attempt {retry_count+1}/{max_retries})")
            retry_count += 1
            time.sleep(wait_time)
            wait_time *= 2
            
        except Exception as e:
            error_msg = str(e)
            if "429" in error_msg or "rate_limit" in error_msg.lower():
                safe_print(f"⚠ Rate limit hit (Groq). Waiting {wait_time} seconds... (Attempt {retry_count+1}/{max_retries})")
                time.sleep(wait_time)
                retry_count += 1
                wait_time *= 2
            else:
                safe_print(f"✗ Error LLM (Groq): {e}")
                retry_count += 1
                if retry_count < max_retries:
                    time.sleep(5)
    
    safe_print(f"✗ CRITICAL: Max retries ({max_retries}) reached for batch of {len(batch_data)} items")
    return None

def ai_worker_consumer(df, target_col, output_file):
    """
    Dedicated AI Worker (Consumer Thread).
    Continuously pulls from ai_queue, batches them, and sends to LLM.
    """
    batch_size = 10 # Optimized Batch Size for TPM Limit
    current_batch = []
    failed_batches = []  # Track failed batches for retry
    
    safe_print("[AI Thread] Started AI worker consumer thread")
    
    while not ai_processing_done.is_set() or not ai_queue.empty():
        if shutdown_flag.is_set():
            safe_print("[AI Thread] Shutdown flag detected, stopping...")
            break
            
        try:
            # Wait for item with timeout to allow checking loop condition
            idx = ai_queue.get(timeout=2)
            current_batch.append(idx)
            
            # If batch is full, process it
            if len(current_batch) >= batch_size:
                success = process_ai_batch(current_batch, df, target_col, output_file)
                if not success:
                    failed_batches.append(current_batch.copy())
                current_batch = [] # Reset batch
                
        except queue.Empty:
            continue
        except Exception as e:
            safe_print(f"✗ [AI Thread] Error: {e}")
            
    # Process remaining items after signal
    if current_batch and not shutdown_flag.is_set():
        safe_print(f"[AI Thread] Processing final batch of {len(current_batch)} items...")
        success = process_ai_batch(current_batch, df, target_col, output_file)
        if not success:
            failed_batches.append(current_batch.copy())
    
    # Retry failed batches (only if not shutting down)
    if failed_batches and not shutdown_flag.is_set():
        safe_print(f"⚠ [AI Thread] Retrying {len(failed_batches)} failed batches...")
        for batch in failed_batches:
            if shutdown_flag.is_set():
                break
            safe_print(f"[AI Thread] Retrying batch of {len(batch)} items...")
            process_ai_batch(batch, df, target_col, output_file, is_retry=True)
    
    safe_print("[AI Thread] AI worker consumer thread finished")

def process_ai_batch(batch_indices, df, target_col, output_file, is_retry=False):
    """Helper to process a batch of indices with AI"""
    if shutdown_flag.is_set():
        return False
        
    try:
        batch_data = []
        for idx in batch_indices:
            try:
                alamat = df.at[idx, 'alamat_usaha_matchapro']
                batch_data.append({"id": str(idx), "alamat": str(alamat)})
            except Exception as e:
                safe_print(f"✗ Error reading row {idx}: {e}")
                continue
        
        if not batch_data:
            safe_print(f"✗ [AI Thread] Empty batch, skipping")
            for _ in batch_indices:
                ai_queue.task_done()
            return False
        
        retry_label = " (RETRY)" if is_retry else ""
        safe_print(f"[AI Thread] Processing batch of {len(batch_data)} items{retry_label}...")
        update_stats('ai_processed', len(batch_data))
        
        results = get_llm_judgment(batch_data)
        
        if results is None:
            safe_print(f"✗ [AI Thread] WARNING: Batch processing failed - LLM returned None")
            update_stats('ai_failed', len(batch_data))
            for _ in batch_indices:
                ai_queue.task_done()
            return False
        
        if not results:
            safe_print(f"✗ [AI Thread] WARNING: Batch processing returned empty results")
            update_stats('ai_failed', len(batch_data))
            for _ in batch_indices:
                ai_queue.task_done()
            return False
        
        # Update DataFrame with results
        with df_lock:
            count_success = 0
            for res in results:
                try:
                    idx = int(res["id"])
                    kode = res["kode"]
                    df.at[idx, target_col] = kode
                    count_success += 1
                    logging.debug(f"Updated row {idx} with kode {kode}")
                except KeyError as e:
                    safe_print(f"✗ [AI Thread] Missing key in result: {e} - Result: {res}")
                    continue
                except Exception as e:
                    safe_print(f"✗ [AI Thread] Error updating row {res.get('id', 'unknown')}: {e}")
                    continue
            
            # Save after each batch
            save_dataframe_atomic(df, output_file)
            update_stats('ai_success', count_success)
            safe_print(f"✓ [AI Thread] Saved {count_success}/{len(batch_data)} results. (Queue: {ai_queue.qsize()})")
        
        # Mark tasks as done for queue
        for _ in batch_indices:
            ai_queue.task_done()
        
        return True
        
    except Exception as e:
        safe_print(f"✗ [AI Thread] CRITICAL error in process_ai_batch: {e}")
        import traceback
        safe_print(traceback.format_exc())
        
        # Still mark as done to prevent queue blocking
        for _ in batch_indices:
            ai_queue.task_done()
        
        return False

def worker_stage1(indices, df, target_col, output_file, worker_id, total_rows):
    """Worker function for parallel Stage 1 searching using Playwright"""
    global processed_global_count
    
    local_processed = 0
    local_added_to_queue = 0
    
    safe_print(f"[Worker {worker_id}] Starting with {len(indices)} items to process")
    
    # Initialize Playwright for this worker
    with sync_playwright() as p:
        try:
            # Launch browser
            browser = p.chromium.launch(
                headless=True,
                args=[
                    '--disable-blink-features=AutomationControlled',
                    '--disable-dev-shm-usage',
                    '--no-sandbox',
                    '--disable-gpu'
                ]
            )
            
            # Create context with custom settings
            context = browser.new_context(
                viewport={'width': 1920, 'height': 1080},
                user_agent='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
            )
            
            # Disable images for faster loading
            context.route("**/*.{png,jpg,jpeg,gif,svg,webp}", lambda route: route.abort())
            
            page = context.new_page()
            page.set_default_timeout(20000)
            
            for idx in indices:
                if shutdown_flag.is_set():
                    safe_print(f"[Worker {worker_id}] Shutdown flag detected, stopping...")
                    break
                    
                try:
                    alamat_input = str(df.at[idx, 'alamat_usaha_matchapro'])
                    query = alamat_input
                    if 'surabaya' not in query.lower():
                        query += ", Surabaya"
                    
                    maps_address = search_maps_city(page, query)
                    maps_address_lower = maps_address.lower()
                    is_surabaya = 'surabaya' in maps_address_lower
                    other_cities = ['sidoarjo', 'gresik', 'jakarta', 'tangerang', 'bekasi', 'malang']
                    found_other = any(city in maps_address_lower for city in other_cities)
                    
                    update_stats('maps_scraped')
                    
                    result_ok = False
                    if maps_address == "":
                         result_ok = True
                    elif is_surabaya or not found_other:
                        result_ok = True
                    else:
                        with df_lock:
                            df.at[idx, target_col] = 99
                            logging.debug(f"Row {idx} marked as 99 (found in other city)")
                    
                    if result_ok:
                        ai_queue.put(idx)
                        local_added_to_queue += 1
                        update_stats('queue_added')
                        logging.debug(f"Row {idx} added to AI queue")
                    
                    local_processed += 1
                    
                    # Update global counter and check for auto-save
                    with processed_count_lock:
                        processed_global_count += 1
                        current_count = processed_global_count
                        
                        # Auto-save every 20 rows globally
                        if current_count % 20 == 0:
                            with df_lock:
                                save_dataframe_atomic(df, output_file)
                            print_stats()
                    
                    if local_processed % 10 == 0:
                        safe_print(f"[Worker {worker_id}] Progress: {local_processed}/{len(indices)} | Added to queue: {local_added_to_queue} | AI Queue: {ai_queue.qsize()}")
                
                except Exception as e:
                    safe_print(f"✗ [Worker {worker_id}] Error processing row {idx}: {e}")
                    logging.error(f"Worker {worker_id} error on row {idx}: {e}")
                    continue
            
            safe_print(f"✓ [Worker {worker_id}] Finished: {local_processed} processed, {local_added_to_queue} added to AI queue")
                    
        except Exception as e:
            safe_print(f"✗ [Worker {worker_id}] Fatal error: {e}")
            import traceback
            safe_print(traceback.format_exc())
        finally:
            try:
                context.close()
                browser.close()
            except:
                pass
    
    return

def main():
    global global_df, global_output_file
    
    input_file = "./muhammad_alvi_kirana_zulfan_nazal_part_2.xlsx"
    output_file = "./muhammad_alvi_kirana_zulfan_nazal_part_2_selesai.xlsx"
    target_col = 'kode\n1 = ditemukan\n3 = tutup\n99 = tidak ditemukan'
    NUM_WORKERS = 8  # Tentukan jumlah worker (browser parallel)

    safe_print(f"=== STARTING SCRIPT ===")
    safe_print(f"Input file: {input_file}")
    safe_print(f"Output file: {output_file}")
    safe_print(f"Workers: {NUM_WORKERS}")
    safe_print(f"Log file: scraping_log.txt")
    safe_print(f"⚠ Press Ctrl+C to safely interrupt and save progress\n")
    
    # 1. Load Input Data
    if not os.path.exists(input_file):
        safe_print(f"✗ Error: Input file '{input_file}' not found.")
        return
    
    safe_print(f"Loading data from {input_file}...")
    df = pd.read_excel(input_file)
    safe_print(f"✓ Loaded {len(df)} rows")
    
    # 2. Check for Existing Output (Resume Capability)
    if os.path.exists(output_file):
        safe_print(f"\n📂 Found existing output file '{output_file}'")
        safe_print(f"🔄 Attempting to resume from previous run...")
        try:
            df_out = pd.read_excel(output_file)
            if len(df_out) == len(df):
                df = df_out
                done_count = df[target_col].notna().sum()
                safe_print(f"✓ Successfully loaded previous progress!")
                safe_print(f"✓ Already completed: {done_count} rows")
                safe_print(f"✓ Remaining: {len(df) - done_count} rows\n")
            else:
                safe_print(f"⚠ Warning: Row count mismatch (Input: {len(df)}, Output: {len(df_out)})")
                safe_print(f"⚠ Creating backup and starting fresh...")
                backup_name = output_file + f".backup_{int(time.time())}"
                os.rename(output_file, backup_name)
                safe_print(f"✓ Backup saved as: {backup_name}\n")
        except Exception as e:
            safe_print(f"✗ Error reading output file: {e}")
            safe_print("⚠ Creating backup and starting fresh...")
            backup_name = output_file + f".corrupt_{int(time.time())}"
            if os.path.exists(backup_name): 
                os.remove(backup_name)
            os.rename(output_file, backup_name)
            safe_print(f"✓ Backup saved as: {backup_name}\n")
    else:
        safe_print(f"📝 No previous output found. Starting fresh...\n")

    if target_col not in df.columns: 
        df[target_col] = None

    # Set global references for signal handler
    global_df = df
    global_output_file = output_file

    # Filter rows that haven't been processed yet (ONLY EMPTY CELLS)
    to_process_indices = df[df[target_col].isna()].index.tolist()
    total_to_process = len(to_process_indices)
    
    if total_to_process == 0:
        safe_print("✓ All rows already processed. Nothing to do!")
        safe_print("✓ Check your output file for results.\n")
        return

    safe_print(f"=== PROCESSING ===")
    safe_print(f"📊 Total rows: {len(df)}")
    safe_print(f"✅ Already done: {len(df) - total_to_process}")
    safe_print(f"⏳ To process: {total_to_process}")
    safe_print(f"🔧 Workers: {NUM_WORKERS}\n")
    
    # Start AI Consumer Thread
    ai_thread = threading.Thread(target=ai_worker_consumer, args=(df, target_col, output_file))
    ai_thread.daemon = True
    ai_thread.start()
    
    # Split indices into chunks for workers
    chunk_size = (total_to_process + NUM_WORKERS - 1) // NUM_WORKERS
    chunks = [to_process_indices[i:i + chunk_size] for i in range(0, total_to_process, chunk_size)]
    
    start_time = time.time()
    
    with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
        futures = {executor.submit(worker_stage1, chunk, df, target_col, output_file, i+1, len(df)): i for i, chunk in enumerate(chunks)}
        
        for future in as_completed(futures):
            if shutdown_flag.is_set():
                break
            worker_id = futures[future] + 1
            try:
                future.result()
                safe_print(f"✓ Worker {worker_id} completed Stage 1.")
            except Exception as e:
                safe_print(f"✗ Worker {worker_id} encountered an error: {e}")

    if not shutdown_flag.is_set():
        safe_print("\n✓ All Stage 1 Workers finished. Waiting for AI Queue to empty...")
        safe_print(f"Current queue size: {ai_queue.qsize()}")
        
        # Wait for queue to be processed
        ai_processing_done.set()
        
        # Wait with timeout
        timeout = 600  # 10 minutes max wait
        ai_thread.join(timeout=timeout)
        
        if ai_thread.is_alive():
            safe_print(f"⚠ Warning: AI thread still running after {timeout}s timeout")
        else:
            safe_print("✓ AI thread completed")

        elapsed_time = time.time() - start_time
        safe_print(f"\n=== FINAL RESULTS ===")
        safe_print(f"⏱ Total time: {elapsed_time:.2f} seconds ({elapsed_time/60:.2f} minutes)")
        print_stats()
        
        safe_print(f"\n💾 Final save to {output_file}...")
        with df_lock:
            save_dataframe_atomic(df, output_file)
        
        # Count final results
        final_filled = df[target_col].notna().sum()
        safe_print(f"\n✅ Total rows filled: {final_filled}/{len(df)}")
        safe_print(f"✅ Completion rate: {(final_filled/len(df)*100):.1f}%")
        safe_print(f"✅ Done! Check 'scraping_log.txt' for detailed logs.\n")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        # This should be handled by signal_handler, but just in case
        safe_print("\n⚠ Script interrupted by user")
        safe_print("✓ Progress has been saved. You can resume by running the script again.\n")
    except Exception as e:
        safe_print(f"\n✗ CRITICAL ERROR: {e}")
        import traceback
        safe_print(traceback.format_exc())