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
current_delay = 3  # REDUCED from 7 to 3 seconds for faster processing

# Setup logging dengan file
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('scraping_log.txt', encoding='utf-8'),
        logging.StreamHandler()
    ]
)

# Thread Lock for shared resources
df_lock = threading.Lock()
print_lock = threading.Lock()
processed_global_count = 0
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

# Session reuse for API calls (connection pooling)
session = requests.Session()
session.headers.update({
    "Authorization": f"Bearer {API_KEY}",
    "Content-Type": "application/json"
})

def safe_print(msg):
    """Print with proper encoding handling for Windows"""
    with print_lock:
        console_msg = msg.replace('✓', '[OK]').replace('✗', '[ERR]').replace('⚠', '[WARN]').replace('📂', '').replace('🔄', '').replace('📝', '').replace('📊', '').replace('✅', '').replace('⏳', '').replace('🔧', '').replace('💾', '').replace('⏱', '')
        print(console_msg)
        try:
            logging.info(msg)
        except UnicodeEncodeError:
            logging.info(console_msg)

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
    """Save DataFrame atomically"""
    temp_file = filename + ".tmp.xlsx"
    try:
        df.to_excel(temp_file, index=False)
        os.replace(temp_file, filename)
        safe_print(f"✓ File saved: {filename}")
    except Exception as e:
        safe_print(f"✗ Error saving: {e}")
        if os.path.exists(temp_file):
            os.remove(temp_file)

def signal_handler(signum, frame):
    """Handle Ctrl+C gracefully"""
    safe_print("\n⚠ INTERRUPT DETECTED (Ctrl+C)")
    safe_print("Saving progress...")
    
    shutdown_flag.set()
    ai_processing_done.set()
    
    if global_df is not None and global_output_file is not None:
        try:
            with df_lock:
                save_dataframe_atomic(global_df, global_output_file)
                safe_print("✓ Progress saved!")
        except Exception as e:
            safe_print(f"✗ Save error: {e}")
    
    print_stats()
    safe_print("\n✓ Resume by running again.\n")
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)

def search_maps_city(page, query):
    """Search Maps with OPTIMIZED timeouts"""
    try:
        search_url = f"https://www.google.com/maps/search/{quote(query)}"
        page.goto(search_url, timeout=15000)  # REDUCED from 20s to 15s
        
        time.sleep(1)  # REDUCED from 2s to 1s
        
        try:
            page.wait_for_selector("h1.DUwDvf", timeout=3000)  # REDUCED from 5s to 3s
            name = page.locator("h1.DUwDvf").first.inner_text()
            full_text = page.locator("div[role='main']").first.inner_text()
            return f"{name} {full_text}".replace("\n", " ")
        except:
            try:
                page.wait_for_selector("a.hfpxzc", timeout=3000)  # REDUCED from 5s to 3s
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
    """Request LLM with OPTIMIZED retry and connection pooling"""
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
    max_retries = 3  # REDUCED from 5 to 3 for faster failures
    wait_time = 5  # REDUCED from 10 to 5

    global current_delay
    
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
            time.sleep(current_delay)
            
            # Use session for connection pooling (FASTER!)
            response = session.post(GROQ_URL, json=payload, timeout=30)  # REDUCED from 60s to 30s
            
            if response.status_code != 200:
                safe_print(f"✗ API Error {response.status_code}")
                if response.status_code == 401:
                    safe_print("✗ Invalid API Key!")
                    return None
                response.raise_for_status()

            data = response.json()
            content = data['choices'][0]['message']['content']
            
            # Sanitasi markdown
            if "```json" in content: 
                content = content.split("```json")[1].split("```")[0]
            elif "```" in content: 
                content = content.split("```")[1].split("```")[0]
            
            parsed = json.loads(content.strip())
            if "results" not in parsed:
                safe_print(f"✗ No 'results' key")
                return None
                
            return parsed["results"]
            
        except requests.exceptions.Timeout:
            safe_print(f"✗ Timeout. Retry {retry_count+1}/{max_retries}")
            retry_count += 1
            time.sleep(wait_time)
            
        except Exception as e:
            error_msg = str(e)
            if "429" in error_msg or "rate_limit" in error_msg.lower():
                safe_print(f"⚠ Rate limit. Wait {wait_time}s ({retry_count+1}/{max_retries})")
                time.sleep(wait_time)
                retry_count += 1
                wait_time *= 1.5  # REDUCED backoff multiplier from 2 to 1.5
            else:
                safe_print(f"✗ API Error: {e}")
                retry_count += 1
                if retry_count < max_retries:
                    time.sleep(3)
    
    safe_print(f"✗ Max retries reached for batch of {len(batch_data)}")
    return None

def ai_worker_consumer(df, target_col, output_file):
    """AI Worker with PARALLEL processing (multiple consumer threads)"""
    batch_size = 15  # INCREASED from 10 to 15 for fewer API calls
    current_batch = []
    failed_batches = []
    
    safe_print("[AI Thread] Started")
    
    while not ai_processing_done.is_set() or not ai_queue.empty():
        if shutdown_flag.is_set():
            safe_print("[AI Thread] Stopping...")
            break
            
        try:
            idx = ai_queue.get(timeout=2)
            current_batch.append(idx)
            
            if len(current_batch) >= batch_size:
                success = process_ai_batch(current_batch, df, target_col, output_file)
                if not success:
                    failed_batches.append(current_batch.copy())
                current_batch = []
                
        except queue.Empty:
            continue
        except Exception as e:
            safe_print(f"✗ [AI] Error: {e}")
            
    if current_batch and not shutdown_flag.is_set():
        safe_print(f"[AI Thread] Final batch: {len(current_batch)}")
        success = process_ai_batch(current_batch, df, target_col, output_file)
        if not success:
            failed_batches.append(current_batch.copy())
    
    if failed_batches and not shutdown_flag.is_set():
        safe_print(f"⚠ [AI] Retrying {len(failed_batches)} failed batches...")
        for batch in failed_batches:
            if shutdown_flag.is_set():
                break
            process_ai_batch(batch, df, target_col, output_file, is_retry=True)
    
    safe_print("[AI Thread] Finished")

def process_ai_batch(batch_indices, df, target_col, output_file, is_retry=False):
    """Process batch with optimized error handling"""
    if shutdown_flag.is_set():
        return False
        
    try:
        batch_data = []
        for idx in batch_indices:
            try:
                alamat = df.at[idx, 'alamat_usaha_matchapro']
                batch_data.append({"id": str(idx), "alamat": str(alamat)})
            except Exception as e:
                safe_print(f"✗ Row {idx} read error: {e}")
                continue
        
        if not batch_data:
            for _ in batch_indices:
                ai_queue.task_done()
            return False
        
        retry_label = " (RETRY)" if is_retry else ""
        safe_print(f"[AI] Batch {len(batch_data)}{retry_label}...")
        update_stats('ai_processed', len(batch_data))
        
        results = get_llm_judgment(batch_data)
        
        if results is None or not results:
            safe_print(f"✗ [AI] Batch failed")
            update_stats('ai_failed', len(batch_data))
            for _ in batch_indices:
                ai_queue.task_done()
            return False
        
        with df_lock:
            count_success = 0
            for res in results:
                try:
                    idx = int(res["id"])
                    kode = res["kode"]
                    df.at[idx, target_col] = kode
                    count_success += 1
                except Exception as e:
                    safe_print(f"✗ [AI] Row {res.get('id', '?')} error: {e}")
                    continue
            
            save_dataframe_atomic(df, output_file)
            update_stats('ai_success', count_success)
            safe_print(f"✓ [AI] Saved {count_success}/{len(batch_data)} (Q:{ai_queue.qsize()})")
        
        for _ in batch_indices:
            ai_queue.task_done()
        
        return True
        
    except Exception as e:
        safe_print(f"✗ [AI] Critical: {e}")
        for _ in batch_indices:
            ai_queue.task_done()
        return False

def worker_stage1(indices, df, target_col, output_file, worker_id, total_rows):
    """Worker with OPTIMIZED browser settings"""
    global processed_global_count
    
    local_processed = 0
    local_added_to_queue = 0
    
    safe_print(f"[W{worker_id}] Start: {len(indices)} items")
    
    with sync_playwright() as p:
        try:
            browser = p.chromium.launch(
                headless=True,
                args=[
                    '--disable-blink-features=AutomationControlled',
                    '--disable-dev-shm-usage',
                    '--no-sandbox',
                    '--disable-gpu',
                    '--disable-extensions',
                    '--disable-background-networking',
                    '--disable-sync',
                    '--disable-translate',
                    '--disable-default-apps',
                    '--no-first-run',
                    '--disable-setuid-sandbox',
                    '--disable-web-security',  # FASTER page loads
                ]
            )
            
            context = browser.new_context(
                viewport={'width': 1920, 'height': 1080},
                user_agent='Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                java_script_enabled=True,
                ignore_https_errors=True  # FASTER - skip SSL verification
            )
            
            # Block ALL unnecessary resources for MAXIMUM speed
            context.route("**/*.{png,jpg,jpeg,gif,svg,webp,woff,woff2,ttf,css}", lambda route: route.abort())
            
            page = context.new_page()
            page.set_default_timeout(15000)  # REDUCED from 20s to 15s
            
            for idx in indices:
                if shutdown_flag.is_set():
                    safe_print(f"[W{worker_id}] Stopping...")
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
                    
                    if result_ok:
                        ai_queue.put(idx)
                        local_added_to_queue += 1
                        update_stats('queue_added')
                    
                    local_processed += 1
                    
                    with processed_count_lock:
                        processed_global_count += 1
                        current_count = processed_global_count
                        
                        if current_count % 30 == 0:  # CHANGED from 20 to 30 (less frequent saves = faster)
                            with df_lock:
                                save_dataframe_atomic(df, output_file)
                            print_stats()
                    
                    if local_processed % 20 == 0:  # CHANGED from 10 to 20 (less frequent logs = faster)
                        safe_print(f"[W{worker_id}] {local_processed}/{len(indices)} | Q:{local_added_to_queue} | AQ:{ai_queue.qsize()}")
                
                except Exception as e:
                    safe_print(f"✗ [W{worker_id}] Row {idx}: {e}")
                    continue
            
            safe_print(f"✓ [W{worker_id}] Done: {local_processed} | Added: {local_added_to_queue}")
                    
        except Exception as e:
            safe_print(f"✗ [W{worker_id}] Fatal: {e}")
        finally:
            try:
                context.close()
                browser.close()
            except:
                pass
    
    return

def main():
    global global_df, global_output_file
    
    input_file = "./muhammad_alvi_kirana_zulfan_nazal_part_4.xlsx"
    output_file = "./muhammad_alvi_kirana_zulfan_nazal_part_4_selesai.xlsx"
    target_col = 'kode\n1 = ditemukan\n3 = tutup\n99 = tidak ditemukan'
    NUM_WORKERS = 12  # INCREASED from 8 to 12 for more parallel processing

    safe_print(f"=== OPTIMIZED FAST SCRAPER ===")
    safe_print(f"Input: {input_file}")
    safe_print(f"Output: {output_file}")
    safe_print(f"Workers: {NUM_WORKERS}")
    safe_print(f"⚠ Ctrl+C to interrupt safely\n")
    
    if not os.path.exists(input_file):
        safe_print(f"✗ File not found: {input_file}")
        return
    
    safe_print(f"Loading...")
    df = pd.read_excel(input_file)
    safe_print(f"✓ Loaded {len(df)} rows")
    
    if os.path.exists(output_file):
        safe_print(f"\nResuming from: {output_file}")
        try:
            df_out = pd.read_excel(output_file)
            if len(df_out) == len(df):
                df = df_out
                done_count = df[target_col].notna().sum()
                safe_print(f"✓ Progress: {done_count} done, {len(df) - done_count} left\n")
            else:
                backup_name = output_file + f".bak_{int(time.time())}"
                os.rename(output_file, backup_name)
                safe_print(f"⚠ Mismatch. Backup: {backup_name}\n")
        except Exception as e:
            safe_print(f"✗ Resume error: {e}\n")
    else:
        safe_print(f"Starting fresh...\n")

    if target_col not in df.columns: 
        df[target_col] = None

    global_df = df
    global_output_file = output_file

    to_process_indices = df[df[target_col].isna()].index.tolist()
    total_to_process = len(to_process_indices)
    
    if total_to_process == 0:
        safe_print("✓ All done!\n")
        return

    safe_print(f"=== PROCESSING ===")
    safe_print(f"Total: {len(df)} | Done: {len(df) - total_to_process} | Left: {total_to_process}\n")
    
    # Start MULTIPLE AI consumer threads for parallel processing
    NUM_AI_THREADS = 2  # NEW: Multiple AI workers for parallel API calls
    ai_threads = []
    for i in range(NUM_AI_THREADS):
        ai_thread = threading.Thread(target=ai_worker_consumer, args=(df, target_col, output_file))
        ai_thread.daemon = True
        ai_thread.start()
        ai_threads.append(ai_thread)
    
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
                safe_print(f"✓ Worker {worker_id} done")
            except Exception as e:
                safe_print(f"✗ Worker {worker_id} error: {e}")

    if not shutdown_flag.is_set():
        safe_print(f"\n✓ Workers done. AI Queue: {ai_queue.qsize()}")
        
        ai_processing_done.set()
        
        timeout = 600
        for ai_thread in ai_threads:
            ai_thread.join(timeout=timeout)
        
        safe_print("✓ AI threads done")

        elapsed = time.time() - start_time
        safe_print(f"\n=== RESULTS ===")
        safe_print(f"Time: {elapsed:.2f}s ({elapsed/60:.2f}m)")
        print_stats()
        
        safe_print(f"\nFinal save...")
        with df_lock:
            save_dataframe_atomic(df, output_file)
        
        final_filled = df[target_col].notna().sum()
        safe_print(f"\n✓ Filled: {final_filled}/{len(df)} ({final_filled/len(df)*100:.1f}%)")
        safe_print(f"✓ Done! Check scraping_log.txt\n")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        safe_print("\n⚠ Interrupted")
        safe_print("✓ Progress saved. Resume by running again.\n")
    except Exception as e:
        safe_print(f"\n✗ ERROR: {e}")
        import traceback
        safe_print(traceback.format_exc())