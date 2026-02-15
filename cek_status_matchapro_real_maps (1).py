import pandas as pd
import re
import os
import time
import logging
import json
import threading
import queue
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.chrome import ChromeDriverManager
from urllib.parse import quote

# === KONFIGURASI GROQ ===
API_KEY = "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"
GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
MODEL_NAME = "llama-3.1-8b-instant"
current_delay = 7 # Adjusted for 6000 TPM Limit (approx 75 rows/min)

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Thread Lock for shared resources (DataFrame updates and console prints)
df_lock = threading.Lock()
print_lock = threading.Lock()
processed_global_count = 0  # Global counter for auto-save

# Queue for AI Processing (Producer-Consumer Pattern)
ai_queue = queue.Queue()
ai_processing_done = threading.Event()

def safe_print(msg):
    with print_lock:
        print(msg)

def save_dataframe_atomic(df, filename):
    """
    Save DataFrame to a temporary file first, then replace the target file.
    This prevents file corruption if the process is interrupted (Ctrl+C) during save.
    """
    temp_file = filename + ".tmp.xlsx"
    try:
        df.to_excel(temp_file, index=False)
        os.replace(temp_file, filename)
    except Exception as e:
        safe_print(f"Error saving file: {e}")
        if os.path.exists(temp_file):
            os.remove(temp_file)

def init_driver(headless=True):
    """Initialize Chrome Driver"""
    options = Options()
    if headless:
        options.add_argument("--headless=new")
    options.add_argument("--window-size=1920,1080")
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--blink-settings=imagesEnabled=false")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option('useAutomationExtension', False)
    options.add_argument("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
    
    driver = webdriver.Chrome(options=options, service=Service(ChromeDriverManager().install()))
    driver.set_page_load_timeout(20)
    return driver

def search_maps_city(driver, query):
    """
    Search Maps and return Name + All Visible Info for matching context.
    """
    try:
        search_url = f"https://www.google.com/maps/search/{quote(query)}"
        driver.get(search_url)
        wait = WebDriverWait(driver, 10)
        
        try:
            # 1. Coba deteksi Detail Page
            wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "h1.DUwDvf")))
            name = driver.find_element(By.CSS_SELECTOR, "h1.DUwDvf").text
            full_text = driver.find_element(By.CSS_SELECTOR, "div[role='main']").text
            return f"{name} {full_text}".replace("\n", " ")
        except:
            # 2. Jika List Card
            try:
                wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "a.hfpxzc")))
                card_link = driver.find_elements(By.CSS_SELECTOR, "a.hfpxzc")
                if card_link:
                    card = card_link[0].find_element(By.XPATH, "./ancestor::div[contains(@class, 'Nv2PK')][1]")
                    return card.text.replace("\n", " ")
            except:
                pass
    except Exception as e:
        # logging.warning(f"Error searching '{query}': {e}")
        pass
    return ""

def get_llm_judgment(batch_data):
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
        try:
            # Proactive delay
            time.sleep(current_delay) 
            
            response = requests.post(GROQ_URL, headers=headers, json=payload)
            
            if response.status_code != 200:
                safe_print(f"Error LLM (Groq) Status: {response.status_code}")
                safe_print(f"Error Body: {response.text}")
                response.raise_for_status()

            try:
                data = response.json()
            except json.JSONDecodeError as json_err:
                safe_print(f"Error LLM (Groq) JSON Decode Error: {json_err}")
                safe_print(f"Raw Response Body: {response.text}")
                raise json_err # Re-raise to trigger the outer exception handler

            content = data['choices'][0]['message']['content']
            
            try:
                # Sanitasi markdown jika ada
                if "```json" in content: 
                    content = content.split("```json")[1].split("```")[0]
                elif "```" in content: 
                    content = content.split("```")[1].split("```")[0]
                
                return json.loads(content.strip())["results"]
            except json.JSONDecodeError as json_err:
                safe_print(f"Error LLM (Groq) Content Parsing Error: {json_err}")
                safe_print(f"Raw AI Content: {content}")
                return None
            
        except Exception as e:
            error_msg = str(e)
            if "429" in error_msg:
                safe_print(f"Rate limit hit (Groq). Waiting {wait_time} seconds before retrying... (Attempt {retry_count+1}/{max_retries})")
                time.sleep(wait_time)
                retry_count += 1
                wait_time *= 2 # Exponential backoff
            else:
                safe_print(f"Error LLM (Groq): {e}")
                return None
    return None

def ai_worker_consumer(df, target_col, output_file):
    """
    Dedicated AI Worker (Consumer Thread).
    Continuously pulls from ai_queue, batches them, and sends to LLM.
    """
    batch_size = 10 # Optimized Batch Size for TPM Limit
    current_batch = []
    
    while not ai_processing_done.is_set() or not ai_queue.empty():
        try:
            # Wait for item with timeout to allow checking loop condition
            idx = ai_queue.get(timeout=2)
            current_batch.append(idx)
            
            # If batch is full, process it
            if len(current_batch) >= batch_size:
                process_ai_batch(current_batch, df, target_col, output_file)
                current_batch = [] # Reset batch
                
        except queue.Empty:
            continue
        except Exception as e:
            safe_print(f"[AI Thread] Error: {e}")
            
    # Process remaining items after signal
    if current_batch:
        safe_print(f"[AI Thread] Processing final batch of {len(current_batch)} items...")
        process_ai_batch(current_batch, df, target_col, output_file)

def process_ai_batch(batch_indices, df, target_col, output_file):
    """Helper to process a batch of indices with AI"""
    batch_data = [{"id": str(idx), "alamat": df.at[idx, 'alamat_usaha_matchapro']} for idx in batch_indices]
    
    safe_print(f"[AI Thread] Processing batch of {len(batch_indices)} items...")
    results = get_llm_judgment(batch_data)
    
    if results:
        with df_lock:
            count_success = 0
            for res in results:
                try:
                    df.at[int(res["id"]), target_col] = res["kode"]
                    count_success += 1
                except:
                    continue
            save_dataframe_atomic(df, output_file)
            safe_print(f"[AI Thread] Saved {count_success} results. (Queue size: {ai_queue.qsize()})")
    
    # Mark tasks as done for queue
    for _ in batch_indices:
        ai_queue.task_done()

def worker_stage1(indices, df, target_col, output_file, worker_id, total_rows):
    """Worker function for parallel Stage 1 searching"""
    global processed_global_count
    
    driver = init_driver(headless=True)
    # to_llm_batch = []  <-- Removed, using queue now
    local_processed = 0
    
    try:
        for idx in indices:
            alamat_input = str(df.at[idx, 'alamat_usaha_matchapro'])
            query = alamat_input
            if 'surabaya' not in query.lower():
                query += ", Surabaya"
            
            # safe_print(f"[Worker {worker_id}] Processing {idx+1}/{total_rows}: {query[:30]}...")
            
            maps_address = search_maps_city(driver, query)
            maps_address_lower = maps_address.lower()
            is_surabaya = 'surabaya' in maps_address_lower
            other_cities = ['sidoarjo', 'gresik', 'jakarta', 'tangerang', 'bekasi', 'malang']
            found_other = any(city in maps_address_lower for city in other_cities)
            
            result_ok = False
            if maps_address == "":
                 result_ok = True
            elif is_surabaya or not found_other:
                result_ok = True
            else:
                with df_lock:
                    df.at[idx, target_col] = 99
            
            if result_ok:
                ai_queue.put(idx) # Push to AI Queue immediately
            
            local_processed += 1
            
            # Update global counter and check for auto-save
            with df_lock:
                processed_global_count += 1
                current_count = processed_global_count
                
                # Auto-save every 20 rows globally
                if current_count % 20 == 0:
                    save_dataframe_atomic(df, output_file)
                    safe_print(f"[Auto-Save] Progress saved at {current_count} processed rows.")
            
            if local_processed % 10 == 0:
                safe_print(f"[Worker {worker_id}] Progress: {local_processed}/{len(indices)} rows. (AI Queue: {ai_queue.qsize()})")
                
    finally:
        driver.quit()
    
    return # No return needed as we push to queue

def main():
    input_file = "./muhammad_alvi_kirana_zulfan_nazal_part_2.xlsx"
    output_file = "./muhammad_alvi_kirana_zulfan_nazal_part_2_selesai.xlsx"
    target_col = 'kode\n1 = ditemukan\n3 = tutup\n99 = tidak ditemukan'
    NUM_WORKERS = 8  # Tentukan jumlah worker (browser parallel)

    print(f"Loading data...")
    
    # 1. Load Input Data
    if not os.path.exists(input_file):
        print(f"Error: Input file '{input_file}' not found.")
        return
    df = pd.read_excel(input_file)
    
    # 2. Check for Existing Output (Resume Capability)
    if os.path.exists(output_file):
        print(f"Found existing output file '{output_file}'. Attempting to resume...")
        try:
            df_out = pd.read_excel(output_file)
            if len(df_out) == len(df):
                df = df_out
                # Check how many actually done
                done_count = df[target_col].notna().sum()
                print(f" -> Sync successful. Resuming with {done_count} rows already processed.")
            else:
                print(f" -> Warning: Row count mismatch (Input: {len(df)}, Output: {len(df_out)}). Backup and start fresh.")
                os.rename(output_file, output_file + ".bak_mismatch")
        except Exception as e:
            print(f" -> Error reading output file (Corrupt?): {e}")
            print(" -> Backing up corrupt file and starting fresh to prevent data loss.")
            backup_name = output_file + ".corrupt"
            if os.path.exists(backup_name): os.remove(backup_name)
            os.rename(output_file, backup_name)

    if target_col not in df.columns: 
        df[target_col] = None

    # Filter rows that haven't been processed yet (in case of resume)
    to_process_indices = df[df[target_col].isna()].index.tolist()
    total_to_process = len(to_process_indices)
    
    if total_to_process == 0:
        print("All rows already processed.")
        return

    print(f"Starting Stage 1: Real Google Maps Search with {NUM_WORKERS} workers ({total_to_process} rows left)...")
    
    # Start AI Consumer Thread
    ai_thread = threading.Thread(target=ai_worker_consumer, args=(df, target_col, output_file))
    ai_thread.daemon = True
    ai_thread.start()
    
    # Split indices into chunks for workers
    chunk_size = (total_to_process + NUM_WORKERS - 1) // NUM_WORKERS
    chunks = [to_process_indices[i:i + chunk_size] for i in range(0, total_to_process, chunk_size)]
    
    with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
        # Pass output_file to worker for saving
        futures = {executor.submit(worker_stage1, chunk, df, target_col, output_file, i+1, len(df)): i for i, chunk in enumerate(chunks)}
        
        for future in as_completed(futures):
            worker_id = futures[future] + 1
            try:
                future.result() # Wait for worker to finish
                safe_print(f"Worker {worker_id} completed Stage 1.")
            except Exception as e:
                safe_print(f"Worker {worker_id} encountered an error: {e}")

    safe_print("\nAll Stage 1 Workers finished. Waiting for AI Queue to empty...")
    ai_processing_done.set() # Signal AI thread to stop when empty
    ai_thread.join() # Wait for AI thread to finish

    print(f"\nFinal save to {output_file}...")
    save_dataframe_atomic(df, output_file)
    print("Done!")

if __name__ == "__main__":
    main()
