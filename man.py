import pandas as pd
import re
import unicodedata
import requests
import json
import io
import gc
from datetime import datetime
from google.cloud import storage
from google.cloud import bigquery

# --- Configuration ---

BUCKET_NAME = "diethub_calls"
PROJECT_ID = "data-analysis-450711"
DATASET_ID = "Crm_Diethub"
TABLE_ID = "Crm_Calls"
BITRIX_WEBHOOK = "https://diet-hub.bitrix24.com/rest/625003/f2ijr5q7sa4w5z6g/"


def normalize_arabic(text):
    if pd.isna(text): return ""
    if text is False: return ""
    
    arabic_digits = {'٠':'0', '١':'1', '٢':'2', '٣':'3', '٤':'4',
                     '٥':'5', '٦':'6', '٧':'7', '٨':'8', '٩':'9'}
    text = str(text)
    for arabic, western in arabic_digits.items():
        text = text.replace(arabic, western)
    text = re.sub(r'[\u0600-\u06FF]', '', text)
    text = unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode('utf-8')
    return text.strip()


def normalize_lists(val):
    """
    Fix for 'cannot mix list and non-list':
    Converts list ['A', 'B'] -> string "A, B"
    """
    if isinstance(val, list):
        return ", ".join([str(v) for v in val if v])
    if val is False: 
        return None
    return val


def extract_last_10_digits(text):
    """
    Helper function:
    1. Removes all non-digit characters (spaces, +, -, commas).
    2. Takes the FIRST number if multiple are found (e.g., separated by comma).
    3. Returns the LAST 10 digits if the total length is >= 10.
    """
    if pd.isna(text) or text == '':
        return None
    
    # 1. Normalize Arabic digits to English (important for Egypt/KSA)
    text = normalize_arabic(str(text))
    
    # 2. Handle "Two numbers" case (e.g., "010123... , 012345...")
    # We split by comma or common separators and take the FIRST part only
    if ',' in text:
        text = text.split(',')[0]
    elif ' - ' in text and len(text) > 20: # Edge case if separated by dash
        text = text.split(' - ')[0]

    # 3. Remove EVERYTHING except digits
    digits = re.sub(r'\D', '', text) 
    
    # 4. Logic: Must have at least 10 digits to be valid
    if len(digits) >= 10:
        # Extract the LAST 10 digits (Right to Left)
        return digits[-10:]
        
    return None


def fetch_all_bitrix_users():
    all_users = []
    start = 0

    while True:
        params = {
            "start": start
        }

        res = requests.post(
            f"{BITRIX_WEBHOOK}/user.get",
            json=params,
            timeout=60
        ).json()

        batch = res.get("result", [])
        if not batch:
            break

        all_users.extend(batch)

        if "next" in res:
            start = res["next"]
        else:
            break

    return all_users

def fetch_sip_lines_map():
    sip_map = {}
    start = 0

    print("Fetching Voximplant SIP lines...")

    while True:
        params = {
            "start": start
        }

        try:
            # Call the specific method for SIP lines
            res = requests.post(
                f"{BITRIX_WEBHOOK}/voximplant.sip.get",
                json=params,
                timeout=60
            ).json()

            batch = res.get("result", [])
            if not batch:
                break

            # Build the map directly
            for item in batch:
                reg_id = item.get('REG_ID')
                title = item.get('TITLE')
                
                if reg_id and title:
                    # Create the key with 'reg' prefix as requested
                    key = f"reg{reg_id}"
                    sip_map[key] = title

            # Handle Pagination (standard Bitrix logic)
            if "next" in res:
                start = res["next"]
                time.sleep(0.5) # Slight delay to be safe
            else:
                break
                
        except Exception as e:
            print(f"Error fetching SIP lines: {e}")
            break

    print(f"Mapped {len(sip_map)} SIP lines.")
    return sip_map


# 3. BITRIX MAPS

def get_bitrix_maps():
    print("Fetching Maps...")
    
    maps = {'portal_name': {},'portal_user': {},'call_type': {}}

    try:
        users = fetch_all_bitrix_users() 
        for u in users:
            user_id = str(u.get("ID"))
            first = u.get("NAME", "")
            last = u.get("LAST_NAME", "")
            full_name = f"{first} {last}".strip()

            maps["portal_user"][user_id] = normalize_arabic(full_name)
        
        maps["portal_name"] = fetch_sip_lines_map()

        maps["call_type"] = {
            '0': 'Outgoing',
            '1': 'Incoming'}

    except Exception as e:
        print(f" Map Error: {e}")
    return maps

def fix_date_format(date_str):
    
    if pd.isna(date_str) or str(date_str).strip() in ['', 'nan', 'None', 'NaT', 'False']:
        return None

    # 2. Normalize Text (Arabic -> English)
    date_str = normalize_arabic(str(date_str)).strip()

    
    date_str = re.sub(r'[+-]\d{2}:?\d{2}$', '', date_str) 

    # 4. Clean T/Z and milliseconds
    date_str = re.sub(r'[TZ]', ' ', date_str) 
    date_str = re.sub(r'\.\d+', '', date_str)  
    date_str = date_str.strip()

    # 5. Try Formats
    formats_to_try = [
        '%Y-%m-%d %H:%M:%S',  # Standard ISO (Bitrix default)
        '%Y-%m-%d %H:%M',
        '%Y-%m-%d',           # Date only
        '%d/%m/%Y %H:%M:%S',  # European/Middle East style
        '%m/%d/%Y %H:%M:%S',
        '%d-%m-%Y',
        '%d/%m/%Y',
        '%Y/%m/%d',
        '%Y%m%d',
    ]

    for fmt in formats_to_try:
        try:
            dt = datetime.strptime(date_str, fmt)
            # SUCCESS! Return standard YYYY-MM-DD
            return dt.strftime('%Y-%m-%d') 
        except ValueError:
            continue

    # 6. Fallback: Pandas usually handles everything else
    try:
        dt = pd.to_datetime(date_str, errors='coerce', dayfirst=True)
        if pd.notnull(dt):
            return dt.strftime('%Y-%m-%d')
    except:
        pass

    return None




# 4. MAIN PIPELINE

def main_pipeline():
    # 1. Read Data
    print(f" Reading Bucket: {BUCKET_NAME}")
    storage_client = storage.Client()
    blobs = list(storage_client.list_blobs(BUCKET_NAME))
    
    dfs = []
    for blob in blobs:
        if blob.name.endswith(".json"):
            try:
                content = blob.download_as_text()
                data = json.loads(content)
                items = data.get('result', []) if isinstance(data, dict) else data
                if items:
                    dfs.append(pd.DataFrame(items))
                del content, data, items
                gc.collect()
            except Exception as e:
                print(f" Error {blob.name}: {e}")

    if not dfs:
        print("No data found.")
        return

    print(" Merging DataFrames...")
    df = pd.concat(dfs, ignore_index=True)
    del dfs
    gc.collect()

    # 2. Get Maps
    maps = get_bitrix_maps()
    
    USER_COLUMNS = {
    "PORTAL_USER_ID"
    }
    PORTAL_NUMBER_sip = {"PORTAL_NUMBER"}
    Phone_number_column = {"PHONE_NUMBER"}
    Call_type_column = {"CALL_TYPE"}
    Date_columns = {"CALL_START_DATE"}



    # 3. Apply Mappings
    print(" Mapping Values...")
    if "PORTAL_USER_ID" in df.columns:
        df["PORTAL_USER_ID_NAME"] = df["PORTAL_USER_ID"].astype(str).map(maps['portal_user']).fillna(df["PORTAL_USER_ID"])
        
    if "PORTAL_NUMBER" in df.columns:
        df["PORTAL_NUMBER_NAME"] = df["PORTAL_NUMBER"].astype(str).map(maps['portal_name']).fillna(df["PORTAL_NUMBER"])

    if "CALL_TYPE" in df.columns:
        df["CALL_TYPE_NAME"] = df["CALL_TYPE"].astype(str).map(maps['call_type']).fillna("Unknown")

    # 4. Clean Lists
    print(" Fixing Lists...")
    for col in df.columns:
        if df[col].dtype == 'object':
            df[col] = df[col].apply(normalize_lists)

    # 5. Clean Phone Number
    print(" Cleaning Data...")
    if "PHONE_NUMBER" in df.columns:
        df['clean_phone_10_digits'] = df['PHONE_NUMBER'].apply(extract_last_10_digits)

    # 6. Process Dates
    print(" Processing Dates...")
    # Defined explicitly here
    date_columns_to_fix = ["CALL_START_DATE", "CALL_FAILED_DATE"] 
    
    for col in df.columns:
        if col in date_columns_to_fix:
            df[col] = df[col].apply(fix_date_format)
            print(f"   > Fixed Date Format: {col}")

    
    client = bigquery.Client(project=PROJECT_ID)
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"
    
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",
        source_format=bigquery.SourceFormat.PARQUET 
    )

    try:
        job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
        job.result()
        print("Pipeline Success!")
    except Exception as e:
        print(f" Upload Failed: {e}")

if __name__ == "__main__":
    main_pipeline()