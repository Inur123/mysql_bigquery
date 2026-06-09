import os
import mysql.connector
import pandas as pd
from google.cloud import bigquery
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Fungsi untuk membuat koneksi database segar
def get_db_connection():
    conn = mysql.connector.connect(
        host=os.getenv("DB_HOST"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_DATABASE"),
        port=int(os.getenv("DB_PORT", 3306)),
        connect_timeout=600
    )
    # Set session timeouts
    cursor = conn.cursor()
    cursor.execute("SET SESSION net_read_timeout = 600")
    cursor.execute("SET SESSION net_write_timeout = 600")
    cursor.close()
    return conn

client = bigquery.Client.from_service_account_json(
    os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "service_account.json")
)

project_id = os.getenv("BQ_PROJECT_ID")
dataset_id = os.getenv("BQ_DATASET_ID")

tables = ["m_penyedia", "m_pelanggan", "tb_order"]

# ===============================
# LOOP TABEL
# ===============================
for table in tables:
    print(f"\n🚀 Full refresh: {table}")

    table_id = f"{project_id}.{dataset_id}.{table}"

    chunksize = 20000
    offset = 0
    is_first_chunk = True
    chunk_count = 0

    print(f"📖 Membaca data dari tabel '{table}' per {chunksize} baris...")

    while True:
        # Koneksi baru dibuka per batch agar tidak terjadi timeout/idle saat uploading ke BigQuery
        conn = get_db_connection()
        
        # Ambil data per batch dengan LIMIT dan OFFSET
        query = f"SELECT * FROM {table} LIMIT {chunksize} OFFSET {offset}"
        df_chunk = pd.read_sql(query, conn)
        
        # Tutup koneksi secepatnya setelah data masuk ke memori Python
        conn.close()

        if df_chunk.empty:
            if is_first_chunk:
                print(f"⚠️ Tabel '{table}' kosong di MySQL.")
            break

        chunk_count += 1
        print(f"⏳ Memproses batch #{chunk_count} (baris ke {offset} s/d {offset + len(df_chunk)})...")

        # convert timedelta kalau ada, dan atasi kolom ID/Kode/Status yang berubah jadi float akibat NULL
        for col in df_chunk.columns:
            if df_chunk[col].dtype == "timedelta64[ns]":
                df_chunk[col] = df_chunk[col].astype(str)
            elif df_chunk[col].isnull().all():
                # Jika seluruh kolom null, paksa jadi object berisi None agar cocok dengan tipe data apa pun di BigQuery
                df_chunk[col] = df_chunk[col].astype(object).where(df_chunk[col].notnull(), None)
            elif col.startswith('id_') or col.endswith('_id') or col.startswith('tgl_') or 'id' in col.lower() or 'kode' in col.lower() or 'no' in col.lower() or 'status' in col.lower() or 'tgl' in col.lower() or 'tanggal' in col.lower():
                # Ubah ke string bersih untuk kolom ID/Tanggal/Status/Kode, biarkan yang kosong menjadi None
                df_chunk[col] = df_chunk[col].apply(
                    lambda x: None if pd.isna(x) else str(int(x) if isinstance(x, (float, int)) and float(x).is_integer() else x)
                )

        # Batch pertama akan me-replace tabel (WRITE_TRUNCATE)
        # Batch selanjutnya akan ditambahkan di bawahnya (WRITE_APPEND)
        write_mode = "WRITE_TRUNCATE" if is_first_chunk else "WRITE_APPEND"
        job_config = bigquery.LoadJobConfig(
            write_disposition=write_mode
        )

        job = client.load_table_from_dataframe(df_chunk, table_id, job_config=job_config)
        job.result() # Tunggu sampai batch selesai diupload
        
        is_first_chunk = False
        offset += chunksize

        # Jika data yang dikembalikan kurang dari chunksize, berarti ini batch terakhir
        if len(df_chunk) < chunksize:
            break

    print(f"✅ {table} berhasil sync (Total {chunk_count} batch/chunk)")

print("\n🎉 Semua tabel sudah sinkron 100%")