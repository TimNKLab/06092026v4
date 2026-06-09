# 🚢 Panduan Deploy: Oracle Cloud Free Tier

NKDash Solo Mode didesain untuk berjalan di **Always Free ARM VM** Oracle Cloud dengan biaya $0 selamanya.

## 📦 Spesifikasi Target
-   **OCPU:** 2 - 4 (ARM Ampere)
-   **RAM:** 12GB - 24GB
-   **Disk:** 50GB+ Block Volume
-   **OS:** Ubuntu 22.04 / 24.04

## 🛠️ Langkah Instalasi

### 1. Persiapan VM
1.  Buka [Oracle Cloud Console](https://cloud.oracle.com).
2.  Buat instance baru (Ampere ARM).
3.  Di bagian **Security List**, buka port:
    -   `8050` (Dash BI)
    -   `8501` (Admin UI - Opsional, sarankan gunakan VPN/SSH tunnel)

### 2. Install Docker
Di terminal VM Anda:
```bash
curl -fsSL https://get.docker.com -o get-docker.sh
sudo sh get-docker.sh
```

### 3. Deploy App
```bash
git clone <repo-url>
cd nkdash
cp .env.example .env
# Edit .env dengan kredensial asli
mkdir -p data-lake
docker-compose up -d --build
```

## 🔄 Pemeliharaan & Monitoring

### Melihat Logs
```bash
docker-compose logs -f
```

### Monitor Pemakaian Memori
```bash
docker stats
```

### Reset Data (Hati-hati!)
Hapus isi folder `data-lake/` dan restart container.
