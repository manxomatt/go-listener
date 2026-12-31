# GSI S2 Go Listener (`go-listener`)

Aplikasi microservice berbasis **Golang** pengganti `server/http/listener.php`, `server/http/listener_mod.php`, `server/s_insert.php`, `server/s_events.php`, dan `server/s_service.php` untuk menerima data lokasi perangkat GPS, mengevaluasi event/alarm, serta menjalankan seluruh service periodik dengan performa tinggi dan penggunaan CPU/RAM rendah di **Linux Ubuntu**.

---

## Fitur yang Diimplementasikan
1. **Non-Blocking HTTP Response (`OK`)**: Langsung membalas `"OK"` (`Content-Length: 2`) ke daemon TCP/UDP GPS Listener, lalu memproses batch JSON melalui *worker pool* asynchronous di memori.
2. **Perbaikan GPS Week Rollover (1024 Minggu)**: Otomatis mengoreksi waktu `dt_tracker` perangkat GPS lama yang terkena bug 1024 minggu (seperti pada `listener_mod.php`).
3. **Alur Lengkap `s_insert.php`**:
   - Validasi format IMEI alfanumerik & batas kecepatan (`<= 1000` km/jam).
   - Pencatatan perangkat yang belum terdaftar ke tabel `gs_objects_unused`.
   - Koreksi waktu GPS (`±10 tahun`, filter `+1 hari`, batas `+1 jam`, dan penyesuaian timezone per objek `time_adj`).
   - Penggabungan parameter sensor (`mergeParams`) dan aturan `acc_ignore` ketika kontak (ACC) mati.
   - Perhitungan sudut arah otomatis (`GetAngle`) saat `angle == 0`.
   - Pembaruan posisi real-time di `gs_objects` (`insert_db_objects`).
   - Pembaruan status berhenti (`dt_last_stop`), bergerak (`dt_last_move`), dan *idle* (`dt_last_idle`) (`insert_db_status`).
   - Perhitungan **Odometer** (`gps` & `sen` `abs`/`rel`) dan **Engine Hours** (`acc` & `sen` `abs`/`rel`) (`insert_db_odo_engh`).
   - Pencatatan perubahan Driver/Passenger/Trailer ke `gs_rilogbook_data` (`insert_db_ri`) dan kode DTC ke `gs_dtc_data` (`insert_db_dtc`).
   - Filter duplikasi lokasi & *GPS drift* (`loc_filter`).
   - Penyimpanan riwayat lokasi ke tabel tunggal `gs_object_data` (`NEW_TABLE_STRUCTURE=true`) maupun tabel per-IMEI (`gs_object_data_<imei>`).
   - Penanganan operasi `loc`, `noloc`, dan `imgloc`.
   - Evaluasi alarm/event (`s_events.php`) secara **native di Go** (`USE_NATIVE_EVENTS=true`: overspeed, underspeed, route/zone in & out, param, sensor, driver/trailer change, connection, GPS, stopped/moving/idle, tracker events, serta notifikasi push/email/SMS/webhook/auto-command), atau opsional forwarding ke `server/http/listener_events.php` (`USE_NATIVE_EVENTS=false`).
4. **Pengganti Penuh `server/s_service.php` (Hybrid HTTP + Scheduler Internal)**:
   - Endpoint `GET` (`/server/s_service.php?op=...`): `sms_gateway_app`, `chat_new_messages`, `tasks_new`, `push_new_events`, `object_exists_system`, `cmd_exec_imei_get`.
   - Endpoint `POST` (validasi `HW_KEY`): `get_cmd_exec`, `set_cmd_exec`, `update_cmd_exec`, `clear_object_history`, serta `service_1min`, `service_5min`, `service_30min`, `service_1h`, `service_12h` (termasuk rotasi mileage harian, jadwal command, maintenance reminder, backup DB via SMTP, scheduled reports, account/object expiry, pembersihan riwayat bertahap *chunked delete*, dan server cleanup).
   - Opsi internal Go scheduler (`ENABLE_SERVICE_SCHEDULER=true`) untuk menjalankan `service_1min` s/d `service_12h` langsung di dalam binary Go.

---

## Cara Build untuk Linux Ubuntu

Dari komputer development (Mac/Linux/Windows) atau langsung di server Ubuntu:

```bash
cd go-listener

# 1. Unduh dependency & jalankan unit test
go mod tidy
make test

# 2. Build binary statis untuk Ubuntu Server (x86_64 / amd64)
make build-linux
```

Hasil build berupa 1 file binary mandiri `go-listener-linux-amd64` (tanpa butuh instalasi Go di server produksi).

---

## Cara Deploy di Linux Ubuntu (Systemd + Nginx/Apache)

1. **Salin file ke server Ubuntu**:
   ```bash
   sudo mkdir -p /opt/go-listener
   sudo cp go-listener-linux-amd64 /opt/go-listener/go-listener
   sudo chmod +x /opt/go-listener/go-listener
   sudo cp .env.example /opt/go-listener/.env
   sudo nano /opt/go-listener/.env
   ```

2. **Pasang sebagai Systemd Service**:
   ```bash
   sudo cp systemd/go-listener.service /etc/systemd/system/go-listener.service
   sudo systemctl daemon-reload
   sudo systemctl enable --now go-listener
   sudo systemctl status go-listener
   ```

3. **Arahkan GPS Listener atau Reverse Proxy (Nginx/Apache)**:
   - **Opsi A (Langsung dari konfigurasi GPS Listener)**: Ubah URL target HTTP listener pada aplikasi TCP/UDP listener ke `http://127.0.0.1:8090/server/http/listener.php`.
   - **Opsi B (Via Nginx Reverse Proxy)**:
     ```nginx
     location ~ ^/server/(http/listener(_mod)?|s_service)\.php$ {
         proxy_pass http://127.0.0.1:8090;
         proxy_http_version 1.1;
         proxy_set_header Host $host;
         proxy_set_header X-Real-IP $remote_addr;
     }
     ```

4. **Cek Health & Statistik Antrean**:
   ```bash
   curl http://127.0.0.1:8090/health
   ```

---

## Cara Build & Deploy di Windows (Installer + Windows Service `gsi-listener`)

Aplikasi ini mendukung mode **Windows Service native** (tanpa butuh NSSM). Saat dijalankan oleh Windows Service Control Manager (SCM), aplikasi otomatis mengubah working directory ke folder instalasi, membaca `.env` di folder tersebut, dan menulis log ke `logs\gsi-listener.log`.

### 1. Build Installer Windows (`.exe`)

Membutuhkan **NSIS (`makensis`)** (di macOS: `brew install nsis`, di Ubuntu: `sudo apt install nsis`, di Windows: install NSIS).

```bash
cd go-listener
make build-windows-installer
```

Hasil build:
- `go-listener-windows-amd64.exe` (binary aplikasi)
- `gsi-listener-setup-windows-amd64.exe` (installer Windows)

### 2. Instalasi di Server Windows

1. Jalankan `gsi-listener-setup-windows-amd64.exe` sebagai **Administrator** (mendukung silent install dengan `/S`).
2. Installer akan:
   - Menginstal binary ke `C:\Program Files\GSI Listener\gsi-listener.exe`.
   - Membuat file konfigurasi `C:\Program Files\GSI Listener\.env` dari `.env.example` (jika `.env` sudah ada saat upgrade, file lama tidak ditimpa).
   - Mendaftarkan Windows Service bernama **`gsi-listener`** dengan tipe startup **Automatic** dan auto-restart saat terjadi error.
   - Langsung menjalankan service **`gsi-listener`**.
3. Sesuaikan konfigurasi database & listener di `C:\Program Files\GSI Listener\.env` (tersedia juga shortcut di Start Menu → **GSI Listener**), lalu restart service:
   ```cmd
   sc stop gsi-listener
   sc start gsi-listener
   ```

### 3. Pengelolaan Service & Log di Windows

```cmd
:: Cek status service
sc query gsi-listener

:: Stop / Start service
sc stop gsi-listener
sc start gsi-listener

:: Cek endpoint health
curl http://127.0.0.1:8090/health
```

- **Log service**: `C:\Program Files\GSI Listener\logs\gsi-listener.log` (bisa diubah melalui `LOG_FILE` di `.env`).
- **Uninstall**: Melalui **Apps & Features / Control Panel** atau shortcut **Uninstall GSI GPS Listener** di Start Menu (service `gsi-listener` otomatis dihentikan dan dihapus).
