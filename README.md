<a id="english"></a>

# Modular File Processing Service

**English** | [Türkçe](#turkce)

A modular client-server file processing service built in Python. Clients manage job lifecycles over a Flask REST API, transfer raw files over length-prefixed TCP sockets with SHA-256 verification, offload processing to a separate TCP RPC worker process, and observe live state transitions through a read-only WebSocket monitor.

## Features

- **REST Control Plane:** Creates jobs, triggers processing, exposes job state, and serves JSON results with structured error responses.
- **Verified TCP File Transfer:** Uses 4-byte unsigned big-endian length-prefixed JSON control frames paired with streaming binary uploads/downloads and SHA-256 integrity checks.
- **Isolated RPC Worker:** Runs approved text and CSV processors in a separate threaded TCP process with strict path containment and request ID matching.
- **Live WebSocket Monitor:** Streams an initial snapshot and real-time job lifecycle events to a lightweight browser dashboard without blocking API or transfer threads.
- **Concurrency & Atomic Retry Safety:** Protects lifecycle transitions with per-job locks, guarantees single execution of `READY` jobs, removes partial uploads on failure, and supports clean retries.

## Requirements & Installation

- Python **3.11+**
- Direct dependencies are listed in `requirements.txt`
- Networking, concurrency, CSV, hashing, and decimal operations use the Python standard library

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## Quick Start

Run the worker and API server in separate terminals from the project directory.

**Terminal 1 — Start the RPC worker:**

```bash
python rpc_worker.py
```

**Terminal 2 — Start the API server:**

```bash
python api_server.py
```

**Live Monitor:**

Open [http://localhost:5000/monitor.html](http://localhost:5000/monitor.html) in your browser.

Default local endpoints (all configurable via CLI flags):

| Service | Default Address |
|---|---|
| REST API & Monitor UI | `localhost:5000` |
| TCP File Transfer | `localhost:5001` |
| TCP RPC Worker | `localhost:5002` |
| WebSocket Monitor Stream | `localhost:5003` |

## CLI Client Usage

Run the complete create, upload, process, wait, and verified download workflow:

```bash
python client.py flow text_report samples/unicode_lines.txt
python client.py flow csv_summary samples/scores.csv
```

Individual steps are also available as subcommands (`operations`, `create`, `upload`, `run`, `status`, `result`, `download`). Downloaded reports are saved under `downloads/<job_id>/` by default; run `python client.py --help` or `python client.py <subcommand> --help` for options.

## Operations & Job Lifecycle

- **`text_report` (`.txt`):** Returns character, word, and line counts for UTF-8 text files.
- **`csv_summary` (`.csv`):** Returns row count and per-column summaries (`count`, `min`, `max`, `mean` for numeric columns; non-empty count for others).

```text
WAITING_FOR_UPLOAD -> READY -> PROCESSING -> COMPLETED | FAILED
```

- Each job transitions safely under a lock; failed uploads are cleaned up so they can be retried.
- Inputs, reports, and logs are stored under `data/`; job states live in memory and reset on API restart.

## API & Protocol Reference

### REST Endpoints

| Endpoint | Responses |
|---|---|
| `GET /api/operations` | `200` |
| `POST /api/jobs` | `201` / `400` |
| `POST /api/jobs/<job_id>/run` | `202` / `409` / `404` |
| `GET /api/jobs/<job_id>` | `200` / `404` |
| `GET /api/jobs/<job_id>/result` | `200` (Completed), `202` (Processing), `409` (Waiting/Ready), `422` (Failed), `404` (Not found) |

Job creation accepts `{"operation": "...", "filename": "..."}`. Completed results include `result` and `report_filename`. Error responses use `{"error": {"code": "...", "message": "..."}}`.

### TCP & RPC Framing

- **Framing:** 4-byte unsigned big-endian length prefix + UTF-8 JSON object
- **Limits:** 64 KiB control message, 10 MiB input file
- **Transfer Connections:** One upload or download per TCP connection with full partial-read handling and SHA-256 verification

| Message | Request Fields | Success Response Fields |
|---|---|---|
| `UPLOAD` | `action`, `job_id`, `filename`, `size`, `sha256` | `ok`, `job_id`, `status` |
| `DOWNLOAD` | `action`, `job_id`, `report_filename` | `ok`, `filename`, `size`, `sha256` |
| `RPC` | `request_id`, `job_id`, `operation`, `input_file` | `request_id`, `ok`, `result`, `report_filename` |

Error responses return `ok: false` and `error: {code, message}`. The worker only dispatches allowlisted operations and enforces that `input_file` resolves inside `jobs/<job_id>/`.

## Screenshots

![Live monitor](images/monitor-live-events.png)

## Integration Tests

Run the end-to-end integration test suite (starts isolated API and worker processes on free local ports and writes outputs to `.test_runs/`):

```bash
python verify.py
```

To include headless browser verification of the live WebSocket monitor, pass a Chromium/Chrome executable path:

```bash
python verify.py --browser "/path/to/chrome"
```

---

<a id="turkce"></a>

# Modüler Dosya İşleme Servisi

[English](#english) | **Türkçe**

Python ile geliştirilmiş modüler bir istemci-sunucu dosya işleme servisidir. İstemciler iş yaşam döngüsünü Flask REST API üzerinden yönetir, ham dosyaları SHA-256 doğrulamalı uzunluk önekli (length-prefixed) TCP soketleriyle aktarır, işlemeyi ayrı bir TCP RPC worker sürecine devreder ve canlı durum geçişlerini salt okunur bir WebSocket izleme panelinden takip eder.

## Özellikler

- **REST Kontrol Katmanı:** İş oluşturur, işlemeyi tetikler, iş durumunu sunar ve yapılandırılmış hata yanıtlarıyla JSON sonuçları döndürür.
- **Doğrulanmış TCP Dosya Aktarımı:** 4 baytlık işaretsiz big-endian uzunluk önekli JSON kontrol çerçevelerini akış tabanlı ikili yükleme/indirme ve SHA-256 bütünlük kontrolleriyle birleştirir.
- **İzole RPC Worker:** Onaylı metin ve CSV işleyicilerini katı yol kısıtlaması (path containment) ve istek kimliği eşleştirmesiyle ayrı bir çok iş parçacıklı TCP sürecinde çalıştırır.
- **Canlı WebSocket İzleme:** API veya aktarım iş parçacıklarını bloklamadan hafif bir tarayıcı paneline başlangıç anlık görüntüsü ve gerçek zamanlı iş yaşam döngüsü olayları aktarır.
- **Eşzamanlılık ve Güvenli Yeniden Deneme:** Yaşam döngüsü geçişlerini iş bazlı kilitlerle korur, `READY` işlerin yalnızca bir kez çalışmasını garanti eder, başarısız yüklemelerde kısmi dosyaları temizler ve sorunsuz yeniden denemeye izin verir.

## Gereksinimler ve Kurulum

- Python **3.11+**
- Doğrudan bağımlılıklar requirements.txt dosyasında listelenir
- Ağ iletişimi, eşzamanlılık, CSV, hashing ve ondalık sayı işlemleri Python standart kütüphanesini kullanır

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## Hızlı Başlangıç

Worker ve API sunucusunu proje dizininde iki ayrı terminalde başlatın.

**Terminal 1 — RPC worker sürecini başlatın:**

```bash
python rpc_worker.py
```

**Terminal 2 — API sunucusunu başlatın:**

```bash
python api_server.py
```

**Canlı İzleme Paneli:**

Tarayıcınızda [http://localhost:5000/monitor.html](http://localhost:5000/monitor.html) adresini açın.

Varsayılan yerel uç noktalar (tümü CLI parametreleriyle değiştirilebilir):

| Servis | Varsayılan Adres |
|---|---|
| REST API ve İzleme Arayüzü | `localhost:5000` |
| TCP Dosya Aktarımı | `localhost:5001` |
| TCP RPC Worker | `localhost:5002` |
| WebSocket İzleme Akışı | `localhost:5003` |

## CLI İstemci Kullanımı

Oluşturma, yükleme, işleme, bekleme ve doğrulanmış indirme adımlarının tamamını tek komutla çalıştırın:

```bash
python client.py flow text_report samples/unicode_lines.txt
python client.py flow csv_summary samples/scores.csv
```

Adımlar ayrı alt komutlar olarak da kullanılabilir (`operations`, `create`, `upload`, `run`, `status`, `result`, `download`). İndirilen raporlar varsayılan olarak `downloads/<job_id>/` altında saklanır; seçenekler için `python client.py --help` veya `python client.py <alt_komut> --help` çalıştırabilirsiniz.

## İşlemler ve İş Yaşam Döngüsü

- **`text_report` (`.txt`):** UTF-8 metin dosyaları için karakter, kelime ve satır sayılarını döndürür.
- **`csv_summary` (`.csv`):** Satır sayısını ve sütun özetlerini döndürür (sayısal sütunlarda adet, min, max, ortalama; diğerlerinde boş olmayan hücre sayısı).

```text
WAITING_FOR_UPLOAD -> READY -> PROCESSING -> COMPLETED | FAILED
```

- Durum geçişleri kilit altında güvenli şekilde yürütülür; başarısız yüklemeler temizlenir ve yeniden denenebilir.
- Girdiler, raporlar ve loglar `data/` altında tutulur; iş durumları bellekte saklanır ve API yeniden başlatıldığında sıfırlanır.

## API ve Protokol Referansı

### REST Uç Noktaları

| Uç Nokta | Yanıtlar |
|---|---|
| `GET /api/operations` | `200` |
| `POST /api/jobs` | `201` / `400` |
| `POST /api/jobs/<job_id>/run` | `202` / `409` / `404` |
| `GET /api/jobs/<job_id>` | `200` / `404` |
| `GET /api/jobs/<job_id>/result` | `200` (Tamamlandı), `202` (İşleniyor), `409` (Bekliyor/Hazır), `422` (Başarısız), `404` (Bulunamadı) |

İş oluşturma `{"operation": "...", "filename": "..."}` gövdesini kabul eder. Tamamlanan sonuçlar `result` ve `report_filename` alanlarını içerir. Hata yanıtları `{"error": {"code": "...", "message": "..."}}` biçimindedir.

### TCP ve RPC Çerçeveleme

- **Çerçeveleme:** 4 bayt işaretsiz big-endian uzunluk öneki + UTF-8 JSON nesnesi
- **Sınırlar:** 64 KiB kontrol mesajı, 10 MiB girdi dosyası
- **Aktarım Bağlantıları:** Her TCP bağlantısı kısmi okuma desteği ve SHA-256 doğrulamasıyla tek bir yükleme veya indirme işlemi gerçekleştirir

| Mesaj | İstek Alanları | Başarılı Yanıt Alanları |
|---|---|---|
| `UPLOAD` | `action`, `job_id`, `filename`, `size`, `sha256` | `ok`, `job_id`, `status` |
| `DOWNLOAD` | `action`, `job_id`, `report_filename` | `ok`, `filename`, `size`, `sha256` |
| `RPC` | `request_id`, `job_id`, `operation`, `input_file` | `request_id`, `ok`, `result`, `report_filename` |

Hata yanıtları `ok: false` ve `error: {code, message}` döndürür. Worker yalnızca izin verilen işlemleri çalıştırır ve `input_file` yolunun `jobs/<job_id>/` içinde kaldığını doğrular.

## Ekran Görüntüleri

![Canlı izleme paneli](images/monitor-live-events.png)

## Entegrasyon Testleri

Uçtan uca entegrasyon test paketini çalıştırın (boş yerel portlarda izole API ve worker süreçleri başlatır, çıktıları `.test_runs/` klasörüne yazar):

```bash
python verify.py
```

Canlı WebSocket izleme panelinin headless tarayıcı doğrulamasını dahil etmek için bir Chromium/Chrome yürütülebilir dosya yolu verin:

```bash
python verify.py --browser "/path/to/chrome"
```
