# AISStream Quickstart

This directory contains a minimal Python client that connects to the AISStream websocket API and prints AIS messages.  
You will need Python 3.9+.

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Export your API key (replace the value with your own):

```bash
export AISSTREAM_API_KEY="your_api_key"
```

> macOS note: If you see `ssl.SSLCertVerificationError`, run `/Applications/Python 3.11/Install Certificates.command` once to install the system trust store for Python, then rerun the script.

## Usage

Select a bounding box (south-west lat/lon and north-east lat/lon). The example below listens around Rotterdam and stops after five messages:

```bash
python stream_ais.py --bbox 51.90,4.15,52.05,4.55 --limit 5 --pretty
```

### Center/radius targeting

Provide a center coordinate (decimal or DMS) and the script will build the bounding box for you. The example below watches a 10 km radius around the requested Arctic location and expands in 10 km steps if no messages arrive within 60 seconds (up to 80 km):

```bash
python stream_ais.py \
  --center "74°41'48.8\"N,94°50'11.1\"W" \
  --radius-km 10 \
  --expand-km 10 \
  --max-radius-km 80 \
  --message-timeout 60 \
  --pretty
```

### Persisting data

Capture everything you receive by pointing `--output` at a JSON Lines file. Add `--no-stdout` if you only want on-disk storage:

```bash
python stream_ais.py \
  --center "74.69689,-94.83642" \
  --radius-km 25 \
  --message-timeout 90 \
  --output data/arctic-presence.jsonl \
  --flush-output \
  --no-stdout
```

Each message is appended as a single JSON document on its own line, making it easy to post-process with tools like `jq`, pandas, or Spark.

To capture only specific AIS message types, add `--message-type` flags (repeat for more than one):

```bash
python stream_ais.py \
  --bbox 51.90,4.15,52.05,4.55 \
  --message-type StandardClassBPositionReport \
  --output data/rotterdam-classb.jsonl \
  --flush-output
```

If you prefer, pass the API key directly:

```bash
python stream_ais.py --api-key "your_api_key" --bbox 51.90,4.15,52.05,4.55
```

Additional filters:

- `--mmsi 244010107 244620682` — only vessels with these MMSI numbers.
- `--imo 9617155` — filter on specific IMO numbers.

For longer runs you may want to pipe the output to a file:

```bash
python stream_ais.py --bbox 51.90,4.15,52.05,4.55 --pretty > rotterdam.jsonl
```

## Notes

- The script refuses to run without at least one bounding box or MMSI filter to avoid unintentionally subscribing to the global firehose (which can produce a very high message rate).
- Each message is printed as JSON. Add your own processing logic inside `stream()` where the comment prints the raw message.
- Adjust `--limit` (or omit it) depending on how much data you need.
- Remote regions can be sparse. When tracking isolated areas, use `--center` with `--expand-km` so the script will gradually widen the search until the first message arrives or the maximum radius is reached.


### Loading JSONL into Postgres

1. Install dependencies on Windows (PowerShell shown):
   ```powershell
   py -3 -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt
   ```
2. Provide your database credentials via environment variables or a `.env` file (all standard `psycopg` variables are supported). Example `.env` contents:
   ```dotenv
   PGHOST=localhost
   PGPORT=5432
   PGDATABASE=comminatrix
   PGUSER=postgres
   PGPASSWORD=your_password
   ```
3. Run the loader against one of the captured JSONL exports:
   ```powershell
   python ingest_postgres.py --input data\rotterdam.jsonl
   ```
   Override connection details inline if you prefer:
   ```powershell
   python ingest_postgres.py --input data\rotterdam.jsonl --host 127.0.0.1 --user postgres --password Secret123 --db comminatrix
   ```

The script performs idempotent upserts into `public.vessels`. Static AIS messages populate vessel metadata (name, destination, draught, etc.) while position reports continuously refresh latitude/longitude, speed, last contact time, and derived status.
