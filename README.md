# Async Web Crawling & Parquet Ingestion Pipeline

**Year:** 2025  
**Tech:** Python · aiohttp · BeautifulSoup · Apache Parquet · pyarrow · pandas

Industrial-grade asynchronous web crawling and data ingestion pipeline.

Designed for large-scale corpus acquisition for LLM pre-training data.
Uses async I/O to fetch multiple URLs concurrently while respecting
rate limits and server policies.

## Features
- Fully asynchronous via `asyncio` + `aiohttp` (high throughput, low blocking)
- Semaphore-based concurrency control (prevents IP bans / server overload)
- Exponential backoff on HTTP 429 (rate limit) and connection errors
- HTML paragraph extraction and academic citation removal
- Low-signal content filtering (< 500 chars → dropped)
- Incremental Parquet batch writing (memory-safe for large crawls)
- Structured provenance metadata per record (source URL, ingestion time, latency)

**Input** : Hardcoded or CLI-provided seed URL list  
**Output** : Partitioned Parquet files in data_warehouse/ingested_corpus/

## Usage
```
python web_crawler_pipeline.py [--concurrency 3] [--batch-size 10]
```

Author : Vansh Bhandari
