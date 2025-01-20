from __future__ import annotations

import argparse
import asyncio
import logging
import os
import re
import time
from pathlib import Path

import aiohttp
import pandas as pd
from bs4 import BeautifulSoup

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Seed URL list — targeting high-quality math/logic/CS Wikipedia articles
# ---------------------------------------------------------------------------
DEFAULT_SEED_URLS = [
    f"https://en.wikipedia.org/wiki/{topic}" for topic in [
        "Mathematical_logic",
        "Automated_theorem_proving",
        "Formal_verification",
        "Category_theory",
        "Model_theory",
        "Proof_theory",
        "Computability_theory",
        "Lambda_calculus",
        "Type_theory",
        "Discrete_mathematics",
    ]
]

# ---------------------------------------------------------------------------
# Output directory (relative to script location)
# ---------------------------------------------------------------------------
# When script lives in final_project/web_crawler/ , go up to dataacuratorprojects
_SCRIPT_DIR      = Path(__file__).parent.parent.parent
OUTPUT_DIRECTORY = _SCRIPT_DIR / "data_warehouse" / "ingested_corpus"


# ---------------------------------------------------------------------------
# Pipeline Class
# ---------------------------------------------------------------------------
class IndustrialDataIngestionPipeline:
    """
    Asynchronous web crawling pipeline with concurrency control,
    error recovery, HTML extraction, and Parquet batch output.
    """

    def __init__(
        self,
        urls             : list[str],
        concurrency_limit: int = 3,
        max_retries      : int = 3,
        output_directory : Path = OUTPUT_DIRECTORY,
    ) -> None:
        self.urls             = urls
        self.semaphore        = asyncio.Semaphore(concurrency_limit)
        self.max_retries      = max_retries
        self.output_directory = output_directory
        self.headers = {
            "User-Agent": (
                "Curator_Portfolio_Project/2.0 "
                "(research-only; contact: curator@example.com) "
                "aiohttp/3.9"
            )
        }
        self._extracted_records: list[dict] = []
        self._batch_counter = 0

    def _clean_and_normalize(self, text: str) -> str:
        """
        Removes academic citations, structural markup, and excess whitespace.

        Examples of removed patterns:
          - Wikipedia citation numbers: [1], [2], [edit]
          - Multiple consecutive whitespace characters
        """
        text = re.sub(r"\[\d+\]|\[edit\]", "", text)
        text = re.sub(r"\s+", " ", text)
        return text.strip()

    async def _fetch_and_parse(self, session: aiohttp.ClientSession, url: str) -> None:
        """
        Asynchronously fetches a URL with exponential backoff retry.

        Enforces the concurrency semaphore to prevent overwhelming the server.
        On HTTP 429 (rate limited), backs off before retrying.
        On successful fetch, extracts and stores paragraph text.
        """
        async with self.semaphore:
            for attempt in range(self.max_retries):
                try:
                    start_time = time.time()
                    async with session.get(
                        url, headers=self.headers, timeout=aiohttp.ClientTimeout(total=15)
                    ) as response:

                        if response.status == 200:
                            html_content = await response.text()
                            latency      = time.time() - start_time

                            soup       = BeautifulSoup(html_content, "html.parser")
                            paragraphs = soup.find_all("p")
                            raw_text   = " ".join([p.get_text() for p in paragraphs])
                            cleaned    = self._clean_and_normalize(raw_text)

                            if len(cleaned) < 500:
                                logger.warning(f"Low-signal content on {url} ({len(cleaned)} chars) — dropped")
                                return

                            record = {
                                "source_url"      : url,
                                "title"           : soup.title.string if soup.title else "Unknown Title",
                                "raw_content"     : cleaned,
                                "ingested_at_unix": int(time.time()),
                                "latency_seconds" : round(latency, 3),
                                "char_count"      : len(cleaned),
                            }
                            self._extracted_records.append(record)
                            logger.info(
                                f"[SUCCESS] {url} — {len(cleaned):,} chars, "
                                f"latency={latency:.2f}s"
                            )
                            return

                        elif response.status == 429:
                            backoff = 2 ** attempt
                            logger.warning(f"[429 RATE LIMITED] Backing off {backoff}s for {url}")
                            await asyncio.sleep(backoff)

                        else:
                            logger.error(f"[HTTP {response.status}] {url}")
                            return

                except Exception as exc:
                    logger.error(
                        f"[ATTEMPT {attempt+1}/{self.max_retries}] "
                        f"Error for {url}: {exc}"
                    )
                    await asyncio.sleep(1)

    async def _flush_to_parquet(self) -> None:
        """
        Writes accumulated in-memory records to a partitioned Parquet file
        and clears the buffer to free RAM.
        """
        if not self._extracted_records:
            return

        df       = pd.DataFrame(self._extracted_records)
        out_dir  = self.output_directory
        out_dir.mkdir(parents=True, exist_ok=True)
        filename = out_dir / f"batch_{self._batch_counter}.parquet"

        df.to_parquet(filename, compression="snappy", index=False)
        logger.info(
            f"[WAREHOUSE WRITE] Batch {self._batch_counter} → {filename} "
            f"({len(df):,} records)"
        )

        self._batch_counter += 1
        self._extracted_records.clear()

    async def run_pipeline(self) -> None:
        """
        Runs all URL fetches concurrently using asyncio.gather,
        then flushes all collected records to Parquet storage.
        """
        async with aiohttp.ClientSession() as session:
            tasks = [self._fetch_and_parse(session, url) for url in self.urls]
            await asyncio.gather(*tasks)
            await self._flush_to_parquet()

        logger.info(f"Pipeline complete. {self._batch_counter} batch(es) written to {self.output_directory}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(args: argparse.Namespace) -> None:
    pipeline = IndustrialDataIngestionPipeline(
        urls              = DEFAULT_SEED_URLS,
        concurrency_limit = args.concurrency,
        max_retries       = args.retries,
    )
    asyncio.run(pipeline.run_pipeline())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Async web crawling pipeline → Apache Parquet storage.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--concurrency", type=int, default=3,
        help="Max simultaneous HTTP connections",
    )
    parser.add_argument(
        "--retries", type=int, default=3,
        help="Max retries per URL on failure",
    )
    args = parser.parse_args()
    main(args)
