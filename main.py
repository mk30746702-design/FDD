"""
Apify Actor: HTTP Download → ZIP → Apify Storage
"""

import asyncio
import os
import re
import tempfile
import zipfile
from datetime import datetime
from pathlib import Path

import aiofiles
import httpx
from apify import Actor


async def download_file(url: str, dest_path: str, timeout: int = 3600) -> dict:
    """Download a file from a URL to dest_path, with progress logging."""
    print(f"📥 Downloading: {url}")

    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client:
        async with client.stream("GET", url) as response:
            response.raise_for_status()
            total = int(response.headers.get("content-length", 0))
            downloaded = 0

            async with aiofiles.open(dest_path, "wb") as f:
                async for chunk in response.aiter_bytes(chunk_size=1024 * 1024):
                    await f.write(chunk)
                    downloaded += len(chunk)
                    if total:
                        pct = downloaded / total * 100
                        print(f"⏳ {pct:.1f}% ({downloaded / 1024**2:.1f} MB / {total / 1024**2:.1f} MB)")

    size = os.path.getsize(dest_path)
    print(f"✅ Download complete: {size / 1024**2:.2f} MB")
    return {"size": size, "content_type": response.headers.get("content-type", "")}


def compress_to_zip(source_path: str, zip_path: str, arcname: str) -> int:
    """Compress a single file into a ZIP archive."""
    print("🗜️  Compressing to ZIP...")
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        zf.write(source_path, arcname=arcname)
    size = os.path.getsize(zip_path)
    print(f"✅ ZIP created: {size / 1024**2:.2f} MB")
    return size


def safe_filename(name: str, max_len: int = 200) -> str:
    """Sanitize a string for use as a KVS key or filename."""
    name = re.sub(r"[^A-Za-z0-9._-]", "_", name)
    return name[:max_len]


async def main():
    """Main Apify Actor entry point."""
    async with Actor() as actor:
        actor_input = await actor.get_input() or {}

        download_url: str = actor_input.get("downloadUrl", "").strip()
        filename: str = actor_input.get("filename", "").strip()
        upload_to_kvs: bool = actor_input.get("uploadToKeyValueStore", True)
        upload_to_dataset: bool = actor_input.get("uploadToDataset", True)
        timeout: int = actor_input.get("timeout", 3600)

        if not download_url:
            print("❌ No downloadUrl provided.")
            await actor.fail()
            return

        if not filename:
            filename = Path(download_url.split("?")[0]).name or "downloaded_file"

        stem = Path(filename).stem
        zip_name = f"{stem}.zip"

        with tempfile.TemporaryDirectory() as tmp:
            raw_path = os.path.join(tmp, filename)
            zip_path = os.path.join(tmp, zip_name)

            dl_info = await download_file(download_url, raw_path, timeout)
            zip_size = compress_to_zip(raw_path, zip_path, arcname=filename)

            result_data = {
                "success": True,
                "timestamp": datetime.now().isoformat(),
                "download_url": download_url,
                "original_filename": filename,
                "zip_filename": zip_name,
                "original_size_bytes": dl_info["size"],
                "zip_size_bytes": zip_size,
                "content_type": dl_info["content_type"],
            }

            if upload_to_kvs:
                print("📦 Uploading ZIP to Key-Value Store...")
                kvs = await actor.open_key_value_store()
                kvs_key = safe_filename(zip_name)

                async with aiofiles.open(zip_path, "rb") as f:
                    zip_bytes = await f.read()

                await kvs.set_value(kvs_key, zip_bytes, content_type="application/zip")
                result_data["kvs_key"] = kvs_key
                print(f"✅ Uploaded to KVS with key: {kvs_key}")

            if upload_to_dataset:
                print("📤 Pushing metadata to Dataset...")
                dataset = await actor.open_dataset()
                await dataset.push_data(result_data)
                print("✅ Dataset updated")

            await actor.push_data(result_data)

        print("\n🎉 Actor completed successfully!")
        print(f"📊 Result: {result_data}")


if __name__ == "__main__":
    asyncio.run(main())
