"""
Apify Actor: HTTP Download → ZIP → Backblaze B2
"""

import asyncio
import io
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
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        zf.write(source_path, arcname=arcname)
    size = os.path.getsize(zip_path)
    print(f"✅ ZIP created: {size / 1024**2:.2f} MB")
    return size


def safe_filename(name: str, max_len: int = 200) -> str:
    """Sanitize a string for use as a key or filename."""
    name = re.sub(r"[^A-Za-z0-9._-]", "_", name)
    return name[:max_len]


async def b2_authorize(key_id: str, app_key: str) -> dict:
    """Authorize with Backblaze B2 and return account info."""
    print("🔑 Authorizing with Backblaze B2...")
    async with httpx.AsyncClient() as client:
        response = await client.get(
            "https://api.backblazeb2.com/b2api/v2/b2_authorize_account",
            auth=(key_id, app_key)
        )
        response.raise_for_status()
        data = response.json()
        print("✅ B2 authorization successful")
        return data


async def b2_get_upload_url(api_url: str, auth_token: str, bucket_id: str) -> dict:
    """Get upload URL for a B2 bucket."""
    async with httpx.AsyncClient() as client:
        response = await client.post(
            f"{api_url}/b2api/v2/b2_get_upload_url",
            headers={"Authorization": auth_token},
            json={"bucketId": bucket_id}
        )
        response.raise_for_status()
        return response.json()


async def b2_find_bucket_id(api_url: str, auth_token: str, account_id: str, bucket_name: str) -> str:
    """Find bucket ID by name."""
    async with httpx.AsyncClient() as client:
        response = await client.post(
            f"{api_url}/b2api/v2/b2_list_buckets",
            headers={"Authorization": auth_token},
            json={"accountId": account_id, "bucketName": bucket_name}
        )
        response.raise_for_status()
        buckets = response.json().get("buckets", [])
        if not buckets:
            raise ValueError(f"Bucket '{bucket_name}' not found")
        return buckets[0]["bucketId"]


async def b2_upload_file(api_url: str, auth_token: str, bucket_id: str, filename: str, file_path: str, max_retries: int = 5) -> dict:
    """Upload a file to Backblaze B2 by streaming from disk, with retry."""
    import hashlib
    safe_name = safe_filename(filename)
    file_size = os.path.getsize(file_path)

    print(f"🔢 Computing SHA1...")
    sha1 = hashlib.sha1()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            sha1.update(chunk)
    sha1_hex = sha1.hexdigest()

    print(f"🚀 Uploading to Backblaze B2: {safe_name} ({file_size / 1024**2:.2f} MB)...")

    for attempt in range(1, max_retries + 1):
        try:
            # Get a fresh upload URL for each attempt
            upload_info = await b2_get_upload_url(api_url, auth_token, bucket_id)
            upload_url = upload_info["uploadUrl"]
            upload_auth_token = upload_info["authorizationToken"]

            async def async_file_generator():
                async with aiofiles.open(file_path, "rb") as f:
                    while True:
                        chunk = await f.read(8 * 1024 * 1024)
                        if not chunk:
                            break
                        yield chunk

            async with httpx.AsyncClient(timeout=httpx.Timeout(7200)) as client:
                response = await client.post(
                    upload_url,
                    headers={
                        "Authorization": upload_auth_token,
                        "X-Bz-File-Name": safe_name,
                        "Content-Type": "application/zip",
                        "Content-Length": str(file_size),
                        "X-Bz-Content-Sha1": sha1_hex,
                    },
                    content=async_file_generator()
                )
                response.raise_for_status()
                result = response.json()
                print(f"✅ Uploaded to B2: {result.get('fileName')}")
                return result
        except Exception as e:
            print(f"⚠️  Attempt {attempt}/{max_retries} failed: {e}")
            if attempt == max_retries:
                raise
            await asyncio.sleep(5 * attempt)
            print(f"🔄 Retrying...")


async def main():
    """Main Apify Actor entry point."""
    async with Actor() as actor:
        actor_input = await actor.get_input() or {}

        download_url: str = actor_input.get("downloadUrl", "").strip()
        filename: str = actor_input.get("filename", "").strip()
        b2_key_id: str = actor_input.get("b2KeyId", "").strip()
        b2_app_key: str = actor_input.get("b2ApplicationKey", "").strip()
        b2_bucket_name: str = actor_input.get("b2BucketName", "").strip()
        upload_to_kvs: bool = actor_input.get("uploadToKeyValueStore", False)
        upload_to_dataset: bool = actor_input.get("uploadToDataset", True)
        timeout: int = actor_input.get("timeout", 3600)

        if not download_url:
            print("❌ No downloadUrl provided.")
            await actor.fail()
            return

        upload_to_b2 = all([b2_key_id, b2_app_key, b2_bucket_name])

        if not filename:
            filename = Path(download_url.split("?")[0]).name or "downloaded_file"

        stem = Path(filename).stem
        zip_name = f"{stem}.zip"

        with tempfile.TemporaryDirectory() as tmp:
            raw_path = os.path.join(tmp, filename)
            zip_path = os.path.join(tmp, zip_name)

            # 1. Download
            dl_info = await download_file(download_url, raw_path, timeout)

            # 2. Compress
            zip_size = compress_to_zip(raw_path, zip_path, arcname=filename)

            # 3. Delete raw file to free disk space
            os.remove(raw_path)
            print("🗑️  Raw file deleted to free disk space")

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

            # 4. Optionally upload to Backblaze B2 (streaming from disk)
            if upload_to_b2:
                b2_auth = await b2_authorize(b2_key_id, b2_app_key)
                api_url = b2_auth["apiUrl"]
                auth_token = b2_auth["authorizationToken"]
                account_id = b2_auth["accountId"]

                bucket_id = await b2_find_bucket_id(api_url, auth_token, account_id, b2_bucket_name)

                b2_result = await b2_upload_file(
                    api_url, auth_token, bucket_id,
                    zip_name, zip_path
                )

                result_data["b2_file_id"] = b2_result.get("fileId")
                result_data["b2_file_name"] = b2_result.get("fileName")
                result_data["b2_bucket"] = b2_bucket_name
            else:
                print("⚠️  Skipping B2 upload (no credentials provided)")

            # 5. Optionally upload to Apify KVS (streaming from disk)
            if upload_to_kvs:
                print("📦 Uploading ZIP to Apify Key-Value Store...")
                kvs = await actor.open_key_value_store()
                kvs_key = safe_filename(zip_name)
                async with aiofiles.open(zip_path, "rb") as f:
                    zip_bytes = await f.read()
                await kvs.set_value(kvs_key, zip_bytes, content_type="application/zip")
                result_data["kvs_key"] = kvs_key
                print(f"✅ Uploaded to KVS: {kvs_key}")

            # 7. Push metadata to Dataset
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
