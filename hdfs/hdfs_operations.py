"""
Hadoop Distributed File System (HDFS) Operations Module.
Interacts with Hadoop HDFS via WebHDFS REST API (compatible with Windows / Docker),
with automated local filesystem simulation fallback for standalone academic demonstration.

Academic Big Data Concepts Demonstrated:
- Distributed Block Storage: Files are split into blocks (typically 128MB) and replicated across DataNodes.
- NameNode vs DataNode: NameNode manages namespace & metadata; DataNodes hold raw block bytes.
- Why HDFS + MongoDB:
  * MongoDB stores structured, indexed clinical metadata for rapid transactional queries & search.
  * HDFS stores massive unstructured binary files (42GB of high-res X-rays) and columnar Parquet
    files optimised for batch parallel scans by Apache Spark. Storing 42GB of raw image blobs
    in MongoDB would cause severe memory bloat, high backup overhead, and BSON size constraints.
"""

import sys
import shutil
from pathlib import Path
import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def is_webhdfs_available(timeout=2):
    """
    Check if the Hadoop NameNode WebHDFS service is running and responsive.
    """
    url = f"{config.WEBHDFS_BASE_URL}/?op=LISTSTATUS"
    try:
        response = requests.get(url, timeout=timeout)
        return response.status_code == 200
    except Exception:
        return False

# =========================================================================
# WebHDFS Operations (Docker / Real Cluster)
# =========================================================================

def webhdfs_mkdir(hdfs_path):
    """Create directory on HDFS using WebHDFS MKDIRS."""
    url = f"{config.WEBHDFS_BASE_URL}{hdfs_path}?op=MKDIRS"
    resp = requests.put(url)
    return resp.status_code == 200 and resp.json().get("boolean", False)

def webhdfs_upload(local_file_path, hdfs_target_path):
    """
    Upload a local file to HDFS using WebHDFS 2-step HTTP redirect:
    Step 1: PUT to NameNode with op=CREATE -> Receives 307 Temporary Redirect to DataNode
    Step 2: PUT file binary stream to redirected DataNode URL
    """
    local_path = Path(local_file_path)
    if not local_path.exists():
        raise FileNotFoundError(f"Local file not found: {local_path}")

    url = f"{config.WEBHDFS_BASE_URL}{hdfs_target_path}?op=CREATE&overwrite=true"
    step1 = requests.put(url, allow_redirects=False)
    if step1.status_code in [307, 201]:
        datanode_location = step1.headers.get("Location")
        if datanode_location:
            # Handle docker host mapping if datanode hostname cannot resolve on Windows host
            # Replace container hostname with localhost when connecting to local WebHDFS
            from urllib.parse import urlparse, urlunparse
            parsed = urlparse(datanode_location)
            base_host = urlparse(config.WEBHDFS_BASE_URL).hostname
            if base_host in ("localhost", "127.0.0.1") and parsed.hostname not in ("localhost", "127.0.0.1"):
                netloc = f"{base_host}:{parsed.port}" if parsed.port else base_host
                datanode_location = urlunparse(parsed._replace(netloc=netloc))
            with open(local_path, "rb") as f:
                step2 = requests.put(datanode_location, data=f)
                return step2.status_code == 201
    return False

def webhdfs_list(hdfs_path):
    """List directory contents from HDFS."""
    url = f"{config.WEBHDFS_BASE_URL}{hdfs_path}?op=LISTSTATUS"
    resp = requests.get(url)
    if resp.status_code == 200:
        statuses = resp.json().get("FileStatuses", {}).get("FileStatus", [])
        return statuses
    return []

# =========================================================================
# Local Simulation Operations (Windows / Offline Fallback)
# =========================================================================

def sim_hdfs_mkdir(sim_path):
    """Simulate HDFS directory creation locally."""
    target = config.HDFS_SIMULATION_DIR / sim_path.lstrip("/")
    target.mkdir(parents=True, exist_ok=True)
    return True

def sim_hdfs_upload(local_file_path, sim_target_path):
    """Simulate file upload to HDFS directory locally."""
    local_path = Path(local_file_path)
    dest = config.HDFS_SIMULATION_DIR / sim_target_path.lstrip("/")
    if dest.is_dir() or sim_target_path.endswith("/"):
        dest.mkdir(parents=True, exist_ok=True)
        dest = dest / local_path.name
    else:
        dest.parent.mkdir(parents=True, exist_ok=True)

    if local_path.is_file():
        shutil.copy2(local_path, dest)
    elif local_path.is_dir():
        if dest.exists():
            shutil.rmtree(dest)
        shutil.copytree(local_path, dest)
    return True

def sim_hdfs_list(sim_path):
    """Simulate HDFS file listing."""
    target = config.HDFS_SIMULATION_DIR / sim_path.lstrip("/")
    if not target.exists():
        return []
    items = []
    for p in target.iterdir():
        items.append({
            "pathSuffix": p.name,
            "type": "DIRECTORY" if p.is_dir() else "FILE",
            "length": p.stat().st_size if p.is_file() else 0,
            "blockSize": 134217728,  # 128 MB simulated block size
            "replication": 1
        })
    return items

# =========================================================================
# High-Level Unified HDFS Service
# =========================================================================

def setup_hdfs_directories():
    """Create standard project directory hierarchy in HDFS."""
    dirs = [
        config.HDFS_RAW_IMAGES_DIR,
        config.HDFS_PROCESSED_METADATA_DIR,
        config.HDFS_ANALYTICS_OUTPUT_DIR
    ]
    use_live = is_webhdfs_available()
    print(f"\n[HDFS] Initializing HDFS storage namespaces (Mode: {'Live WebHDFS' if use_live else 'Local Simulated HDFS'})...")

    for d in dirs:
        if use_live:
            success = webhdfs_mkdir(d)
        else:
            success = sim_hdfs_mkdir(d)
        status = "Created" if success else "Failed"
        print(f"  - Directory: {d} -> [{status}]")

def upload_sample_images(image_dir=None):
    """Upload sample X-ray images into HDFS /medray/raw_images/."""
    source_dir = Path(image_dir) if image_dir else config.SAMPLE_IMAGES_DIR
    use_live = is_webhdfs_available()
    print(f"[HDFS] Ingesting raw X-ray images from {source_dir} to {config.HDFS_RAW_IMAGES_DIR}...")

    if not source_dir.exists():
        print(f"  - Warning: Source image directory does not exist: {source_dir}")
        return 0

    count = 0
    for img_file in source_dir.glob("*.png"):
        hdfs_target = f"{config.HDFS_RAW_IMAGES_DIR}/{img_file.name}"
        if use_live:
            webhdfs_upload(img_file, hdfs_target)
        else:
            sim_hdfs_upload(img_file, hdfs_target)
        count += 1

    print(f"  - Successfully staged {count} X-ray images into HDFS.")
    return count

def upload_processed_metadata(parquet_path=None):
    """Upload preprocessed Parquet metadata file into HDFS /medray/processed_metadata/."""
    source_file = Path(parquet_path) if parquet_path else config.CLEANED_METADATA_PARQUET
    use_live = is_webhdfs_available()
    print(f"[HDFS] Uploading preprocessed Parquet metadata ({source_file.name}) to {config.HDFS_PROCESSED_METADATA_DIR}...")

    if not source_file.exists():
        print(f"  - Warning: Cleaned Parquet metadata not found at: {source_file}")
        return False

    hdfs_target = f"{config.HDFS_PROCESSED_METADATA_DIR}/cleaned_metadata.parquet"
    if use_live:
        webhdfs_upload(source_file, hdfs_target)
    else:
        sim_hdfs_upload(source_file, hdfs_target)

    print("  - Metadata Parquet upload complete.")
    return True

def verify_and_list_hdfs():
    """List and display HDFS file storage hierarchy and block metadata."""
    use_live = is_webhdfs_available()
    print("\n" + "="*80)
    print(f"HADOOP HDFS STORAGE REPORT ({'Active WebHDFS Cluster' if use_live else 'Local Simulated HDFS'})")
    print("="*80)

    for d in [config.HDFS_RAW_IMAGES_DIR, config.HDFS_PROCESSED_METADATA_DIR, config.HDFS_ANALYTICS_OUTPUT_DIR]:
        print(f"\nDirectory: {d}")
        if use_live:
            entries = webhdfs_list(d)
        else:
            entries = sim_hdfs_list(d)

        if not entries:
            print("  (Empty)")
        else:
            print(f"  {'Type':<12} {'Size (Bytes)':<15} {'Block Size':<15} {'Replication':<12} {'File Name'}")
            print("  " + "-"*70)
            for item in entries:
                t = item.get("type", "FILE")
                sz = item.get("length", 0)
                bs = item.get("blockSize", 134217728)
                rep = item.get("replication", 1)
                fn = item.get("pathSuffix", "")
                print(f"  {t:<12} {sz:<15} {bs:<15} {rep:<12} {fn}")

    print("="*80 + "\n")

def run_hdfs_pipeline():
    """Run complete HDFS setup, data upload, and file verification."""
    setup_hdfs_directories()
    upload_sample_images()
    upload_processed_metadata()
    verify_and_list_hdfs()

if __name__ == "__main__":
    run_hdfs_pipeline()
