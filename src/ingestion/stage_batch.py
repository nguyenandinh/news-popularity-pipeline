"""Stage a generated batch locally or through S3 Bronze."""
import argparse
from pathlib import Path
from datetime import datetime
from upload_to_s3 import create_s3_client, upload_batch
from download_s3 import download_batch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--mode", choices=["local", "s3"], default="local")
    args = parser.parse_args()
    if len(args.batch_id) != 8 or not args.batch_id.isdigit():
        parser.error("batch-id must be YYYYMMDD")
    datetime.strptime(args.batch_id, "%Y%m%d")
    path = Path("data/generated") / f"batch_{args.batch_id}.csv"
    if not path.is_file():
        raise FileNotFoundError(path)
    if args.mode == "s3":
        upload_batch(create_s3_client(), path, args.batch_id)
        download_batch(args.batch_id)
    print(f"Staged {path}")


if __name__ == "__main__":
    main()
