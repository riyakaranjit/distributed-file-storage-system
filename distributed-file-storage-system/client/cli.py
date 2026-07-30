import argparse
import json
from pathlib import Path
from urllib.parse import quote

import requests


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Client for the distributed file storage system."
    )
    parser.add_argument(
        "--coordinator-url",
        default="http://localhost:8000",
        help="Coordinator base URL (default: http://localhost:8000)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("health", help="Check coordinator health")
    subparsers.add_parser("nodes", help="List configured storage nodes")
    subparsers.add_parser("metadata", help="Show file metadata")
    upload_parser = subparsers.add_parser("upload", help="Upload and replicate a file")
    upload_parser.add_argument("file_path", type=Path, help="Path to the file to upload")
    download_parser = subparsers.add_parser(
        "download",
        help="Download a file by its original filename",
    )
    download_parser.add_argument("filename", help="Original filename to download")
    download_parser.add_argument(
        "--output",
        type=Path,
        help="Optional output path (default: downloads/<filename>)",
    )
    delete_parser = subparsers.add_parser(
        "delete",
        help="Delete a file and its tracked replicas",
    )
    delete_parser.add_argument("filename", help="Original filename to delete")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    url = f"{args.coordinator_url.rstrip('/')}/{args.command}"

    try:
        if args.command == "upload":
            if not args.file_path.is_file():
                raise SystemExit(f"File not found: {args.file_path}")
            with args.file_path.open("rb") as upload_file:
                response = requests.post(
                    url,
                    files={"file": (args.file_path.name, upload_file)},
                    timeout=30,
                )
        elif args.command == "download":
            encoded_filename = quote(args.filename, safe="")
            response = requests.get(f"{url}/{encoded_filename}", timeout=30)
        elif args.command == "delete":
            encoded_filename = quote(args.filename, safe="")
            response = requests.delete(f"{url}/{encoded_filename}", timeout=30)
        else:
            response = requests.get(url, timeout=5)
        response.raise_for_status()
    except requests.RequestException as error:
        message = f"Coordinator request failed: {error}"
        if error.response is not None:
            try:
                message = error.response.json().get("detail", message)
            except ValueError:
                pass
        raise SystemExit(message) from error

    if args.command == "download":
        output_path = args.output or Path("downloads") / Path(args.filename).name
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_bytes(response.content)

        print(f"Downloaded: {args.filename}")
        print(f"Saved to: {output_path}")
        if response.headers.get("X-Checksum-SHA256"):
            print(f"Checksum: {response.headers['X-Checksum-SHA256']}")
        if response.headers.get("X-Replica-Node"):
            print(f"Replica node: {response.headers['X-Replica-Node']}")
    else:
        print(json.dumps(response.json(), indent=2))


if __name__ == "__main__":
    main()
