# Distributed File Storage System with Replication

A beginner-friendly Distributed Systems class project with a coordinator,
storage nodes, and a command-line client. Files are stored on local disk,
replicated to two healthy nodes, tracked with JSON-backed metadata, downloaded
from any healthy replica after checksum verification, and deleted through the
coordinator.

## Architecture overview

- **Coordinator:** checks storage-node health, sends each upload to two nodes,
  persists metadata, retrieves a valid replica, and coordinates deletion.
- **Storage nodes:** run as separate services, each with its own node ID and
  local storage directory plus store, retrieve, and delete endpoints.
- **Client:** checks health, lists nodes, uploads, downloads, and deletes files,
  and displays metadata.
- **Configuration:** `config/nodes.json` lists the three local storage nodes.

## Install dependencies

Python 3.11 or newer is required. From the project directory, optionally create
and activate a virtual environment, then install the dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run the coordinator

```bash
uvicorn coordinator.main:app --reload --port 8000
```

## Run the storage nodes

Open three additional terminals in the project directory and run one command in
each terminal:

```bash
NODE_ID=node1 STORAGE_DIR=data/node1 uvicorn storage_node.main:app --reload --port 8001
NODE_ID=node2 STORAGE_DIR=data/node2 uvicorn storage_node.main:app --reload --port 8002
NODE_ID=node3 STORAGE_DIR=data/node3 uvicorn storage_node.main:app --reload --port 8003
```

Each storage directory is created automatically if it does not exist.

## Upload a file

With the coordinator and storage nodes running, create and upload a test file:

```bash
echo "Distributed systems test file" > sample.txt
python client/cli.py upload sample.txt
```

Check the coordinator metadata:

```bash
python client/cli.py metadata
```

Check the configured nodes and their stored replicas:

```bash
python client/cli.py nodes
curl http://localhost:8001/files
curl http://localhost:8002/files
curl http://localhost:8003/files
```

## Download a file

Download the uploaded file into `downloads/sample.txt`:

```bash
python client/cli.py download sample.txt
```

Choose a custom output path:

```bash
python client/cli.py download sample.txt --output downloaded_sample.txt
```

The client prints the saved path, verified SHA-256 checksum, and the storage
node that supplied the file.

## Replica fallback demo

1. Upload `sample.txt` while all three storage nodes are running.
2. Check the upload response or metadata to see which two nodes contain it.
3. Stop one of those node processes with `Control+C`.
4. Download the file again:

```bash
python client/cli.py download sample.txt
```

The coordinator skips the unavailable node and retrieves the file from the
other replica. It verifies the downloaded bytes against the stored SHA-256
checksum before returning them to the client.

## Delete a file

Delete a file and all reachable replicas:

```bash
python client/cli.py delete sample.txt
```

Verify that its metadata and stored replicas are gone:

```bash
python client/cli.py metadata
curl http://localhost:8001/files
curl http://localhost:8002/files
curl http://localhost:8003/files
```

If a replica node is unavailable, the response uses `partially_deleted` and
lists that node in `failed_nodes`. The coordinator still removes the metadata
record because it no longer tracks the file.

## Metadata persistence

Coordinator metadata is stored in `data/metadata.json`. The coordinator loads
this file when it starts, so it remembers uploaded files after a restart.
Uploads and deletes update the JSON file automatically.

Other client examples:

```bash
python client/cli.py health
python client/cli.py --coordinator-url http://localhost:9000 health
```

Run the automated tests with:

```bash
python -m pytest
```

Tests also run automatically on every push and pull request through GitHub
Actions.

## Future steps

- Add more advanced node and network failure handling
