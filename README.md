# Azure Graph Ingest (Oil & Gas Documents)

This repository provides an Azure-only pipeline to extract metadata from oil & gas documents and ingest it into Azure Cosmos DB (Gremlin API).

Overview:
- Upload documents to Azure Blob Storage.
- Use Azure Form Recognizer to extract text/fields/tables.
- Map extracted metadata to a graph schema (Well, Operator, Location, Equipment, Event, Formation).
- Ingest vertices and edges into Azure Cosmos DB (Gremlin API) via an Azure Function or Python client.

Quick steps:
1. Deploy Azure resources (see `deploy_azure.sh`).
2. Populate `.env` with secrets.
3. Install Python deps: `pip install -r requirements.txt`.
4. Upload documents: `python upload_blob.py --container docs --path ./samples`.
5. Run extraction: `python process_with_formrecognizer.py --container docs --outdir ./output`.
6. Transform to graph JSON: `python map_graph.py --input ./output --outgraph ./graph`.
7. Ingest to Cosmos Gremlin: `python ingest_cosmos_gremlin.py --graph ./graph`.

Notes:
- This repo assumes Azure CLI is installed and you have permission to create resources.
- Secrets should be stored in Azure Key Vault for production.

Files:
- `deploy_azure.sh` : Azure CLI provisioning script.
- `upload_blob.py` : Upload local files to Blob Storage.
- `process_with_formrecognizer.py` : Call Form Recognizer to analyze documents and save JSON results.
- `map_graph.py` : Map Form Recognizer output to vertices/edges JSONL.
- `ingest_cosmos_gremlin.py` : Ingest vertices/edges into Cosmos DB via Gremlin.
- `validate_graph.py` : Validate graph data before ingestion to Cosmos DB.
- `graph_utils.py` : Graph utilities for validation, reading, and statistics.
- `INGESTION_GUIDE.md` : Comprehensive guide for data ingestion (Step C).
- `.env.template` : Environment variable template.

## Step C: Data Ingestion Guide

For detailed information about ingesting data into Cosmos DB, see [INGESTION_GUIDE.md](INGESTION_GUIDE.md).

**Quick Start:**
```bash
# 1. Validate graph data
python validate_graph.py --graph ./graph

# 2. Ingest to Cosmos DB
python ingest_cosmos_gremlin.py --graph ./graph --verify

# 3. Query in Azure Portal Data Explorer
```

