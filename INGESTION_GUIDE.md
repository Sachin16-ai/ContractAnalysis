# Step C: Data Ingestion to Azure Cosmos DB (Graph DB)

This guide covers the ingestion of graph data (vertices and edges) into Azure Cosmos DB using the Gremlin API.

## Overview

The data ingestion process takes the output from `map_graph.py` (graph JSONL files) and ingests them into Azure Cosmos DB via the Gremlin API.

### Architecture

```
Graph JSONL Files → Validation → Cosmos DB Gremlin API → Azure Cosmos DB
  (vertices.jsonl)                                       (Graph Container)
  (edges.jsonl)
```

## Prerequisites

1. **Azure Cosmos DB Account** with Gremlin API enabled
2. **Environment Configuration** (`.env` file with Cosmos credentials)
3. **Python 3.8+** and dependencies installed
4. **Graph data files** from Step B (map_graph.py output)

## Setup

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure Environment

Update your `.env` file with Cosmos DB credentials:

```bash
cp .env.template .env
```

Edit `.env` with your values:

```dotenv
COSMOS_ACCOUNT_NAME=your-cosmos-account
COSMOS_DATABASE=your-database-name
COSMOS_GRAPH=your-graph-name
COSMOS_PRIMARY_KEY=your-primary-key
```

### 3. Prepare Graph Data

Ensure your graph data is in JSONL format in the `./graph` directory:

```
graph/
  ├── vertices.jsonl
  ├── edges.jsonl
  └── additional_data.jsonl
```

### File Formats

#### Vertices (JSONL)
Each line is a JSON object with required and optional fields:

```json
{
  "id": "well_001",
  "label": "Well",
  "name": "Deepwater Production Well",
  "status": "active",
  "water_depth_m": 1500,
  "api_number": "16-001-00001"
}
```

**Required fields:**
- `id` (string): Unique vertex identifier
- `label` (string): Vertex type (Well, Operator, Location, Equipment, Formation, Event)

**Optional fields:**
- Any additional properties (strings, numbers, booleans)

#### Edges (JSONL)
Each line is a JSON object representing a relationship:

```json
{
  "source": "well_001",
  "target": "operator_001",
  "label": "operated_by",
  "start_date": "2020-01-01"
}
```

**Required fields:**
- `source` (string): Source vertex ID
- `target` (string): Target vertex ID
- `label` (string): Relationship type (operated_by, located_in, equipped_with, etc.)

**Optional fields:**
- Any additional properties (strings, numbers, booleans)

## Usage

### Option 1: Validate Before Ingesting (Recommended)

First, validate your graph data to catch errors:

```bash
python validate_graph.py --graph ./graph
```

This will:
- ✓ Validate all vertices and edges
- ✓ Check for missing vertices referenced in edges
- ✓ Show graph statistics
- ✗ Report errors preventing ingestion

### Option 2: Ingest Data

Once validation passes, ingest the data:

```bash
python ingest_cosmos_gremlin.py --graph ./graph
```

**Optional parameters:**
- `--batch-size 100` : Batch size for ingestion (default: 100)
- `--verify` : Verify ingestion after completion

### Full Workflow

```bash
# 1. Map Form Recognizer output to graph format
python map_graph.py --input ./output --outgraph ./graph

# 2. Validate graph data
python validate_graph.py --graph ./graph--stats

# 3. Ingest to Cosmos DB
python ingest_cosmos_gremlin.py --graph ./graph --verify

# 4. Check Cosmos DB in Azure Portal
# Navigate to: Azure Cosmos DB → Data Explorer → Collections
```

## Cosmos Database Design

### Vertex Labels (Entity Types)

| Label | Description | Example Properties |
|-------|-------------|-------------------|
| Well | Oil/gas well | name, status, water_depth_m, api_number |
| Operator | Company operating wells | name, country, headquarters |
| Location | Geographic location | name, region, coordinates |
| Equipment | Installed equipment | type, model, serial, installation_date |
| Formation | Geological formation | name, age, depth_m, thickness_m |
| Event | Operational event | type, date, duration_days, status |

### Edge Labels (Relationships)

| Label | Source | Target | Meaning |
|-------|--------|--------|---------|
| operated_by | Well | Operator | Well is operated by company |
| located_in | Well | Location | Well is located in region |
| drilled_through | Well | Formation | Well penetrated formation |
| equipped_with | Well | Equipment | Equipment installed in well |
| subject_of | Well | Event | Well underwent event |
| operates_in | Operator | Location | Operator active in region |

## Gremlin Queries (Examples)

After ingestion, you can query your graph using Gremlin:

### Find all wells
```gremlin
g.V().hasLabel('Well')
```

### Find wells by operator
```gremlin
g.V('operator_001').out('operated_by')
```

### Find all equipment in a well
```gremlin
g.V('well_001').out('equipped_with')
```

### Get well details with relationships
```gremlin
g.V('well_001').project(
  'well', 'operator', 'location', 'equipment'
).by(
  values('name', 'status')
).by(
  out('operated_by').values('name')
).by(
  out('located_in').values('name')
).by(
  out('equipped_with').values('type', 'model')
)
```

### Count vertices and edges
```gremlin
g.V().count()  // Total vertices
g.E().count()  // Total edges
```

## Error Handling & Troubleshooting

### Connection Errors

**Error:** `Connection refused`
- Check Cosmos DB account name in `.env`
- Verify Gremlin endpoint is enabled in Cosmos DB
- Check firewall rules allow your IP

### Authentication Errors

**Error:** `Unauthorized` or `401`
- Verify `COSMOS_PRIMARY_KEY` is correct
- Ensure database and graph names match
- Check credentials are not expired

### Vertex/Edge Validation Errors

**Error:** `Vertex missing required fields`
- Ensure all vertices have `id` and `label`
- Check JSONL format (one JSON object per line)
- Use `validate_graph.py` before ingesting

### Missing Vertex References

**Error:** `Source or target vertex not found`
- Run validation to identify missing vertices
- Ensure vertices are ingested before edges
- Check vertex IDs match exactly (case-sensitive)

## Performance Considerations

1. **Batch Processing**: Default batch size is 100. Adjust based on object size:
   - Large objects: smaller batch size (10-50)
   - Small objects: larger batch size (200-500)

2. **Network**: Gremlin API calls are over HTTPS. Bulk ingestion may take time:
   - 1,000 vertices typically: ~1-2 seconds
   - 10,000 vertices typically: ~10-20 seconds

3. **Partition Key**: Default is `well_id`. Ensure it's included in vertex properties for optimal distribution.

## Monitoring & Verification

### Check Ingestion Status

```bash
# During ingestion
# Watch the console output for progress

# After ingestion
python ingest_cosmos_gremlin.py --graph ./graph --verify
```

### Azure Portal

1. Go to **Azure Cosmos DB** → Your Account
2. Select **Data Explorer**
3. Expand your **Database** → **Graph**
4. View vertices and edges in real-time
5. Run Gremlin queries in the **Graph Tools** section

### Logs

Check logs in:
- Console output (INFO level)
- Can be configured in `ingest_cosmos_gremlin.py` logger

## Next Steps

1. Set up automated ingestion via **Azure Functions** or **Azure Data Factory**
2. Implement change tracking for incremental updates
3. Set up **retention policies** for historical data
4. Configure **backup and recovery** procedures
5. Optimize **Gremlin queries** for reporting

## Support

For issues with:
- **Azure Cosmos DB**: https://docs.microsoft.com/en-us/azure/cosmos-db/
- **Gremlin API**: https://tinkerpop.apache.org/docs/current/reference/
- **Python Driver**: https://github.com/apache/tinkerpop/tree/master/gremlin-python
