"""
Data Ingestion to Azure Cosmos DB (Gremlin API)

This module handles ingesting graph vertices and edges into Azure Cosmos DB using Gremlin.
It reads JSONL files produced by map_graph.py and submits them to Cosmos DB.

Usage:
    python ingest_cosmos_gremlin.py --graph ./graph --batch-size 100
"""

import json
import os
import argparse
import logging
from pathlib import Path
from typing import List, Dict, Any
from dotenv import load_dotenv
from gremlin_python.gremlin_lang import statics
from gremlin_python.driver.driver_remote_connection import DriverRemoteConnection
from gremlin_python.driver.protocol import GremlinServerError
from gremlin_python.process.anonymous_traversal import traversal

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()


class CosmosGremlinIngester:
    """Handles ingestion of graph data into Azure Cosmos DB (Gremlin API)."""
    
    def __init__(self, cosmos_host: str, cosmos_port: int, cosmos_key: str, 
                 database: str, graph: str):
        """
        Initialize Cosmos DB Gremlin connection.
        
        Args:
            cosmos_host: Cosmos DB endpoint hostname
            cosmos_port: Gremlin port (typically 443)
            cosmos_key: Primary key for authentication
            database: Database name
            graph: Graph name
        """
        self.cosmos_host = cosmos_host
        self.cosmos_port = cosmos_port
        self.cosmos_key = cosmos_key
        self.database = database
        self.graph = graph
        self.client = None
        self.g = None
        
    def connect(self) -> None:
        """Establish connection to Cosmos DB Gremlin endpoint."""
        try:
            endpoint = f"wss://{self.cosmos_host}:{self.cosmos_port}"
            gremlin_user = f"/dbs/{self.database}/colls/{self.graph}"
            
            logger.info(f"Connecting to Cosmos DB: {endpoint}")
            
            # Create remote connection
            remote_conn = DriverRemoteConnection(
                endpoint,
                "g",
                username=gremlin_user,
                password=self.cosmos_key,
                message_serializer=statics.MessageSerializerV3d0()
            )
            
            self.g = traversal().withRemote(remote_conn)
            self.client = remote_conn
            
            logger.info("Successfully connected to Cosmos DB Gremlin API")
        except Exception as e:
            logger.error(f"Failed to connect to Cosmos DB: {str(e)}")
            raise
    
    def disconnect(self) -> None:
        """Close connection to Cosmos DB."""
        if self.client:
            try:
                self.client.close()
                logger.info("Disconnected from Cosmos DB")
            except Exception as e:
                logger.warning(f"Error closing connection: {str(e)}")
    
    def add_vertex(self, vertex_data: Dict[str, Any]) -> None:
        """
        Add a vertex to the graph.
        
        Args:
            vertex_data: Dictionary with vertex properties. Must include 'id' and 'label'.
        """
        try:
            vertex_id = vertex_data.get('id')
            vertex_label = vertex_data.get('label')
            
            if not vertex_id or not vertex_label:
                logger.warning(f"Skipping invalid vertex: missing id or label")
                return
            
            # Build add vertex query
            query = self.g.addV(vertex_label).property('id', vertex_id)
            
            # Add all other properties
            for key, value in vertex_data.items():
                if key not in ['id', 'label']:
                    query = query.property(key, value)
            
            result = query.next()
            logger.debug(f"Added vertex: {vertex_label}({vertex_id})")
            return result
            
        except GremlinServerError as e:
            if "already exists" in str(e).lower():
                logger.warning(f"Vertex {vertex_id} already exists, skipping")
            else:
                logger.error(f"Gremlin error adding vertex: {str(e)}")
                raise
        except Exception as e:
            logger.error(f"Error adding vertex {vertex_data.get('id')}: {str(e)}")
            raise
    
    def add_edge(self, edge_data: Dict[str, Any]) -> None:
        """
        Add an edge between two vertices.
        
        Args:
            edge_data: Dictionary with edge properties. Must include 'source', 'target', 'label'.
        """
        try:
            source_id = edge_data.get('source')
            target_id = edge_data.get('target')
            edge_label = edge_data.get('label')
            
            if not source_id or not target_id or not edge_label:
                logger.warning(f"Skipping invalid edge: missing source, target, or label")
                return
            
            # Find source and target vertices, then add edge
            query = (self.g.V(source_id)
                     .addE(edge_label)
                     .to(self.g.V(target_id)))
            
            # Add edge properties
            for key, value in edge_data.items():
                if key not in ['source', 'target', 'label']:
                    query = query.property(key, value)
            
            result = query.next()
            logger.debug(f"Added edge: {source_id} -[{edge_label}]-> {target_id}")
            return result
            
        except GremlinServerError as e:
            if "does not exist" in str(e).lower():
                logger.warning(f"Source or target vertex not found for edge {edge_data}")
            else:
                logger.error(f"Gremlin error adding edge: {str(e)}")
                raise
        except Exception as e:
            logger.error(f"Error adding edge {edge_data}: {str(e)}")
            raise
    
    def ingest_from_file(self, file_path: str, batch_size: int = 100) -> Dict[str, int]:
        """
        Ingest vertices or edges from a JSONL file.
        
        Args:
            file_path: Path to JSONL file
            batch_size: Number of items to batch before committing (for performance)
        
        Returns:
            Dictionary with counts of ingested items
        """
        stats = {"vertices": 0, "edges": 0, "errors": 0}
        
        if not os.path.exists(file_path):
            logger.error(f"File not found: {file_path}")
            return stats
        
        try:
            with open(file_path, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    if not line.strip():
                        continue
                    
                    try:
                        item = json.loads(line)
                        
                        # Determine if vertex or edge
                        if 'source' in item and 'target' in item:
                            self.add_edge(item)
                            stats["edges"] += 1
                        elif 'label' in item:
                            self.add_vertex(item)
                            stats["vertices"] += 1
                        
                    except json.JSONDecodeError as e:
                        logger.error(f"JSON error at line {line_num}: {str(e)}")
                        stats["errors"] += 1
                    except Exception as e:
                        logger.error(f"Processing error at line {line_num}: {str(e)}")
                        stats["errors"] += 1
                
            logger.info(f"Ingestion from {file_path}: {stats}")
            return stats
            
        except Exception as e:
            logger.error(f"Failed to ingest from file {file_path}: {str(e)}")
            raise
    
    def ingest_from_directory(self, directory: str, batch_size: int = 100) -> Dict[str, int]:
        """
        Ingest all JSONL files from a directory.
        
        Args:
            directory: Path to directory containing JSONL files
            batch_size: Number of items to batch before committing
        
        Returns:
            Aggregated statistics
        """
        total_stats = {"vertices": 0, "edges": 0, "errors": 0}
        
        directory_path = Path(directory)
        if not directory_path.exists():
            logger.error(f"Directory not found: {directory}")
            return total_stats
        
        # Process vertices first, then edges
        jsonl_files = sorted(directory_path.glob("*.jsonl"))
        
        logger.info(f"Found {len(jsonl_files)} JSONL files in {directory}")
        
        for file_path in jsonl_files:
            logger.info(f"Processing {file_path.name}...")
            stats = self.ingest_from_file(str(file_path), batch_size)
            
            for key in total_stats:
                total_stats[key] += stats[key]
        
        return total_stats
    
    def verify_ingestion(self) -> Dict[str, Any]:
        """
        Verify that data was successfully ingested.
        
        Returns:
            Dictionary with graph statistics
        """
        try:
            vertex_count = self.g.V().count().next()
            edge_count = self.g.E().count().next()
            
            stats = {
                "total_vertices": vertex_count,
                "total_edges": edge_count
            }
            
            logger.info(f"Verification: {stats}")
            return stats
            
        except Exception as e:
            logger.error(f"Error verifying ingestion: {str(e)}")
            return {}


def main():
    """Main entry point for the ingestion script."""
    parser = argparse.ArgumentParser(
        description='Ingest graph data into Azure Cosmos DB (Gremlin API)'
    )
    parser.add_argument(
        '--graph',
        type=str,
        default='./graph',
        help='Directory containing graph JSONL files (default: ./graph)'
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=100,
        help='Batch size for ingestion (default: 100)'
    )
    parser.add_argument(
        '--verify',
        action='store_true',
        help='Verify ingestion after completion'
    )
    
    args = parser.parse_args()
    
    # Get configuration from environment
    cosmos_account = os.getenv('COSMOS_ACCOUNT_NAME', 'cosmos')
    cosmos_database = os.getenv('COSMOS_DATABASE', 'graphdb')
    cosmos_graph = os.getenv('COSMOS_GRAPH', 'graph')
    cosmos_key = os.getenv('COSMOS_PRIMARY_KEY')
    
    if not cosmos_key:
        logger.error("COSMOS_PRIMARY_KEY environment variable not set")
        return 1
    
    # Parse Cosmos hostname from account name
    cosmos_host = f"{cosmos_account}.gremlin.cosmos.azure.com"
    cosmos_port = 443
    
    try:
        # Initialize ingester
        ingester = CosmosGremlinIngester(
            cosmos_host=cosmos_host,
            cosmos_port=cosmos_port,
            cosmos_key=cosmos_key,
            database=cosmos_database,
            graph=cosmos_graph
        )
        
        # Connect
        ingester.connect()
        
        # Ingest data
        logger.info(f"Ingesting graph data from: {args.graph}")
        stats = ingester.ingest_from_directory(args.graph, batch_size=args.batch_size)
        
        logger.info(f"Ingestion complete: {stats}")
        
        # Verify if requested
        if args.verify:
            verification = ingester.verify_ingestion()
        
        return 0
        
    except Exception as e:
        logger.error(f"Ingestion failed: {str(e)}")
        return 1
    finally:
        if ingester:
            ingester.disconnect()


if __name__ == '__main__':
    exit(main())
