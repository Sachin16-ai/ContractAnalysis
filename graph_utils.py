"""
Graph utilities for Azure Cosmos DB ingestion.

This module provides helper functions for working with graph data in the ingest pipeline.
"""

import json
from typing import Dict, List, Any, Set, Tuple
from pathlib import Path
import logging

logger = logging.getLogger(__name__)


class GraphValidator:
    """Validates graph vertices and edges for Cosmos DB ingestion."""
    
    REQUIRED_VERTEX_FIELDS = {'id', 'label'}
    REQUIRED_EDGE_FIELDS = {'source', 'target', 'label'}
    
    @staticmethod
    def validate_vertex(vertex: Dict[str, Any]) -> Tuple[bool, str]:
        """
        Validate a vertex object.
        
        Args:
            vertex: Vertex dictionary
        
        Returns:
            Tuple of (is_valid, error_message)
        """
        missing = GraphValidator.REQUIRED_VERTEX_FIELDS - set(vertex.keys())
        if missing:
            return False, f"Vertex missing required fields: {missing}"
        
        if not isinstance(vertex['id'], str) or not vertex['id'].strip():
            return False, "Vertex id must be a non-empty string"
        
        if not isinstance(vertex['label'], str) or not vertex['label'].strip():
            return False, "Vertex label must be a non-empty string"
        
        return True, ""
    
    @staticmethod
    def validate_edge(edge: Dict[str, Any]) -> Tuple[bool, str]:
        """
        Validate an edge object.
        
        Args:
            edge: Edge dictionary
        
        Returns:
            Tuple of (is_valid, error_message)
        """
        missing = GraphValidator.REQUIRED_EDGE_FIELDS - set(edge.keys())
        if missing:
            return False, f"Edge missing required fields: {missing}"
        
        if not isinstance(edge['source'], str) or not edge['source'].strip():
            return False, "Edge source must be a non-empty string"
        
        if not isinstance(edge['target'], str) or not edge['target'].strip():
            return False, "Edge target must be a non-empty string"
        
        if not isinstance(edge['label'], str) or not edge['label'].strip():
            return False, "Edge label must be a non-empty string"
        
        return True, ""


class GraphReader:
    """Reads and parses graph files."""
    
    @staticmethod
    def read_jsonl(file_path: str) -> List[Dict[str, Any]]:
        """
        Read JSONL file and return list of objects.
        
        Args:
            file_path: Path to JSONL file
        
        Returns:
            List of parsed objects
        """
        items = []
        try:
            with open(file_path, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    if not line.strip():
                        continue
                    try:
                        items.append(json.loads(line))
                    except json.JSONDecodeError as e:
                        logger.warning(f"JSON decode error at {file_path}:{line_num}: {e}")
            return items
        except Exception as e:
            logger.error(f"Failed to read {file_path}: {e}")
            return []
    
    @staticmethod
    def read_directory(directory: str) -> Tuple[List[Dict], List[Dict]]:
        """
        Read all JSONL files from a directory and separate vertices from edges.
        
        Args:
            directory: Path to directory
        
        Returns:
            Tuple of (vertices_list, edges_list)
        """
        vertices = []
        edges = []
        
        directory_path = Path(directory)
        if not directory_path.exists():
            logger.error(f"Directory not found: {directory}")
            return vertices, edges
        
        for file_path in sorted(directory_path.glob("*.jsonl")):
            items = GraphReader.read_jsonl(str(file_path))
            
            for item in items:
                if 'source' in item and 'target' in item:
                    edges.append(item)
                elif 'label' in item:
                    vertices.append(item)
        
        logger.info(f"Read {len(vertices)} vertices and {len(edges)} edges from {directory}")
        return vertices, edges


class GraphStatistics:
    """Computes statistics about graph data."""
    
    @staticmethod
    def compute_stats(vertices: List[Dict], edges: List[Dict]) -> Dict[str, Any]:
        """
        Compute statistics about graph structure.
        
        Args:
            vertices: List of vertex objects
            edges: List of edge objects
        
        Returns:
            Dictionary with statistics
        """
        vertex_by_label = {}
        vertex_ids = set()
        
        for v in vertices:
            label = v.get('label')
            vertex_ids.add(v.get('id'))
            
            if label not in vertex_by_label:
                vertex_by_label[label] = 0
            vertex_by_label[label] += 1
        
        edge_by_label = {}
        missing_vertices = set()
        
        for e in edges:
            label = e.get('label')
            source = e.get('source')
            target = e.get('target')
            
            if label not in edge_by_label:
                edge_by_label[label] = 0
            edge_by_label[label] += 1
            
            if source not in vertex_ids:
                missing_vertices.add(source)
            if target not in vertex_ids:
                missing_vertices.add(target)
        
        return {
            "total_vertices": len(vertices),
            "total_edges": len(edges),
            "vertices_by_label": vertex_by_label,
            "edges_by_label": edge_by_label,
            "missing_vertices": list(missing_vertices) if missing_vertices else None
        }
    
    @staticmethod
    def print_stats(stats: Dict[str, Any]) -> None:
        """Pretty print graph statistics."""
        print("\n=== Graph Statistics ===")
        print(f"Total Vertices: {stats['total_vertices']}")
        print(f"Total Edges: {stats['total_edges']}")
        print("\nVertices by Label:")
        for label, count in stats['vertices_by_label'].items():
            print(f"  {label}: {count}")
        print("\nEdges by Label:")
        for label, count in stats['edges_by_label'].items():
            print(f"  {label}: {count}")
        
        if stats['missing_vertices']:
            print(f"\n⚠️  Missing Vertices ({len(stats['missing_vertices'])}):")
            for v_id in stats['missing_vertices'][:10]:
                print(f"  - {v_id}")
            if len(stats['missing_vertices']) > 10:
                print(f"  ... and {len(stats['missing_vertices']) - 10} more")
        else:
            print("\n✓ All edge vertices exist")


class GraphTransformer:
    """Transforms graph data for ingestion."""
    
    @staticmethod
    def sanitize_property(value: Any) -> Any:
        """
        Sanitize property values for Cosmos DB.
        
        Args:
            value: Property value
        
        Returns:
            Sanitized value
        """
        if isinstance(value, str):
            return value.strip()
        elif isinstance(value, (int, float, bool)):
            return value
        elif isinstance(value, list):
            return [GraphTransformer.sanitize_property(v) for v in value]
        elif isinstance(value, dict):
            return {k: GraphTransformer.sanitize_property(v) for k, v in value.items()}
        else:
            return str(value)
    
    @staticmethod
    def add_timestamp(item: Dict[str, Any]) -> Dict[str, Any]:
        """
        Add ingestion timestamp to item.
        
        Args:
            item: Graph item
        
        Returns:
            Item with timestamp
        """
        import datetime
        item['ingestion_time'] = datetime.datetime.utcnow().isoformat()
        return item
