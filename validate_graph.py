"""
Pre-ingestion validation and statistics for graph data.

This script validates graph data before ingestion to Cosmos DB and provides statistics.

Usage:
    python validate_graph.py --graph ./graph
    python validate_graph.py --graph ./graph --fix
"""

import argparse
import logging
import sys
from pathlib import Path
from graph_utils import GraphValidator, GraphReader, GraphStatistics

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def validate_graph_data(vertices, edges):
    """
    Validate graph vertices and edges.
    
    Args:
        vertices: List of vertex objects
        edges: List of edge objects
    
    Returns:
        Tuple of (is_valid, error_count, warning_count)
    """
    error_count = 0
    warning_count = 0
    
    logger.info(f"Validating {len(vertices)} vertices and {len(edges)} edges...")
    
    # Validate vertices
    vertex_ids = set()
    for i, vertex in enumerate(vertices):
        is_valid, error_msg = GraphValidator.validate_vertex(vertex)
        if not is_valid:
            logger.error(f"Vertex {i}: {error_msg}")
            error_count += 1
        else:
            vertex_ids.add(vertex['id'])
    
    # Validate edges
    for i, edge in enumerate(edges):
        is_valid, error_msg = GraphValidator.validate_edge(edge)
        if not is_valid:
            logger.error(f"Edge {i}: {error_msg}")
            error_count += 1
        else:
            # Check if source and target vertices exist
            if edge['source'] not in vertex_ids:
                logger.warning(f"Edge {i}: Source vertex '{edge['source']}' not found")
                warning_count += 1
            
            if edge['target'] not in vertex_ids:
                logger.warning(f"Edge {i}: Target vertex '{edge['target']}' not found")
                warning_count += 1
    
    is_valid = error_count == 0
    
    if is_valid:
        logger.info("✓ All validations passed")
    else:
        logger.error(f"✗ Validation failed with {error_count} errors and {warning_count} warnings")
    
    return is_valid, error_count, warning_count


def main():
    """Main entry point for validation script."""
    parser = argparse.ArgumentParser(
        description='Validate graph data before ingestion to Cosmos DB'
    )
    parser.add_argument(
        '--graph',
        type=str,
        default='./graph',
        help='Directory containing graph JSONL files (default: ./graph)'
    )
    parser.add_argument(
        '--stats',
        action='store_true',
        default=True,
        help='Show graph statistics'
    )
    
    args = parser.parse_args()
    
    # Read graph data
    logger.info(f"Reading graph data from: {args.graph}")
    vertices, edges = GraphReader.read_directory(args.graph)
    
    if not vertices:
        logger.warning("No vertices found in directory")
        return 1
    
    # Validate
    is_valid, errors, warnings = validate_graph_data(vertices, edges)
    
    # Show statistics
    if args.stats:
        stats = GraphStatistics.compute_stats(vertices, edges)
        GraphStatistics.print_stats(stats)
    
    # Return appropriate exit code
    if not is_valid:
        logger.error("Validation failed - fix errors before ingestion")
        return 1
    
    logger.info("Ready for ingestion!")
    return 0


if __name__ == '__main__':
    sys.exit(main())
