import logging
import os
import sys

import perseus_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

FILE_PATHS = ["assets/suppliers.txt", "assets/products.txt"]
USECASE = (
    "Track the suppliers, contracts, certifications and products of a retail "
    "company's coffee category."
)
LANGUAGES = ["en"]
OUTPUT_PATH = "output/ontology.ttl"


def main() -> None:
    logger.info(f"Generating an ontology from {len(FILE_PATHS)} file(s)...")
    ontology = perseus_client.generate_ontology(
        file_paths=FILE_PATHS,
        usecase=USECASE,
        languages=LANGUAGES,
        ontology_name="coffee-suppliers",
    )
    logger.info(f"Ontology generated: {ontology.name} (id: {ontology.id}, job: {ontology.job_id})")

    ontology.save_ttl(OUTPUT_PATH)
    logger.info(f"Ontology saved to {OUTPUT_PATH} ({len(ontology.ttl_content)} characters)")

    if "--build-graph" in sys.argv:
        logger.info("Building a graph with the generated ontology...")
        graphs = perseus_client.build_graph(
            file_paths=FILE_PATHS,
            ontology_path=OUTPUT_PATH,
        )
        for path, graph in zip(FILE_PATHS, graphs):
            graph.save_ttl(f"output/{os.path.splitext(os.path.basename(path))[0]}.graph.ttl")
            logger.info(
                f"{path}: {len(graph.entities)} entities, {len(graph.relations)} relations"
            )


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error(f"Ontology generation failed: {e}")
        sys.exit(1)
