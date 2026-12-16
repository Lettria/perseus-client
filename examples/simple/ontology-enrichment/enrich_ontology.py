import logging
import sys

import perseus_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_ONTOLOGY_PATH = "assets/base_ontology.ttl"
SOURCE_ONTOLOGY_PATH = "assets/source_ontology.ttl"
OUTPUT_PATH = "output/enriched_ontology.ttl"


def upload(path: str) -> str:
    ontology = perseus_client.upload_ontology(path)
    return perseus_client.wait_for_ontology_upload(ontology.id).id


def main() -> None:
    logger.info("Uploading the base and source ontologies...")
    base_id = upload(BASE_ONTOLOGY_PATH)
    source_id = upload(SOURCE_ONTOLOGY_PATH)

    logger.info("Enriching the base ontology with the source ontology...")
    enriched = perseus_client.enrich_ontology(
        ontology_id=base_id,
        source_ontology_id=source_id,
        ontology_name="retail-enriched",
        commit_message="Enriched with supplier compliance concepts",
    )
    logger.info(f"Ontology enriched: {enriched.name} (id: {enriched.id}, job: {enriched.job_id})")

    enriched.save_ttl(OUTPUT_PATH)
    logger.info(f"Enriched ontology saved to {OUTPUT_PATH} ({len(enriched.ttl_content)} characters)")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error(f"Ontology enrichment failed: {e}")
        sys.exit(1)
