# Ontology Enrichment

This example shows how to enrich an ontology with the content of another one with the Perseus Client:

1.  **Uploading the ontologies:** `assets/base_ontology.ttl` (the ontology to enrich) and `assets/source_ontology.ttl` (the ontology that brings new concepts) are uploaded to your workspace.
2.  **Enriching:** A single enrichment job merges the source ontology into the base one. It uses an LLM, so two runs can give slightly different results.
3.  **Saving the result:** The enriched ontology is downloaded and saved to `output/enriched_ontology.ttl`. It is a new ontology in your workspace; the base one is left untouched.

If you already have both ontologies in your workspace, skip the upload and pass their IDs to `perseus_client.enrich_ontology`.

## How to run

### Setup

1.  **Install dependencies:**

    ```bash
    pip install -r requirements.txt
    ```

    To try the client from this repository before it is released, install it in editable mode instead:

    ```bash
    pip install -e ../../..
    ```

2.  **Set up your environment:**
    Copy the `template.env` file to `.env` and fill in `PERSEUS_API_KEY`.

    ```bash
    cp template.env .env
    ```

### Usage

```bash
python enrich_ontology.py
```

## Expected output

The script logs the two uploads, the job waiting to complete, and then the name and ID of the enriched ontology. The ontology is written to `output/enriched_ontology.ttl`.

Enrichment counts toward your workspace's ontology generation quota.
