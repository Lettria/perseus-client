# Ontology Generation

This example shows how to generate an ontology from your own documents with the Perseus Client:

1.  **Uploading the documents:** All files in `assets/` are uploaded to the Perseus platform.
2.  **Generating the ontology:** A single ontology generation job runs on all the files, guided by a description of the use case and the languages of the labels.
3.  **Saving the ontology:** The generated ontology is downloaded and saved to `output/ontology.ttl`. It is also saved in your workspace, so you can open it in the Perseus app.
4.  **Building a graph (optional):** With `--build-graph`, the same documents are turned into graphs that use the generated ontology.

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
    Copy the `template.env` file to `.env` and fill in the required environment variables.

    ```bash
    cp template.env .env
    ```

    You will need to fill in the following variables in your new `.env` file:
    - `PERSEUS_API_KEY`

### Usage

Generate the ontology:

```bash
python generate_ontology.py
```

Generate the ontology, then build a graph from the same documents with it:

```bash
python generate_ontology.py --build-graph
```

Edit `USECASE` and `LANGUAGES` at the top of `generate_ontology.py` to see how they change the ontology.

## Expected output

The script logs the file uploads, the job waiting to complete, and then the name and ID of the generated ontology. The ontology is written to `output/ontology.ttl`. With `--build-graph`, the script also logs the number of entities and relations of each graph and writes them to `output/`.

Ontology generation counts toward your workspace's ontology generation quota, and the total size of the input files is limited by your plan.
