import os
import logging
from dotenv import load_dotenv

load_dotenv()

LOG_LEVEL = os.environ.get("LOG_LEVEL", "WARNING").upper()
logging.basicConfig(level=LOG_LEVEL)

### CODA ###
CODA_TOKEN = os.environ.get("CODA_TOKEN")
CODA_DOC_ID = os.environ.get("CODA_DOC_ID", "fau7sl2hmG")
ON_SITE_TABLE = os.environ.get("CODA_ON_SITE_TABLE", "table-aOTSHIz_mN")

### GOOGLE DRIVE ###
PDFS_FOLDER_ID = os.environ.get("PDFS_FOLDER_ID", "1etWiXPRl0QqdgYzivVIj6wCv9xj5VYoN")

### GOOGLE SHEETS ###
METADATA_SOURCE_SPREADSHEET = os.environ.get(
    "METADATA_SOURCE_SPREADSHEET", "1pgG3HzercOhf4gniaqp3tBc3uvZnHpPhXErwHcthmbI"
)
METADATA_SOURCE_SHEET = os.environ.get("METADATA_SOURCE_SHEET", "special_docs.csv")
METADATA_OUTPUT_SPREADSHEET = os.environ.get(
    "METADATA_OUTPUT_SPREADSHEET", "1l3azVJVukGAvZPgg0GyeqiaQe8bEMZvycBJaA8cRXf4"
)

### YOUTUBE ###
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY")
# Rotating residential proxy for the caption-URL mint (http://user:pass@host:port).
# YouTube blocks caption requests from cloud IPs, so the scheduled runs need it.
YT_PROXY_URL = os.environ.get("YT_PROXY_URL", "").strip() or None

### Airtable ###
AIRTABLE_API_KEY = os.environ.get("AIRTABLE_API_KEY")
AGISF_AIRTABLE_BASE_ID = os.environ.get("AGISF_AIRTABLE_BASE_ID")
AGISF_AIRTABLE_TABLE_ID = os.environ.get("AGISF_AIRTABLE_TABLE_ID")

### MYSQL ###
if not (DB_CONNECTION_URI := os.environ.get("ARD_DB_CONNECTION_URI")):
    user = os.environ.get("ARD_DB_USER", "user")
    password = os.environ.get("ARD_DB_PASSWORD", "we all live in a yellow submarine")
    host = os.environ.get("ARD_DB_HOST", "127.0.0.1")
    port = os.environ.get("ARD_DB_PORT", "3306")
    db_name = os.environ.get("ARD_DB_NAME", "alignment_research_dataset")
    DB_CONNECTION_URI = (
        f"mysql+mysqlconnector://{user}:{password}@{host}:{port}/{db_name}"
    )

ARTICLE_MAIN_KEYS = [
    "id",
    "source",
    "source_type",
    "title",
    "authors",
    "text",
    "url",
    "date_published",
    "status",
    "comments",
]

### EMBEDDINGS ###
MAX_EMBEDDING_TOKENS = 120000
# voyage-context-3 recommends smaller chunks with NO overlap
# (context is handled internally by the model)
MIN_CHUNK_LENGTH = 70      # ~50 words
MAX_CHUNK_LENGTH = 200     # ~150 words
PREFERRED_CHUNK_LENGTH = 100  # ~75 words
CHUNK_MAX_OVERLAP = 0      # voyage-context-3 handles context internally

VOYAGEAI_API_KEY = os.environ.get("VOYAGEAI_API_KEY")
VOYAGEAI_EMBEDDINGS_MODEL = os.environ.get(
    "VOYAGEAI_EMBEDDINGS_MODEL", "voyage-context-3"
)
EMBEDDINGS_DIMS = 1024
USE_MODERATION = os.environ.get("USE_MODERATION", "true").lower() == "true"

OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY")
OPENAI_ORGANIZATION = os.environ.get("OPENAI_ORGANIZATION")

### PINECONE ###
PINECONE_INDEX_NAME = os.environ.get("PINECONE_INDEX_NAME", "stampy-chat-context-2")
PINECONE_API_KEY = os.environ.get("PINECONE_API_KEY", None)
PINECONE_METRIC = "cosine"
PINECONE_NAMESPACE = os.environ.get(
    "PINECONE_NAMESPACE", "voyage-chunk-3-table20251208"
)

### LESSWRONG / GREATERWRONG ###
LW_GRAPHQL_ACCESS = os.environ.get("LW_GRAPHQL_ACCESS")

### MISCELLANEOUS ###
# Seconds before an HTTP fetch (blogs, feeds, Coda) gives up. Without one, a server
# that accepts the connection and then stalls blocks the daily run forever (#254).
REQUEST_TIMEOUT = 30

# Where a group of sources that carries on past a failing one (the blogs) writes the
# sources it could not fetch, instead of failing the run. Set by the fetch workflow,
# which turns the file into one standing GitHub issue. Unset, such a run fails.
FETCH_FAILURES_FILE = os.environ.get("FETCH_FAILURES_FILE")

MIN_CONFIDENCE = float(os.environ.get("MIN_CONFIDENCE") or "0.5")
if MIN_CONFIDENCE < 0 or MIN_CONFIDENCE > 1:
    raise ValueError(f"MIN_CONFIDENCE must be between 0 and 1 - got {MIN_CONFIDENCE}")
