"""
Configuration centrale : URLs API RTE, chemins de données, credentials.
"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

RTE_BASE_URL = "https://digital.iservices.rte-france.com"
TOKEN_URL    = f"{RTE_BASE_URL}/token/oauth/"

GENERATION_URL = (
    f"{RTE_BASE_URL}/open_api/actual_generation/v1"
    "/actual_generations_per_production_type"
)

CONSUMPTION_URL = f"{RTE_BASE_URL}/open_api/consumption/v1/short_term"

CLIENT_ID     = os.getenv("RTE_CLIENT_ID", "")
CLIENT_SECRET = os.getenv("RTE_CLIENT_SECRET", "")
