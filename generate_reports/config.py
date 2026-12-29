import logging
from pathlib import Path

import requests


logger = logging.getLogger(__name__)


WIDTH = 1920
HEIGHT = 1080

FONT_DIR = Path.home() / ".fonts"
MONTSERRAT_VARIABLE = FONT_DIR / "Montserrat-Variable.ttf"

BASE_URL = "https://raw.githubusercontent.com/google/fonts/main/ofl/montserrat"
VARIABLE_FONT_URL = f"{BASE_URL}/Montserrat%5Bwght%5D.ttf"


def download_montserrat() -> None:
    if MONTSERRAT_VARIABLE.exists():
        return
    FONT_DIR.mkdir(parents=True, exist_ok=True)
    try:
        resp = requests.get(VARIABLE_FONT_URL, timeout=10)
        resp.raise_for_status()
        MONTSERRAT_VARIABLE.write_bytes(resp.content)
    except Exception:
        logger.warning("Could not download Montserrat font, using DejaVu Sans fallback")
