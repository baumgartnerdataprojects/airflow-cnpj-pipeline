from __future__ import annotations

import logging
import zipfile
from pathlib import Path

import requests

RFB_BASE_URL = "https://dadosabertos.rfb.gov.br/CNPJ"
FILE_GROUPS = ("Empresas", "Estabelecimentos", "Socios", "Simples")

logger = logging.getLogger(__name__)


def extract_latest_dump(reference_month: str, download_dir: str = "/tmp/cnpj") -> str:
    """
    Downloads each CNPJ file group for `reference_month` (YYYY-MM) from the
    Receita Federal open-data portal and unzips it locally.

    In production the unzipped CSVs are picked up from this path by the
    Snowflake external stage (or pushed straight to cloud storage) in the
    next task — this function stops at the unzip step so the example stays
    focused on orchestration, not on a specific storage integration.
    """
    target_dir = Path(download_dir) / reference_month
    target_dir.mkdir(parents=True, exist_ok=True)

    for group in FILE_GROUPS:
        url = f"{RFB_BASE_URL}/{reference_month}/{group}.zip"
        zip_path = target_dir / f"{group}.zip"

        logger.info("Downloading %s", url)
        response = requests.get(url, stream=True, timeout=60)
        response.raise_for_status()

        with open(zip_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)

        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(target_dir)

        zip_path.unlink()

    return str(target_dir)
