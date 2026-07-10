from __future__ import annotations

from typing import Any

import requests
from airflow.sensors.base import BaseSensorOperator

RFB_BASE_URL = "https://dadosabertos.rfb.gov.br/CNPJ"


class ReceitaFederalDumpAvailableSensor(BaseSensorOperator):
    """
    Pokes the Receita Federal open-data index until the monthly CNPJ dump
    for `reference_month` (format YYYY-MM) has been published.

    Receita Federal refreshes this dataset roughly once a month, on no fixed
    day — polling its index page is the only reliable way to know a new
    dump has landed before kicking off extraction.
    """

    template_fields = ("reference_month",)

    def __init__(self, *, reference_month: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.reference_month = reference_month

    def poke(self, context: dict) -> bool:
        index_url = f"{RFB_BASE_URL}/{self.reference_month}/"
        self.log.info("Checking dump availability at %s", index_url)

        response = requests.head(index_url, timeout=30)
        available = response.status_code == 200

        if not available:
            self.log.info("Dump for %s not yet published (status %s)", self.reference_month, response.status_code)

        return available
