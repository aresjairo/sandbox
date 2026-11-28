import asyncio
import re
from datetime import timedelta
from urllib.parse import urljoin

import mistralai.workflows as workflows
from pydantic import BaseModel, Field

with workflows.workflow.unsafe.imports_passed_through():
    import httpx
    from bs4 import BeautifulSoup

SITIOS_POR_DEFECTO = ["https://elpais.com/", "https://www.lavanguardia.com/"]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_PATRON_FECHA_URL = re.compile(r"/\d{4}/\d{2}/\d{2}/|/\d{8}/")
_LONGITUD_MINIMA_TITULAR = 20


class Noticia(BaseModel):
    titular: str
    url: str


class ResumenSitio(BaseModel):
    sitio: str
    url: str
    noticias: list[Noticia]


class ResumenTitularesInput(BaseModel):
    sitios: list[str] = Field(default_factory=lambda: list(SITIOS_POR_DEFECTO))
    max_titulares: int = 5


class ResumenTitularesOutput(BaseModel):
    sitios: list[ResumenSitio]
    texto: str


async def _descargar_html(url: str) -> str:
    async with httpx.AsyncClient(
        follow_redirects=True,
        timeout=30.0,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "es-ES,es;q=0.9",
        },
    ) as client:
        respuesta = await client.get(url)
        respuesta.raise_for_status()
        return respuesta.text


def _extraer_titulares(html: str, url_base: str, max_titulares: int) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    candidatos: list[tuple[str, str]] = []
    for encabezado in soup.find_all(["h1", "h2", "h3"]):
        enlace = encabezado.find("a", href=True)
        if enlace is not None:
            candidatos.append((enlace.get_text(" ", strip=True), enlace["href"]))
    for enlace in soup.find_all("a", href=True):
        if _PATRON_FECHA_URL.search(enlace["href"]):
            candidatos.append((enlace.get_text(" ", strip=True), enlace["href"]))
    noticias: list[dict] = []
    vistos: set[str] = set()
    for texto, href in candidatos:
        url = urljoin(url_base, href)
        if url in vistos or len(texto) < _LONGITUD_MINIMA_TITULAR:
            continue
        vistos.add(url)
        noticias.append({"titular": texto, "url": url})
        if len(noticias) >= max_titulares:
            break
    return noticias


def _formatear_resumen(sitios: list[dict]) -> str:
    lineas = ["# Resumen de titulares", ""]
    for sitio in sitios:
        lineas.append(f"## {sitio['sitio']}")
        lineas.append("")
        for indice, noticia in enumerate(sitio["noticias"], start=1):
            lineas.append(f"{indice}. [{noticia['titular']}]({noticia['url']})")
        lineas.append("")
    return "\n".join(lineas).strip()


@workflows.activity(
    start_to_close_timeout=timedelta(seconds=60), retry_policy_max_attempts=3
)
async def resumir_sitio(sitio: str, max_titulares: int) -> dict:
    html = await _descargar_html(sitio)
    noticias = _extraer_titulares(html, sitio, max_titulares)
    return {"sitio": sitio, "url": sitio, "noticias": noticias}


@workflows.workflow.define(name="resumen_titulares_noticias")
class ResumenTitularesWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, params: ResumenTitularesInput) -> ResumenTitularesOutput:
        resultados = await asyncio.gather(
            *(resumir_sitio(sitio, params.max_titulares) for sitio in params.sitios)
        )
        sitios = [ResumenSitio(**resultado) for resultado in resultados]
        return ResumenTitularesOutput(
            sitios=sitios,
            texto=_formatear_resumen([sitio.model_dump() for sitio in sitios]),
        )
