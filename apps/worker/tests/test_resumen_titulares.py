import asyncio
from datetime import timedelta

import pytest
from mistralai.workflows.testing import create_test_worker
from worker.workflows import resumen_titulares as rt

WORKFLOW_EXECUTION_TIMEOUT = timedelta(seconds=10)

HTML_ELPAIS = """
<html><body>
<header><h1><a href="/">El País</a></h1></header>
<main>
<article><h2><a href="/espana/2026-11-21/noticia-uno.html">El Gobierno anuncia un paquete de medidas económicas urgentes</a></h2></article>
<article><h2><a href="/internacional/2026-11-21/noticia-dos.html">La UE acuerda nuevas sanciones contra el régimen infractor</a></h2></article>
<article><h2><a href="/cultura/2026-11-21/noticia-tres.html">Un museo recupera una obra perdida durante décadas</a></h2></article>
<article><h2><a href="/deportes/2026-11-21/noticia-cuatro.html">El equipo nacional clasifica a la final del campeonato</a></h2></article>
<article><h2><a href="/tecnologia/2026-11-21/noticia-cinco.html">La inteligencia artificial transforma la sanidad pública</a></h2></article>
<article><h2><a href="/sociedad/2026-11-21/noticia-seis.html">Las ciudades apuestan por el transporte sostenible</a></h2></article>
<article><h2><a href="/espana/2026-11-21/noticia-uno.html">El Gobierno anuncia un paquete de medidas económicas urgentes</a></h2></article>
</main>
</body></html>
"""

HTML_VANGUARDIA = """
<html><body>
<main>
<article><h2><a href="/politica/20261121/vanguardia-uno.html">Sánchez cierra la campaña en Madrid con una gran movilización</a></h2></article>
<article><h2><a href="/economia/20261121/vanguardia-dos.html">La inflación se modera por tercer mes consecutivo en España</a></h2></article>
<article><h2><a href="/vida/20261121/vanguardia-tres.html">Barcelona estrena una red de carriles bici metropolitanos</a></h2></article>
<a href="/deportes/20261121/vanguardia-cuatro.html">El Barça golea en su regreso a la Champions League</a>
<a href="/cultura/20261121/vanguardia-cinco.html">Un documental sobre la Transición gana el premio Goya</a>
<a href="/opinion/20261121/vanguardia-seis.html">Editorial: la importancia de cuidar la democracia</a>
</main>
</body></html>
"""


@pytest.fixture
def descarga_mockeada(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _falsa_descarga(url: str) -> str:
        if "elpais" in url:
            return HTML_ELPAIS
        return HTML_VANGUARDIA

    monkeypatch.setattr(rt, "_descargar_html", _falsa_descarga)


def test_extraer_titulares_limita_y_deduplica() -> None:
    noticias = rt._extraer_titulares(HTML_ELPAIS, "https://elpais.com/", 5)
    assert len(noticias) == 5
    urls = [n["url"] for n in noticias]
    assert len(set(urls)) == 5
    assert urls[0] == "https://elpais.com/espana/2026-11-21/noticia-uno.html"
    assert all(n["url"].startswith("https://elpais.com/") for n in noticias)


def test_extraer_titulares_mezcla_encabezados_y_enlaces_con_fecha() -> None:
    noticias = rt._extraer_titulares(
        HTML_VANGUARDIA, "https://www.lavanguardia.com/", 5
    )
    assert len(noticias) == 5
    assert (
        noticias[0]["url"]
        == "https://www.lavanguardia.com/politica/20261121/vanguardia-uno.html"
    )
    assert (
        noticias[3]["url"]
        == "https://www.lavanguardia.com/deportes/20261121/vanguardia-cuatro.html"
    )


async def test_workflow_sitios_por_defecto(
    temporal_env, descarga_mockeada: None
) -> None:
    async with create_test_worker(
        temporal_env,
        workflows=[rt.ResumenTitularesWorkflow],
        activities=[rt.resumir_sitio],
    ):
        handle = await temporal_env.client.start_workflow(
            "resumen_titulares_noticias",
            {},
            id="test-resumen-titulares-defecto",
            task_queue="test-task-queue",
            execution_timeout=WORKFLOW_EXECUTION_TIMEOUT,
        )
        result = await asyncio.wait_for(handle.result(), timeout=15)
    assert [s["sitio"] for s in result["sitios"]] == [
        "https://elpais.com/",
        "https://www.lavanguardia.com/",
    ]
    assert all(len(s["noticias"]) == 5 for s in result["sitios"])
    assert "# Resumen de titulares" in result["texto"]
    assert "## https://elpais.com/" in result["texto"]
    assert "1. [El Gobierno anuncia" in result["texto"]


async def test_workflow_max_titulares_personalizado(
    temporal_env, descarga_mockeada: None
) -> None:
    async with create_test_worker(
        temporal_env,
        workflows=[rt.ResumenTitularesWorkflow],
        activities=[rt.resumir_sitio],
    ):
        handle = await temporal_env.client.start_workflow(
            "resumen_titulares_noticias",
            {"sitios": ["https://elpais.com/"], "max_titulares": 2},
            id="test-resumen-titulares-dos",
            task_queue="test-task-queue",
            execution_timeout=WORKFLOW_EXECUTION_TIMEOUT,
        )
        result = await asyncio.wait_for(handle.result(), timeout=15)
    assert len(result["sitios"]) == 1
    assert len(result["sitios"][0]["noticias"]) == 2
