"""Leitura do DOU pelo INLABS, o canal de download da Imprensa Nacional.

Um zip por seção e dia, com um XML por ato (ato longo vem em vários, -1, -2...,
com o mesmo idMateria). Devolve itens com os mesmos campos da listagem do
in.gov.br (title, content, hierarchyStr, artType, pubDate), mais:

    link   página do PDF + "#ato=<idMateria>", porque vários atos dividem a
           mesma página e o XML não traz o link da página do ato
    html   texto integral do ato, guardado também em TEXTOS[link]

A lista de arquivos da pasta do dia diz o que existe. Não dá para pedir um zip
e interpretar a recusa: seção sem edição devolve a página "Request Rejected".
Secrets: INLABS_EMAIL e INLABS_SENHA.

Com INLABS_PASTA (env), cada zip baixado fica gravado nessa pasta e o próximo
robô do mesmo job lê de lá sem entrar no INLABS: às 5h40 o Regular baixa e a
MegaEdu, no passo seguinte, reaproveita (regular.yml).
"""

import io
import os
import re
import time
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime

import requests
from bs4 import BeautifulSoup

BASE = "https://inlabs.in.gov.br"
CAB = {"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
       "origem": "736372697074"}  # cabeçalho do script oficial
RESUMO_MAX = 400  # corte da listagem do site

TEXTOS: dict[str, str] = {}  # link -> html do ato
_SESSAO: requests.Session | None = None
_PASTAS: dict[str, set[str]] = {}  # dia -> zips da pasta


class ErroLogin(RuntimeError):
    """INLABS recusou o login (sem cookie de sessão)."""


def _sessao() -> requests.Session:
    global _SESSAO
    if _SESSAO is None:
        email, senha = os.getenv("INLABS_EMAIL", "").strip(), os.getenv("INLABS_SENHA", "").strip()
        if not email or not senha:
            raise RuntimeError("secrets INLABS_EMAIL e INLABS_SENHA não definidos")
        s = requests.Session()
        r = s.post(f"{BASE}/logar.php", data={"email": email, "password": senha},
                   headers=CAB, timeout=(10, 60))
        r.raise_for_status()
        if not s.cookies.get("inlabs_session_cookie"):
            # O que a página disse (senha, conta bloqueada, manutenção), sem o email.
            txt = " ".join(BeautifulSoup(r.text, "html.parser").get_text(" ").split())
            txt = txt.replace(email, "[email]")
            raise ErroLogin(f"INLABS não aceitou o login (HTTP {r.status_code}, {r.url}, "
                            f"cookies {sorted(s.cookies.keys())}): {txt[:400]}")
        _SESSAO = s
    return _SESSAO


def esquece() -> None:
    """Nova tentativa: refaz o login e relê as pastas."""
    global _SESSAO
    _SESSAO = None
    _PASTAS.clear()


def _pasta(dia: str) -> set[str]:
    """Zips da pasta do dia (aaaa-mm-dd). Dia sem pasta devolve a página
    inicial, sem zip nenhum: conjunto vazio."""
    if dia not in _PASTAS:
        r = _sessao().get(f"{BASE}/index.php?p={dia}", headers=CAB, timeout=(10, 60))
        r.raise_for_status()
        if "INLABS" not in r.text or "Sair" not in r.text:
            raise RuntimeError("a pasta do dia não abriu no INLABS")
        _PASTAS[dia] = set(re.findall(re.escape(dia) + r"-DO\d\w*\.zip", r.text))
    return _PASTAS[dia]


def _corrido(html: str) -> str:
    t = " ".join(BeautifulSoup(html or "", "html.parser").get_text(" ").split())
    return re.sub(r"\s+([,.;:)])", r"\1", t)


def _item(partes: list, secao: str) -> dict:
    a = partes[0]
    html = "".join(p.findtext("body/Texto") or "" for p in partes)
    titulo = " ".join((a.findtext("body/Identifica") or "").split())
    corrido = _corrido(html)
    resumo = corrido[:RESUMO_MAX].rstrip() + "..." if len(corrido) > RESUMO_MAX else corrido
    link = f'{a.get("pdfPage") or BASE}#ato={a.get("idMateria")}'
    TEXTOS[link] = html
    return {"title": titulo or a.get("artType") or "", "content": resumo,
            "hierarchyStr": " ".join((a.get("artCategory") or "").split()),
            "artType": a.get("artType") or "", "pubDate": a.get("pubDate") or "",
            "idMateria": a.get("idMateria"), "link": link, "secao": secao}


def le_zip(conteudo: bytes, secao: str) -> list[dict]:
    z = zipfile.ZipFile(io.BytesIO(conteudo))
    atos: dict[str, list] = {}
    for n in z.namelist():
        if not n.lower().endswith(".xml"):
            continue
        a = ET.fromstring(z.read(n)).find("article")
        m = re.search(r"-(\d+)\.xml$", n, re.I)
        atos.setdefault(a.get("idMateria"), []).append((int(m.group(1)) if m else 0, n, a))
    return [_item([a for _o, _n, a in sorted(v, key=lambda x: x[:2])], secao) for v in atos.values()]


def _resumo_zip(conteudo: bytes) -> str:
    """O que há num zip sem atos, para o log: "vazio" ou "3 arquivos: 2 .jpg, 1 .pdf"."""
    nomes = zipfile.ZipFile(io.BytesIO(conteudo)).namelist()
    if not nomes:
        return "vazio"
    ext: dict[str, int] = {}
    for n in nomes:
        e = os.path.splitext(n)[1].lower() or "sem extensão"
        ext[e] = ext.get(e, 0) + 1
    partes = ", ".join(f"{q} {e}" for e, q in sorted(ext.items()))
    return f"{len(nomes)} arquivo{'s' if len(nomes) > 1 else ''}: {partes}"


def _guardado(nome: str) -> str | None:
    pasta = os.getenv("INLABS_PASTA", "").strip()
    return os.path.join(pasta, nome) if pasta else None


def edicao(data: str, secao: str) -> list[dict]:
    """Itens de uma seção num dia dd-mm-aaaa. RuntimeError se não deu para ler,
    ou se DO1, DO2 ou DO3 não está na pasta em dia útil (ainda não saiu; em
    feriado dá um aviso a mais). Extra ou fim de semana sem arquivo, ou com
    arquivo sem atos: []."""
    d = datetime.strptime(data, "%d-%m-%Y")
    dia = d.strftime("%Y-%m-%d")
    nome = f"{dia}-{secao}.zip"
    guardado = _guardado(nome)
    if guardado and os.path.exists(guardado):
        print(f"[{data} {secao}] lido do disco (baixado no passo anterior)")
        with open(guardado, "rb") as f:
            return le_zip(f.read(), secao)
    if nome not in _pasta(dia):
        if d.weekday() < 5 and secao in ("DO1", "DO2", "DO3"):
            raise RuntimeError("a seção ainda não está no INLABS")
        return []
    r = _sessao().get(f"{BASE}/index.php?p={dia}&dl={nome}", headers=CAB, timeout=(10, 180))
    r.raise_for_status()
    if r.content[:2] != b"PK":
        raise RuntimeError(f"resposta do INLABS não é o arquivo ({len(r.content)} bytes)")
    itens = le_zip(r.content, secao)
    if not itens:
        # Zip sem nenhum XML. Em DO1, DO2 ou DO3 de dia útil a edição ainda não
        # subiu inteira: avisa e tenta de novo. Em extra ou fim de semana não há
        # o que esperar (em 08/12/2026 o zip vazio da DO1E segurou a rodada das
        # 5h40 por 3h); as rodadas seguintes releem o dia.
        dentro = _resumo_zip(r.content)
        if d.weekday() < 5 and secao in ("DO1", "DO2", "DO3"):
            raise RuntimeError(f"arquivo do INLABS sem atos ({dentro})")
        print(f"[{data} {secao}] arquivo do INLABS sem atos ({dentro}); segue sem a seção")
        return []
    if guardado:
        os.makedirs(os.path.dirname(guardado), exist_ok=True)
        with open(guardado, "wb") as f:
            f.write(r.content)
    time.sleep(1)
    return itens
