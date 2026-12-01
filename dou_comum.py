"""Peças comuns das raspagens dedicadas do DOU (transição federal, MegaEdu).

Lê a listagem de uma seção do DOU, baixa o texto de um ato, normaliza texto,
abre planilha com a conta de serviço e formata aba no padrão Eixo. O
dou_unificado.py tem as suas próprias versões e não usa este módulo.
"""

import json
import os
import re
import time
import unicodedata
from datetime import datetime, timedelta

import requests
import inlabs
from bs4 import BeautifulSoup

try:
    from zoneinfo import ZoneInfo
except Exception:
    from backports.zoneinfo import ZoneInfo

TZ_BR = ZoneInfo("America/Sao_Paulo")
URL_ATO = "https://www.in.gov.br/en/web/dou/-/"

HDR = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126 Safari/537.36"
    ),
}


def norm(s: str) -> str:
    """Minúsculo, sem acento e sem pontuação: "Lei nº 14.180" vira "lei n 14 180"."""
    s = unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def _sessao():
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    s = requests.Session()
    r = Retry(total=6, connect=6, read=6, backoff_factor=0.7,
              status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",),
              raise_on_status=False)
    s.mount("https://", HTTPAdapter(max_retries=r, pool_maxsize=16))
    return s


HTTP = _sessao()


def link(it: dict) -> str:
    """Link do ato: o do INLABS, ou o da página do ato (leitura antiga)."""
    return it.get("link") or URL_ATO + (it.get("urlTitle") or "")


def confere_pagina_sem_lista(html: str, data: str, secao: str) -> None:
    """Página 200 sem a lista de atos: levanta RuntimeError se não dá para
    tratar como dia sem atos.

    - Página de bloqueio ("Request Rejected") ou curta demais para ser a do
      DOU: nunca é dia sem atos.
    - DO1, DO2 e DO3 em dia útil: a edição existe, então falta a lista. Em
      feriado nacional isso dá um aviso a mais.
    - Extra, sábado e domingo: é normal não ter edição.
    Em 30/11/2026 o robô leu 0 itens nas seis seções e não avisou ninguém."""
    titulo = re.search(r"<title[^>]*>(.*?)</title>", html or "", flags=re.S | re.I)
    titulo = " ".join(titulo.group(1).split())[:80] if titulo else ""
    print(f"[{data} {secao}] página sem lista de atos: {len(html or '')} caracteres, título \"{titulo}\"")
    if pagina_bloqueada(html):
        raise RuntimeError("página de bloqueio ou incompleta no lugar do DOU")
    util = datetime.strptime(data, "%d-%m-%Y").weekday() < 5
    if util and secao in ("DO1", "DO2", "DO3"):
        raise RuntimeError("dia útil sem a lista de atos")


def edicao(data: str, secao: str) -> list[dict] | None:
    """Itens de uma seção (DO1, DO2E...) num dia dd-mm-aaaa, lidos do INLABS.
    None se não deu para ler depois das tentativas."""
    for tentativa in range(3):
        try:
            return inlabs.edicao(data, secao)
        except Exception as e:
            print(f"[{data} {secao}] tentativa {tentativa + 1}: {e}")
            inlabs.esquece()
            if "ainda não está" in str(e):  # não adianta insistir em segundos
                break
            time.sleep(10 * (tentativa + 1))
    print(f"[{data} {secao}] não respondeu")
    return None


def edicoes(pares: list[tuple[str, str]], espera_min: float | None = None
            ) -> tuple[dict[tuple[str, str], list[dict]], list[tuple[str, str]]]:
    """Lê várias seções (data, secao). Uma seção fora do ar não derruba a rodada:
    as que responderam seguem, e as que não responderam são tentadas de novo a
    cada 10 min até espera_min (env DOU_ESPERA_MIN, padrão 0 = sem espera).
    Em 24/11/2026 o in.gov.br deu 502 ao GitHub das 5h40 às ~8h50.
    Devolve ({(data, secao): itens}, [(data, secao) que ficaram faltando])."""
    if espera_min is None:
        espera_min = float(os.getenv("DOU_ESPERA_MIN") or 0)
    lidas: dict[tuple[str, str], list[dict]] = {}
    faltam = list(pares)
    limite = time.monotonic() + espera_min * 60
    while True:
        for p in list(faltam):
            itens = edicao(*p)
            if itens is not None:
                lidas[p] = itens
                faltam.remove(p)
        resta = limite - time.monotonic()
        if not faltam or resta <= 0:
            break
        pausa = min(600, resta)
        print(f"DOU fora do ar em {', '.join(f'{d} {s}' for d, s in faltam)}; "
              f"nova tentativa em {pausa / 60:.0f} min.")
        time.sleep(pausa)
    for d, s in faltam:
        print(f"::warning::DOU {d} {s} não respondeu; fica para a próxima rodada.")
    return lidas, faltam


FALHAS: set[str] = set()  # links de atos que não abriram na última tentativa


def pagina_bloqueada(html: str) -> bool:
    """Página de bloqueio do site, ou curta demais para ser uma página do DOU."""
    return "request rejected" in (html or "").lower() or len(html or "") < 5000


def texto_ato(url: str, por_paragrafo: bool = False) -> str:
    """Texto do ato. Vazio se a página não abrir; nesse caso o link fica em FALHAS.

    Padrão: quebra de linha em todo elemento, inclusive no verbo em negrito
    ("NOMEAR\nFULANO"), que é o que a transição espera. Com por_paragrafo=True,
    uma linha por <p>, com o negrito junto do resto da frase."""
    if url in inlabs.TEXTOS:
        return _texto_bloco(BeautifulSoup(inlabs.TEXTOS[url], "html.parser"), por_paragrafo)
    html = ""
    for tentativa in range(3):
        try:
            r = HTTP.get(url, timeout=(10, 75), headers=HDR)
            if r.status_code == 403 and tentativa < 2:  # o in.gov.br barra rajada
                time.sleep(8 * (tentativa + 1))
                continue
            r.raise_for_status()
            if pagina_bloqueada(r.text):
                raise RuntimeError("página de bloqueio ou incompleta no lugar do ato")
            html = r.text
            break
        except Exception as e:
            print(f"falha ao baixar {url}: {e}")
            FALHAS.add(url)
            return ""
    FALHAS.discard(url)
    soup = BeautifulSoup(html, "html.parser")
    bloco = soup.select_one("article#materia div.texto-dou") or soup.select_one("div.texto-dou")
    return _texto_bloco(bloco, por_paragrafo) if bloco else ""


def _texto_bloco(bloco, por_paragrafo: bool) -> str:
    if por_paragrafo:
        ps = [p.get_text(" ", strip=True) for p in bloco.find_all(["p", "li"])]
        txt = "\n".join(p for p in ps if p) or bloco.get_text(" ", strip=True)
        return re.sub(r"[ \t]+", " ", txt).strip()
    return re.sub(r"[ \t]+", " ", bloco.get_text("\n", strip=True)).strip()


def textos_atos(urls: list[str], espera_max_min: float = 60) -> list[str]:
    """Textos dos atos (por parágrafo), na ordem dos links.

    Com DOU_ESPERA_MIN, os que não abriram são tentados de novo a cada 10 min;
    nenhuma passada nova começa depois de espera_max_min desde o início, para
    a rodada caber nas 6h do GitHub somada à espera das seções. O que sobrar
    fica em FALHAS."""
    from concurrent.futures import ThreadPoolExecutor

    inicio = time.monotonic()
    espera = float(os.getenv("DOU_ESPERA_MIN") or 0) > 0
    textos: dict[str, str] = {}
    fila = list(dict.fromkeys(urls))
    while True:
        with ThreadPoolExecutor(max_workers=4) as ex:
            textos.update(zip(fila, ex.map(lambda u: texto_ato(u, por_paragrafo=True), fila)))
        fila = [u for u in fila if u in FALHAS]
        if not fila or not espera or time.monotonic() - inicio + 600 > espera_max_min * 60:
            break
        print(f"{len(fila)} atos não abriram; nova tentativa em 10 min.")
        time.sleep(600)
    if fila:
        print(f"::warning::{len(fila)} atos do DOU não abriram.")
    return [textos.get(u, "") for u in urls]


def datas_padrao() -> list[str]:
    """DOU_DATE (lista dd-mm-aaaa separada por vírgula) ou ontem e hoje.

    Ontem entra porque a edição extra sai à noite, depois da última rodada."""
    fixa = os.getenv("DOU_DATE", "").strip()
    if fixa:
        return [d.strip() for d in fixa.split(",") if d.strip()]
    hoje = datetime.now(TZ_BR).date()
    return [(hoje - timedelta(days=1)).strftime("%d-%m-%Y"), hoje.strftime("%d-%m-%Y")]


def abre_planilha(sheet_id: str, nome_secret: str):
    """Planilha pela conta de serviço do secret GOOGLE_APPLICATION_CREDENTIALS_JSON."""
    import gspread
    from google.oauth2.service_account import Credentials

    if not sheet_id:
        raise RuntimeError(f"Secret {nome_secret} não definido.")
    info = json.loads(os.environ["GOOGLE_APPLICATION_CREDENTIALS_JSON"])
    if "\\n" in info.get("private_key", ""):
        info["private_key"] = info["private_key"].replace("\\n", "\n")
    creds = Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return gspread.authorize(creds).open_by_key(sheet_id)


def aba(sh, nome: str, colunas: list[str], larguras: list[int]):
    """Abre a aba ou cria com cabeçalho e formato da Eixo."""
    import gspread
    try:
        return sh.worksheet(nome)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(nome, rows=2, cols=len(colunas))
        ws.update(range_name="A1", values=[colunas])
        formata(sh, ws, larguras)
        return ws


def formata(sh, ws, larguras: list[int]):
    """Montserrat 10, cabeçalho marinho, corpo gelo, alinhamento no meio."""
    marinho = {"red": 0x19 / 255, "green": 0x2D / 255, "blue": 0x4E / 255}
    gelo = {"red": 0xF4 / 255, "green": 0xF3 / 255, "blue": 0xEF / 255}
    reqs = [
        {"repeatCell": {
            "range": {"sheetId": ws.id},
            "cell": {"userEnteredFormat": {
                "textFormat": {"fontFamily": "Montserrat", "fontSize": 10},
                "verticalAlignment": "MIDDLE", "wrapStrategy": "WRAP",
                "backgroundColor": gelo}},
            "fields": "userEnteredFormat(textFormat,verticalAlignment,wrapStrategy,backgroundColor)"}},
        {"repeatCell": {
            "range": {"sheetId": ws.id, "startRowIndex": 0, "endRowIndex": 1},
            "cell": {"userEnteredFormat": {
                "backgroundColor": marinho,
                "textFormat": {"fontFamily": "Montserrat", "fontSize": 10, "bold": True,
                               "foregroundColor": {"red": 1, "green": 1, "blue": 1}},
                "verticalAlignment": "MIDDLE"}},
            "fields": "userEnteredFormat(backgroundColor,textFormat,verticalAlignment)"}},
        {"updateSheetProperties": {
            "properties": {"sheetId": ws.id, "gridProperties": {"frozenRowCount": 1}},
            "fields": "gridProperties.frozenRowCount"}},
    ]
    for i, px in enumerate(larguras):
        reqs.append({"updateDimensionProperties": {
            "range": {"sheetId": ws.id, "dimension": "COLUMNS", "startIndex": i, "endIndex": i + 1},
            "properties": {"pixelSize": px}, "fields": "pixelSize"}})
    sh.batch_update({"requests": reqs})


def _sem_link(a: dict, chave) -> tuple:
    """Ato já gravado com o link antigo (in.gov.br): reconhece por data, seção,
    título e começo do trecho, além dos campos da chave sem o link."""
    return (chave({**a, "Link": ""}), a.get("Data", ""), a.get("Seção", ""),
            norm(a.get("Ato")), norm(a.get("Trecho"))[:200])


def grava_novos(ws, colunas: list[str], linhas: list[dict], chave) -> list[dict]:
    """Insere no topo só as linhas cuja chave(linha) ainda não está na aba."""
    vals = ws.get_all_values()
    novos = separa_novos(vals, linhas, chave)
    if novos:
        ws.insert_rows([[a.get(c, "") for c in colunas] for a in novos], row=2,
                       value_input_option="RAW")
        # Grade no tamanho dos dados: a aba nasce com uma linha vazia que desce a cada inserção.
        ws.resize(rows=max(len(vals), 1) + len(novos))
    return novos


def separa_novos(vals: list[list[str]], linhas: list[dict], chave) -> list[dict]:
    idx = {c: i for i, c in enumerate(vals[0])} if vals else {}
    existentes, antigos = set(), set()
    for r in vals[1:]:
        a = {c: (r[i] if i < len(r) else "") for c, i in idx.items()}
        existentes.add(chave(a))
        if a.get("Link", "").startswith(URL_ATO):
            antigos.add(_sem_link(a, chave))
    novos = []
    for a in linhas:
        k = chave(a)
        if k in existentes or _sem_link(a, chave) in antigos:
            continue
        existentes.add(k)
        novos.append(a)
    return novos
