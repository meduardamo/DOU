import os
import re
from datetime import datetime

from bs4 import BeautifulSoup

import dou_comum as C
import inlabs

try:
    from zoneinfo import ZoneInfo
except Exception:
    from backports.zoneinfo import ZoneInfo

TZ_BR = ZoneInfo("America/Recife")
now_br = lambda: datetime.now(TZ_BR)
today_dou = lambda: now_br().date().strftime("%d-%m-%Y")

# CONFIG (tudo via env/secret)
SHEET_ID = os.getenv("PLANILHA_CARGOS", "").strip()
SHEET_NAME = os.getenv("SHEET_NAME", "").strip()  # se vazio: usa a primeira aba

if not SHEET_ID:
    raise RuntimeError("Env PLANILHA_CARGOS não definido.")

DOU_MATERIA_BASE = "https://www.in.gov.br/en/web/dou/-/"  # link das linhas gravadas antes do INLABS

CONTEUDO_MAX = int(os.getenv("DOU_CONTEUDO_MAX", "45000"))

COLS = [
    "Data",
    "Verbos acionados",
    "Termos de cargo",
    "Link",
    "Título",
    "Trecho",
    "Conteúdo",
]

# cargos-alvo
CARGOS_TERMO = [
    "Secretário-Executivo", "Secretária-Executiva",
    "Secretário Nacional", "Secretária Nacional",
    "Secretário Especial", "Secretária Especial",
    "Chefe de Gabinete",
    "Assessor Especial", "Assessora Especial",
    "Assessoria Especial",
    "Chefe da Assessoria Especial",
    "Chefe de Assessoria Especial",
    "Consultoria Jurídica", "CONJUR",
    "Coordenador-Geral", "Coordenadora-Geral",
    "Coordenador Geral", "Coordenadora Geral",
]

# verbos-alvo
VERBOS = ["EXONERAR", "NOMEAR", "DESIGNAR", "DISPENSAR", "TORNAR SEM EFEITO"]
VERBOS_RX = re.compile(r"\b(" + "|".join(VERBOS) + r")\b", re.I)

ORGAO_SINAL_RX = re.compile(
    r"\b("
    r"minist[eé]rio|presid[eê]ncia\s+da\s+rep[uú]blica|casa\s+civil|"
    r"advocacia-geral\s+da\s+uni[aã]o|agu|controladoria-geral\s+da\s+uni[aã]o|cgu|"
    r"secretaria-?geral\s+da\s+presid[eê]ncia|secretaria\s+de\s+comunica[cç][aã]o\s+social"
    r")\b",
    re.I,
)

# filtro negativo simples
EXCLUI_RUIDO_RX = re.compile(
    r"\b(universidade|instituto\s+federal|cefet|reitor(a)?|pr[oó]-reitor|campus)\b",
    re.I,
)

def _normalize(s: str) -> str:
    if s is None:
        return ""
    return str(s).lower()

def _normalize_ws(s: str) -> str:
    return re.sub(r"[^\w]+", " ", _normalize(s), flags=re.UNICODE).strip()

def _compact_ws(s: str) -> str:
    s = re.sub(r"[ \t\r\f\v]+", " ", s or "")
    s = re.sub(r"\n{3,}", "\n\n", s)
    return s.strip()

def _dedupe(items: list[str]) -> list[str]:
    seen = set()
    out = []
    for x in items:
        x = (x or "").strip()
        if not x:
            continue
        k = _normalize_ws(x)
        if k in seen:
            continue
        seen.add(k)
        out.append(x)
    return out

def _build_term_matchers(items: list[str]):
    matchers = []
    union_pats = []
    for it in items:
        toks = [t for t in _normalize_ws(it).split() if t]
        if not toks:
            continue
        pat = r"\b" + r"\s+".join(map(re.escape, toks)) + r"\b"
        rx = re.compile(pat, re.I | re.UNICODE)
        matchers.append((it, rx))
        union_pats.append(pat)
    union_rx = re.compile("(" + "|".join(union_pats) + ")", re.I | re.UNICODE) if union_pats else re.compile(r"$^")
    return matchers, union_rx

CARGO_MATCHERS, CARGO_RX = _build_term_matchers(CARGOS_TERMO)

def _termos_cargo_acionados(texto: str) -> list[str]:
    base = _normalize_ws(texto)
    if not base:
        return []
    out = []
    for termo, rx in CARGO_MATCHERS:
        if rx.search(base):
            out.append(termo)
    return _dedupe(out)

def _baixar_conteudo_pagina(url: str) -> str:
    """Texto do ato, do XML do INLABS lido nesta rodada."""
    if url not in inlabs.TEXTOS:
        print(f"sem texto do INLABS para {url}")
        print("::warning::ato do DOU sem texto no DOU Cargos (ver o log).")
        return ""
    txt = BeautifulSoup(inlabs.TEXTOS[url], "html.parser").get_text("\n", strip=True)
    txt = re.sub(r"[ \t]+", " ", txt).strip()
    if CONTEUDO_MAX and len(txt) > CONTEUDO_MAX:
        txt = txt[:CONTEUDO_MAX] + "…"
    return txt

def raspa_dou2_dia(data_str: str, secoes: list[str]) -> dict:
    lidas, _faltou = C.edicoes([(data_str, s) for s in secoes])
    combined = {"jsonArray": []}
    for sec in secoes:
        arr = lidas.get((data_str, sec))
        if arr is not None:
            combined["jsonArray"].extend(arr)
            print(f"[{sec}] itens: {len(arr)}")
    print(f"Total coletado (DO2/DO2E): {len(combined['jsonArray'])}")
    return combined

RESOLVE_TRECHO_RX = re.compile(
    r"\bRESOLVE\b\s*:?\s*(?P<trecho>.*?)(?=\bRESOLVE\b|\Z)", re.I | re.S
)

def _extrai_clipping(texto: str) -> dict | None:
    if not texto:
        return None

    resolves = [m.group("trecho") for m in RESOLVE_TRECHO_RX.finditer(texto)]
    if not resolves:
        resolves = [texto]

    resolve_ok = []
    for r in resolves:
        if VERBOS_RX.search(r):
            resolve_ok.append(_compact_ws(r))

    if not resolve_ok:
        return None

    joined = "\n\n".join(resolve_ok)
    verbos = _dedupe([v.upper() for v in VERBOS_RX.findall(joined)])
    termos = _termos_cargo_acionados(joined)

    if not verbos or not termos:
        return None

    trecho_final = joined
    if len(trecho_final) > 1800:
        trecho_final = trecho_final[:1800] + "…"

    return {
        "Verbos acionados": "; ".join(verbos),
        "Termos de cargo": "; ".join(termos),
        "Trecho": trecho_final,
    }

def procura_cargos(conteudo_raspado: dict) -> list[dict]:
    achados = []
    seen = set()

    for it in (conteudo_raspado or {}).get("jsonArray", []):
        titulo = it.get("title", "") or ""
        resumo = it.get("content", "") or ""
        url_title = it.get("urlTitle", "") or ""
        link = it.get("link") or DOU_MATERIA_BASE + url_title

        data_pub = (it.get("pubDate", "") or "")[:10]
        secao = (it.get("secao") or "").strip()

        pre = f"{titulo}\n{resumo}"
        if EXCLUI_RUIDO_RX.search(pre):
            continue
        if not CARGO_RX.search(_normalize_ws(pre)):
            continue

        conteudo_pagina = _baixar_conteudo_pagina(link)
        if not conteudo_pagina:
            continue
        if EXCLUI_RUIDO_RX.search(conteudo_pagina[:2500]):
            continue
        if not ORGAO_SINAL_RX.search(conteudo_pagina[:2500]):
            continue

        clip = _extrai_clipping(conteudo_pagina)
        if not clip:
            continue

        # TIRA secao da chave de dedupe
        k = (
            data_pub,
            _normalize_ws(clip["Verbos acionados"]),
            _normalize_ws(clip["Termos de cargo"]),
            link,
        )
        if k in seen:
            continue
        seen.add(k)

        achados.append({
            "Data": data_pub,
            "Verbos acionados": clip["Verbos acionados"],
            "Termos de cargo": clip["Termos de cargo"],
            "Link": link,
            "Título": titulo,
            "Trecho": clip["Trecho"],
            "Conteúdo": conteudo_pagina,
        })

    return achados

def _ensure_header(ws, header: list[str]):
    current = ws.row_values(1)
    if not current:
        ws.resize(rows=max(2, ws.row_count), cols=len(header))
        ws.update("1:1", [header])
        return
    if current[: len(header)] == header:
        return
    ws.resize(rows=max(2, ws.row_count), cols=max(ws.col_count, len(header)))
    ws.update("1:1", [header])

def _get_first_worksheet(sh):
    ws_list = sh.worksheets()
    if not ws_list:
        raise RuntimeError("Planilha sem abas.")
    return ws_list[0]

def _load_existing_keys(ws):
    vals = ws.get_all_values()
    if len(vals) <= 1:
        return set()

    idx = {c: i for i, c in enumerate(vals[0])}
    need = ["Data", "Verbos acionados", "Termos de cargo", "Link"]
    if not all(c in idx for c in need):
        return set()

    out = set()
    for r in vals[1:]:
        def _g(col):
            i = idx[col]
            return (r[i].strip() if i < len(r) else "")
        k = (
            _g("Data"),
            _normalize_ws(_g("Verbos acionados")),
            _normalize_ws(_g("Termos de cargo")),
            _g("Link"),
        )
        if k[-1]:
            out.add(k)
    return out

def _antigo(a: dict) -> tuple:
    """Ato já gravado com o link da página do ato: reconhece sem o link."""
    return (a.get("Data", ""), _normalize_ws(a.get("Verbos acionados", "")),
            _normalize_ws(a.get("Termos de cargo", "")), _normalize_ws(a.get("Título", "")),
            _normalize_ws(a.get("Conteúdo", ""))[:3000])

def _antigos(vals: list[list[str]]) -> set[tuple]:
    if len(vals) <= 1:
        return set()
    idx = {c: i for i, c in enumerate(vals[0])}
    out = set()
    for r in vals[1:]:
        a = {c: (r[i] if i < len(r) else "") for c, i in idx.items()}
        if a.get("Link", "").startswith(DOU_MATERIA_BASE):
            out.add(_antigo(a))
    return out

def salva_planilha(achados: list[dict]):
    if not achados:
        print("sem itens de clipping.")
        return

    sh = C.abre_planilha(SHEET_ID, "PLANILHA_CARGOS")

    if SHEET_NAME:
        ws = sh.worksheet(SHEET_NAME)
    else:
        ws = _get_first_worksheet(sh)

    _ensure_header(ws, COLS)
    existing = _load_existing_keys(ws)
    antigos = _antigos(ws.get_all_values())

    rows = []
    add = 0

    for a in achados:
        k = (
            a.get("Data", ""),
            _normalize_ws(a.get("Verbos acionados", "")),
            _normalize_ws(a.get("Termos de cargo", "")),
            a.get("Link", ""),
        )
        if k in existing or _antigo(a) in antigos:
            continue
        existing.add(k)

        rows.append([
            a.get("Data", ""),
            a.get("Verbos acionados", ""),
            a.get("Termos de cargo", ""),
            a.get("Link", ""),
            a.get("Título", ""),
            a.get("Trecho", ""),
            a.get("Conteúdo", ""),
        ])
        add += 1

    if not rows:
        print("nada novo.")
        return

    ws.insert_rows(rows, row=2, value_input_option="USER_ENTERED")
    print(f"+{add} linhas anexadas.")

if __name__ == "__main__":
    # DOU_DATE aceita várias datas separadas por vírgula (recuperação).
    for data_str in (os.getenv("DOU_DATE", "").strip() or today_dou()).split(","):
        conteudo = raspa_dou2_dia(data_str.strip(), secoes=["DO2", "DO2E"])
        salva_planilha(procura_cargos(conteudo))
