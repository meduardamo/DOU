"""Palavras-chave dos clientes lidas da planilha da equipe.

Arquivo igual nos três robôs (DOU, monitorlegislativo, googlenews): mudou em um,
copiar nos outros. A fonte é a aba "Lista por cliente" da planilha "Eixo | Escopo
e palavras-chave dos clientes", lida no começo de cada rodada. O bloco
CLIENT_THEME_DATA do robô continua dizendo quais são os clientes e o tema de cada
um, e serve de reserva na primeira rodada.

Na planilha, uma linha por cliente e as palavras separadas por ponto e vírgula. A
condição vai entre parênteses depois da palavra:
  internet (só conta se o texto também tiver: escola(s), aluno(s) ou ensino)
  educação ambiental (não conta se o texto tiver: animal ou animais)
  ensino médio (não conta quando aparece dentro de: exame nacional do ensino médio)
  saúde do trabalhador (sem limite)

Proteções:
- planilha fora do ar: vale a última lista boa (PALAVRAS_CACHE, guardado entre
  rodadas pelo actions/cache) e, sem ela, a do código;
- cliente sem linha, ou que perdeu mais da metade das palavras de uma vez, fica com
  a última lista boa;
- palavra nova (que não está no bloco do código) que passa do limite de resultados
  numa rodada fica pausada naquele robô até o texto dela mudar na planilha ou
  ganhar "(sem limite)". O resultado que também veio por outra palavra continua.
Tudo o que muda vai para a aba "Histórico" da mesma planilha.
"""
import json
import os
import re
import time
import unicodedata
from collections import Counter
from datetime import datetime, timedelta, timezone

PLANILHA = os.getenv("PLANILHA_PALAVRAS", "").strip() or "1dKkedGGVlMi7BMVjgGyfJjf-VSA2cAYPx8eK0Es8Gs4"
ABA_LISTA = "Lista por cliente"
ABA_HISTORICO = "Histórico"
CAB_HISTORICO = ["Data", "Cliente", "Palavra-chave", "Situação", "Observação"]
CACHE = os.getenv("PALAVRAS_CACHE", "palavras_ultima.json")

# Resultados por palavra numa rodada. Em dezembro de 2026 a palavra que mais
# trouxe num dia ficou em 25 no DOU, 18 nas notícias e 13 no monitor.
LIMITES = {"DOU": 30, "Notícias": 25, "Monitor legislativo": 20}

_BRT = timezone(timedelta(hours=-3))
_RX_COND = [
    ("com", re.compile(r"^s[óo] conta (?:se|quando) o texto (?:tamb[ée]m )?(?:tiver|tem)(?: tamb[ée]m)?\s*:\s*(.+)$", re.I | re.S)),
    ("sem", re.compile(r"^n[ãa]o conta (?:se|quando) o texto (?:tamb[ée]m )?(?:tiver|tem)\s*:\s*(.+)$", re.I | re.S)),
    ("exceto em", re.compile(r"^n[ãa]o conta (?:se|quando) (?:aparece|aparecer|estiver) dentro de\s*:\s*(.+)$", re.I | re.S)),
]
_RX_SEM_LIMITE = re.compile(r"\s*\(\s*sem limite\s*\)", re.I)
_RX_BASE = re.compile(r"^(.*?)\s*\[\s*(com|sem|exceto em)\s*:\s*(.*?)\s*\]\s*$", re.I)


def _n(s: str) -> str:
    s = unicodedata.normalize("NFD", (s or "").lower()).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def _k(s: str) -> str:
    """Identidade da palavra. Hífen e acento contam: nas notícias
    "salário-maternidade" e "salário maternidade" são buscas diferentes."""
    return re.sub(r"\s+", " ", (s or "").strip().lower())


def _chave_cliente(nome: str) -> str:
    """'Instituto Cactus' na planilha é 'Cactus' no robô; 'Idec' é 'IDEC'."""
    return re.sub(r"^instituto ", "", _n(nome))


def _divide(texto: str) -> list[str]:
    """Separa por ponto e vírgula ou quebra de linha, fora dos parênteses."""
    itens, atual, nivel = [], "", 0
    for ch in texto or "":
        if ch == "(":
            nivel += 1
        elif ch == ")":
            nivel = max(0, nivel - 1)
        if ch in ";\n" and nivel == 0:
            itens.append(atual)
            atual = ""
        else:
            atual += ch
    itens.append(atual)
    out = []
    for it in itens:
        # "sus. vacina": palavra escrita depois do ponto final da célula
        for parte in re.split(r"(?<=[^\W\d_]{3})\.\s+(?![^()]*\))", it):
            parte = re.sub(r"\s+", " ", parte).strip(" .\u00a0")
            if parte:
                out.append(parte)
    return out


def _expande(termo: str) -> list[str]:
    """escola(s) vale escola e escolas; construção(ões), construção e construções."""
    if "(" not in termo:
        return [termo]
    sing = re.sub(r"\((?:s|es|ões)\)", "", termo)
    plur = re.sub(r"ão\(ões\)", "ões", termo)
    plur = re.sub(r"\((s|es)\)", r"\1", plur)
    if "(" in sing or "(" in plur:
        raise ValueError(termo)
    return [sing, plur]


def _termos(lista: str) -> list[str]:
    out = []
    for t in re.split(r"\s*,\s*|\s+ou\s+", lista.strip().rstrip(".")):
        if t.strip():
            out += _expande(t.strip())
    return out


def le_item(item: str) -> tuple[str, bool]:
    """Item da planilha -> (palavra no formato do código, sem limite?).
    ValueError quando a condição não é uma das três."""
    livre = bool(_RX_SEM_LIMITE.search(item))
    item = _RX_SEM_LIMITE.sub("", item).strip()
    m = re.match(r"^([^()]*?)\s*\((.*)\)$", item, re.S)
    if not m:
        if re.search(r"[()\[\]|]", item) or len(_n(item)) < 2:
            raise ValueError(item)
        return item, livre
    base, cond = m.group(1).strip(), m.group(2).strip()
    if len(_n(base)) < 2 or re.search(r"[\[\]|]", item):
        raise ValueError(item)
    for regra, rx in _RX_COND:
        c = rx.match(cond)
        if c:
            termos = _termos(c.group(1))
            if termos:
                return f"{base} [{regra}: {' | '.join(termos)}]", livre
    raise ValueError(item)


def _partes(kw: str):
    m = _RX_BASE.match(kw.strip())
    if not m:
        return _k(kw), "", ()
    return _k(m.group(1)), m.group(2).lower(), tuple(sorted(_k(t) for t in m.group(3).split("|") if t.strip()))


def _rotulo(kw: str) -> str:
    """Palavra como aparece no resultado, sem a regra."""
    m = _RX_BASE.match(kw.strip())
    return (m.group(1) if m else kw).strip()


def _por_extenso(kw: str) -> str:
    m = _RX_BASE.match(kw.strip())
    if not m:
        return kw
    frase = {"com": "só conta se o texto também tiver", "sem": "não conta se o texto tiver",
             "exceto em": "não conta quando aparece dentro de"}[m.group(2).lower()]
    t = [x.strip() for x in m.group(3).split("|") if x.strip()]
    lista = ", ".join(t[:-1]) + " ou " + t[-1] if len(t) > 1 else t[0]
    return f"{m.group(1).strip()} ({frase}: {lista})"


def _le_bloco(bloco: str) -> dict[str, tuple[str, list[str]]]:
    out = {}
    for linha in bloco.splitlines():
        if linha.strip():
            c, tema, kws = [x.strip() for x in linha.split("|", 2)]
            out[c] = (tema, [k.strip() for k in kws.split(";") if k.strip()])
    return out


class Palavras:
    """`bloco` sai no formato do CLIENT_THEME_DATA, pronto para o robô usar."""

    def __init__(self, bloco: str, robo: str, cliente_gspread):
        self.robo = robo
        self.limite = int(os.getenv("PALAVRA_LIMITE", "") or LIMITES[robo])
        self._abre = cliente_gspread
        self._sh = None
        self._hist: list[list[str]] | None = None
        self._novos: list[list[str]] = []
        base = _le_bloco(bloco)
        self._base = {c: {_partes(k) for k in kws} for c, (_t, kws) in base.items()}
        self._livres: set[tuple] = set()
        ultima = self._le_cache()
        atual = {c: list(ultima.get(c) or kws) for c, (_t, kws) in base.items()}
        try:
            lida = self._le_planilha(base)
        except Exception as e:
            print(f"::warning::Planilha de palavras-chave não abriu ({type(e).__name__}: {e}); "
                  "a rodada usa a última lista boa.")
            lida = {}
        final = {}
        for c, (_tema, kws) in base.items():
            antes = atual[c]
            nova = lida.get(c)
            if nova is None:
                final[c] = antes
                if lida:
                    self._anota(c, "", "Lista anterior mantida", "O cliente está sem linha na planilha.")
                continue
            if len(antes) >= 4 and len(nova) * 2 < len(antes):
                final[c] = antes
                self._anota(c, "", "Lista anterior mantida",
                            f"A lista caiu de {len(antes)} para {len(nova)} palavras de uma vez. "
                            "Se for isso mesmo, tirar em duas vezes, com uma rodada no meio.")
                continue
            # ordem do código primeiro, palavra nova no fim
            pos = {_partes(k): i for i, k in enumerate(kws)}
            nova = sorted(nova, key=lambda k: pos.get(_partes(k), len(pos)))
            final[c] = nova
            a, b = {_partes(k): k for k in antes}, {_partes(k): k for k in nova}
            for p in b.keys() - a.keys():
                self._anota(c, _por_extenso(b[p]), "Incluída", "")
            for p in a.keys() - b.keys():
                self._anota(c, _por_extenso(a[p]), "Retirada", "")
        if lida:
            self._grava_cache(final)
        pausadas = self._pausadas()
        self.lista = {}
        for c, kws in final.items():
            fica = [k for k in kws if (c, _partes(k)) in self._livres or (c, _k(_por_extenso(k))) not in pausadas]
            for k in kws:
                if k not in fica:
                    print(f"[palavras] {c}: '{_rotulo(k)}' segue pausada.")
            self.lista[c] = fica
        self.bloco = "\n".join(f"{c}|{base[c][0]}|{'; '.join(k)}" for c, k in self.lista.items())
        print(f"[palavras] {sum(map(len, self.lista.values()))} palavras de {len(self.lista)} clientes "
              f"({'planilha' if lida else 'última lista boa'}).")
        self.grava_historico()

    # ── leitura ──────────────────────────────────────────────────────────────
    def _tenta(self, fn, *a, **k):
        for espera in (15, 30, 60, None):
            try:
                return fn(*a, **k)
            except Exception as e:
                cod = getattr(getattr(e, "response", None), "status_code", None)
                if espera is None or cod not in (429, 500, 502, 503, 504):
                    raise
                print(f"[palavras] Sheets respondeu {cod}; nova tentativa em {espera}s")
                time.sleep(espera)

    def _le_planilha(self, base) -> dict[str, list[str]]:
        self._sh = self._tenta(self._abre().open_by_key, PLANILHA)
        linhas = self._tenta(self._sh.worksheet(ABA_LISTA).get_all_values)
        cab = [_n(x) for x in (linhas[0] if linhas else [])]
        ic, ip = cab.index("cliente"), cab.index("palavras chave")
        nomes = {_chave_cliente(c): c for c in base}
        out: dict[str, list[str]] = {}
        for r in linhas[1:]:
            if not r[ic].strip():
                continue
            c = nomes.get(_chave_cliente(r[ic]))
            if not c:
                self._anota(r[ic].strip(), "", "Cliente fora dos robôs",
                            "Cliente novo precisa ser cadastrado pela equipe de Dados.")
                continue
            vistos = {_partes(k) for k in out.setdefault(c, [])}
            for item in _divide(r[ip]):
                try:
                    kw, livre = le_item(item)
                except ValueError:
                    self._anota(c, item, "Não entendida",
                                "A palavra não entrou na busca. Conferir o texto entre parênteses.")
                    continue
                p = _partes(kw)
                if livre:
                    self._livres.add((c, p))
                if p not in vistos:
                    vistos.add(p)
                    out[c].append(kw)
        if not any(out.values()):
            raise ValueError("a aba veio vazia")
        return out

    def _le_cache(self) -> dict[str, list[str]]:
        try:
            with open(CACHE, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def _grava_cache(self, lista):
        with open(CACHE, "w", encoding="utf-8") as f:
            json.dump(lista, f, ensure_ascii=False)

    # ── palavra ampla demais ─────────────────────────────────────────────────
    def amplas(self, contagem: Counter) -> set[tuple[str, str]]:
        """contagem[(cliente, palavra)] = resultados da rodada. Devolve as
        palavras novas que passaram do limite, já anotadas como pausadas."""
        fora = set()
        for c, kws in self.lista.items():
            for kw in kws:
                p, q = _partes(kw), contagem.get((c, _rotulo(kw)), 0)
                if q <= self.limite or p in self._base.get(c, ()) or (c, p) in self._livres:
                    continue
                fora.add((c, _rotulo(kw)))
                print(f"::warning::{c}: '{_rotulo(kw)}' trouxe {q} resultados numa rodada e foi pausada.")
                self._anota(c, _por_extenso(kw), f"Pausada: {self.robo}",
                            f"Trouxe {q} resultados numa rodada, e o limite é {self.limite}. Trocar por uma "
                            "expressão mais específica, pôr uma condição ou escrever (sem limite) depois da palavra.")
        if fora:
            self.grava_historico()
        return fora

    def _pausadas(self) -> set[tuple[str, str]]:
        return {(r[1], _k(r[2])) for r in self._historico() if r[3] == f"Pausada: {self.robo}"}

    # ── histórico ────────────────────────────────────────────────────────────
    def _historico(self) -> list[list[str]]:
        if self._hist is None:
            self._hist = []
            if self._sh is not None:
                try:
                    v = self._tenta(self._sh.worksheet(ABA_HISTORICO).get_all_values)
                    self._hist = [(r + [""] * 5)[:5] for r in v[1:]]
                except Exception as e:
                    print(f"[palavras] não li a aba {ABA_HISTORICO}: {type(e).__name__}: {e}")
        return self._hist

    def _formata(self, ws):
        gelo = {"red": 0xF4 / 255, "green": 0xF3 / 255, "blue": 0xEF / 255}
        try:
            ws.format(f"A2:E{len(self._historico()) + 1}", {
                "backgroundColor": gelo, "verticalAlignment": "MIDDLE", "wrapStrategy": "WRAP",
                "horizontalAlignment": "LEFT",
                "textFormat": {"fontFamily": "Montserrat", "fontSize": 10, "bold": False,
                               "foregroundColor": {"red": 0, "green": 0, "blue": 0}}})
        except Exception as e:
            print(f"[palavras] histórico gravado sem formatação ({type(e).__name__}).")

    def _anota(self, cliente, palavra, situacao, obs):
        self._novos.append([datetime.now(_BRT).strftime("%d/%m/%Y %H:%M"), cliente, palavra, situacao, obs])

    def grava_historico(self):
        """Só o que ainda não está anotado: os três robôs leem a mesma lista, e o
        primeiro que vê a mudança registra."""
        if self._sh is None or not self._novos:
            self._novos = []
            return
        inclui = {"Incluída", "Retirada"}
        ultimo = {}
        for r in self._historico():
            ultimo[r[1], _k(r[2]), "lista" if r[3] in inclui else r[3]] = (r[3], r[4])
        linhas = []
        for r in self._novos:
            k = (r[1], _k(r[2]), "lista" if r[3] in inclui else r[3])
            if ultimo.get(k) == (r[3], r[4]) or (r[3].startswith("Pausada") and k in ultimo):
                continue
            ultimo[k] = (r[3], r[4])
            linhas.append(r)
            print("[palavras] " + " | ".join(x for x in r[1:] if x))
        self._novos = []
        if not linhas:
            return
        try:
            try:
                ws = self._sh.worksheet(ABA_HISTORICO)
            except Exception:
                ws = self._sh.add_worksheet(title=ABA_HISTORICO, rows=2, cols=5)
                ws.update(values=[CAB_HISTORICO], range_name="A1")
            # RAW: palavra como "10.216" não pode virar número
            self._tenta(ws.append_rows, linhas, value_input_option="RAW",
                        insert_data_option="INSERT_ROWS", table_range="A1:E1")
            self._historico().extend(linhas)
            self._formata(ws)
        except Exception as e:
            print(f"::warning::Não gravei a aba {ABA_HISTORICO}: {type(e).__name__}: {e}")
