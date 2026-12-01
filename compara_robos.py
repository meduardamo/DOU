"""Comparação a seco: robôs lendo o INLABS x planilhas de um dia já lido do site.
Só lê planilha; não grava nem manda email. Imprime contagens e títulos do DOU."""
import collections, os
os.environ.pop("BREVO_API_KEY", None)
import gspread
def _bloqueia(*a, **k): raise SystemExit("gravação bloqueada no teste")
for n in ("insert_rows", "update", "resize", "batch_update", "append_rows", "update_cells", "add_rows"):
    if hasattr(gspread.Worksheet, n): setattr(gspread.Worksheet, n, _bloqueia)
for n in ("add_worksheet", "batch_update", "values_update"):
    if hasattr(gspread.Spreadsheet, n): setattr(gspread.Spreadsheet, n, _bloqueia)
import dou_comum as C, dou_unificado as U, megaedu_dou as M, transicao_dou as T, cargos_dou as G
from dou_comum import norm
DIA = "25-11-2026"; D = "25/11/2026"
def mostra(rot, l, n=12):
    print(f"   {rot}: {len(l)}")
    for x in l[:n]: print("      ", x)

print("##### REGULAR")
cont = U.raspa_dou(data=DIA)
sh = C.abre_planilha(os.environ["PLANILHA_CLIENTES"], "PLANILHA_CLIENTES")
por = U.procura_termos_clientes(cont)
geral = U.procura_termos(cont)
tab = {ws.title: ws.get_all_values() for ws in sh.worksheets() if ws.title in por or ws.title in U.CLIENT_KEYWORDS}
I = U.COLS_CLIENTE.index
novas = ja = 0; vel_tot = fora = 0
mais, menos, kwdif = collections.Counter(), collections.Counter(), 0
res = collections.Counter()
for cli, linhas in por.items():
    vals = tab.get(cli, [])
    ant = U._antigos(vals, U.COLS_CLIENTE, ["Palavra-chave", "Cliente"])
    velhas = [r + [""] * 12 for r in vals[1:] if r and r[0] == D and r[I("Seção")] in ("DO1", "DO2", "DO3")]
    chv = lambda r: (r[I("Seção")], norm(r[3]), norm(r[I("Conteúdo")])[:3000])
    kv, kn = {chv(r): r for r in velhas}, {chv(r): r for r in linhas}
    vel_tot += len(velhas); novas += len(linhas)
    for k, r in kn.items():
        if k in kv:
            ja += 1
            if r[2] != kv[k][2]: kwdif += 1
            a, b = r[I("Resumo")], kv[k][I("Resumo")]
            res["resumo igual" if a == b else "resumo 350 iguais" if norm(a)[:350] == norm(b)[:350] else "resumo dif"] += 1
            res["orgao igual" if r[I("Órgão")] == kv[k][I("Órgão")] else "orgao dif"] += 1
            res["titulo igual" if r[3] == kv[k][3] else "titulo dif"] += 1
            if norm(a)[:350] != norm(b)[:350]: print("   RESUMO DIF", a[:200], "<<>>", b[:200])
        else: mais[(r[I("Seção")], r[3], norm(r[I("Conteúdo")])[:90])] += 1
    for k, r in kv.items():
        if k not in kn: menos[(r[I("Seção")], r[3], norm(r[I("Conteúdo")])[:90])] += 1
    fora += sum(U._antigo(r[0], r[I("Seção")], r[3], r[I("Conteúdo")], (r[2] or "").strip(), (r[1] or "").strip()) in ant for r in linhas)
print(f"linhas INLABS {novas}; planilha {vel_tot}; em comum {ja}; palavra-chave diferente {kwdif}; barradas pela chave antiga {fora}", dict(res))
mostra("a mais", [f"{v}x {k}" for k, v in mais.items()], 40); mostra("a menos", [f"{v}x {k}" for k, v in menos.items()], 40)

print("##### GERAL")
v = C.abre_planilha(os.environ["PLANILHA"], "PLANILHA").worksheet("Página1").get_all_values()
g = {c: i for i, c in enumerate(U.COLS_GERAL)}
velhas = {(r[g["Seção"]], r[g["Palavra-chave"]], norm(r[g["Portaria"]]), norm(r[g["Conteúdo"]])[:3000]) for r in (x + [""] * 8 for x in v[1:]) if r[0] == D and r[g["Seção"]] in ("DO1", "DO2", "DO3")}
nov = {(i["secao"], p, norm(i["title"]), norm(i["content_page"])[:3000]) for p, l in (geral or {}).items() for i in l}
print("INLABS", len(nov), "planilha", len(velhas), "comum", len(nov & velhas))
mostra("a mais", sorted({(k[0], k[2], k[3][:90]) for k in nov - velhas}), 25); mostra("a menos", sorted({(k[0], k[2], k[3][:90]) for k in velhas - nov}), 25)

def dedic(nome, vals, achados, chave, dias):
    i = {c: k for k, c in enumerate(vals[0])}
    f = lambda a: (a["Data"], a["Seção"], norm(a["Ato"]), norm(a["Trecho"])[:200], *chave({**a, "Link": ""}))
    velhas = [{c: (r[k] if k < len(r) else "") for c, k in i.items()} for r in vals[1:] if r and r[i["Data"]] in dias]
    entra = C.separa_novos(vals, achados, chave)
    fk = {f(a) for a in achados}
    print(f"{nome}: achados INLABS {len(achados)}; linhas na planilha {len(velhas)}; entrariam {len(entra)}")
    mostra("entram", [(a["Data"], a["Seção"], a["Ato"], a["Trecho"][:160]) for a in entra], 20)
    mostra("na planilha e sem par", [(a["Data"], a["Seção"], a["Ato"], a["Trecho"][:160]) for a in velhas if f(a) not in fk], 20)

print("##### MEGAEDU")
s = C.abre_planilha(M.SHEET_ID, "PLANILHA_MEGAEDU_DOU"); regras = M.le_regras(s)
ach = M.varre(["24-11-2026", DIA], regras)
so = s if M.SHEET_ACHADOS == M.SHEET_ID else C.abre_planilha(M.SHEET_ACHADOS, "PLANILHA_MEGAEDU_ACHADOS")
dedic("MegaEdu 24 e 25", so.worksheet(M.ABA_ACHADOS).get_all_values(), ach, M._chave, {"24/11/2026", D})
print("##### TRANSICAO")
ach = T.varre(["24-11-2026", DIA])
dedic("Transição 24 e 25", C.abre_planilha(T.SHEET_ID, "PLANILHA_TRANSICAO").worksheet(T.ABA).get_all_values(), ach, T._chave, {"24/11/2026", D})
print("##### CARGOS")
for dia in ("24-11-2026", DIA):
    ach = G.procura_cargos(G.raspa_dou2_dia(dia, ["DO2", "DO2E"]))
    sc = G._gs_client().open_by_key(G.SHEET_ID); vals = G._get_first_worksheet(sc).get_all_values()
    ant = G._antigos(vals); i = {c: k for k, c in enumerate(vals[0])}; dd = dia.replace("-", "/")
    velhas = [{c: (r[k] if k < len(r) else "") for c, k in i.items()} for r in vals[1:] if r and r[i["Data"]] == dd]
    kn = {G._antigo(a) for a in ach}
    print(f"Cargos {dia}: achados INLABS {len(ach)}; planilha {len(velhas)}; barrados pela chave antiga {sum(G._antigo(a) in ant for a in ach)}")
    mostra("entram", [(a["Título"], a["Trecho"][:160]) for a in ach if G._antigo(a) not in ant], 15)
    mostra("na planilha e sem par", [(a["Título"], a["Trecho"][:160]) for a in velhas if G._antigo(a) not in kn], 15)
