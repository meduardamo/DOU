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
ach = M.varre(["23-11-2026", "24-11-2026", DIA], regras)
so = s if M.SHEET_ACHADOS == M.SHEET_ID else C.abre_planilha(M.SHEET_ACHADOS, "PLANILHA_MEGAEDU_ACHADOS")
dedic("MegaEdu 23 a 25", so.worksheet(M.ABA_ACHADOS).get_all_values(), ach, M._chave, {"23/11/2026", "24/11/2026", D})
import collections as _c
pos = {r.id: k for k, r in enumerate(regras)}
print("achados por posição da regra na aba", sorted(_c.Counter(pos[a["Regra"]] for a in ach).items()))
vals = so.worksheet(M.ABA_ACHADOS).get_all_values()
ent = C.separa_novos(vals, ach, M._chave)
print("entrariam por posição", sorted(_c.Counter(pos[a["Regra"]] for a in ent).items()))
for a in [x for x in ent if pos[x["Regra"]] < 27][:10]: print("  antiga:", a["Data"], a["Seção"], a["Ato"], "|", a["Trecho"][:120])
for p_ in sorted({pos[a["Regra"]] for a in ent if pos[a["Regra"]] >= 27}):
    l = [a for a in ent if pos[a["Regra"]] == p_]
    print("  nova posição", p_, len(l), _c.Counter(a["Seção"] for a in l), [a["Ato"][:60] for a in l[:4]])
