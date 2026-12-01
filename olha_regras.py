"""Diagnóstico das regras da MegaEdu: só contagens e tamanhos, sem o texto delas."""
import collections
import dou_comum as C, megaedu_dou as M, inlabs
s = C.abre_planilha(M.SHEET_ID, "PLANILHA_MEGAEDU_DOU")
v = s.worksheet(M.ABA_REGRAS).get_all_values()
print("linhas", len(v) - 1, "colunas", len(v[0]))
cab = [c.strip() for c in v[0]]
for c in ("ID", "Tema", "Tipo", "Órgão", "Termos (basta um)", "Precisa ter também", "O que pega", "Ignorar se tiver", "Seção do DOU"):
    print("  coluna", c, c in cab, cab.index(c) if c in cab else "")
neutros = ["banana azul", "r 84 723 01", "a presidente do conselho no uso de suas atribuicoes", "paragrafo 2026 nao se aplica de e do ato"]
for k, r in enumerate(M.le_regras(s)):
    tam = [len(C.norm(t)) for t, _ in r.termos]
    amplos = [len(C.norm(t)) for t, rx in r.termos if any(rx.search(n) for n in neutros)]
    print(k, r.tipo, "secoes", sorted(r.secoes), "termos", len(tam), "menor", min(tam or [0]), "maior", max(tam or [0]), "AMPLOS(tam)", amplos,
          "cont", len(r.contexto), "so", len(r.contexto_so), "exig", len(r.exigidos), "exig amplos", sum(any(x.search(n) for n in neutros) for x in r.exigidos),
          "apagar", len(r.apagar), "excl", len(r.excluir), "cargo", r.cargo_rx is not None, "cargo curto", bool(r.cargo_rx and r.cargo_rx.match("banana azul")), "nome", r.nome_rx is not None, "prob", len(r.problemas))
