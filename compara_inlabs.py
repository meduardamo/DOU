"""Teste: campos do INLABS x o que o robô gravou lendo o site. Só lê, não grava."""
import os, re, sys, json, zipfile, io, collections, difflib
import gspread
from bs4 import BeautifulSoup
import xml.etree.ElementTree as ET
from dou_comum import abre_planilha, norm

DIA = sys.argv[1]; D = "/".join(reversed(DIA.split("-")))
acts = {}
for sec in ("DO1","DO2","DO3","DO1E","DO2E","DO3E"):
    f = f"zips/{DIA}-{sec}.zip"
    if not os.path.exists(f): continue
    z = zipfile.ZipFile(f); by = collections.defaultdict(list)
    for n in z.namelist():
        if n.endswith(".xml"):
            a = ET.fromstring(z.read(n)).find("article")
            m = re.search(r"-(\d+)\.xml$", n)
            by[a.get("idMateria")].append((int(m.group(1)) if m else 0, a))
    for k, v in by.items():
        v.sort(key=lambda x: x[0]); a = v[0][1]
        html = "".join(x.findtext("body/Texto") or "" for _, x in v)
        acts[(sec, k)] = dict(sec=sec, id=k, tit=(a.findtext("body/Identifica") or "").strip(), name=a.get("name"),
            cat=a.get("artCategory"), tipo=a.get("artType"), html=html,
            txt=norm(BeautifulSoup(html, "html.parser").get_text(" ")))
print("atos", len(acts))
rows = {}
sh = abre_planilha(os.environ["PLANILHA_CLIENTES"], "PLANILHA_CLIENTES")
for ws in sh.worksheets():
    if ws.title.startswith("_"): continue
    v = ws.get_all_values()
    if not v or "Link" not in v[0]: continue
    i = {c: k for k, c in enumerate(v[0])}
    for r in v[1:]:
        if r and r[i["Data"]] == D:
            rows.setdefault(r[i["Link"]], {c: r[k] for c, k in i.items() if k < len(r)})
print("linhas distintas da planilha em", D, len(rows))
res = collections.Counter(); ex = collections.defaultdict(list)
for lk, r in rows.items():
    cand = [a for a in acts.values() if a["sec"] == r.get("Seção") and norm(a["tit"]) == norm(r["Portaria"])]
    alvo = norm(r["Conteúdo"])[:400]
    best = [a for a in cand if norm(r["Conteúdo"])[40:240] in a["txt"]] or ([a for a in acts.values() if a["sec"]==r.get("Seção") and norm(r["Conteúdo"])[40:240] in a["txt"]])
    if not best: res["sem par"] += 1; ex["sem par"].append((r.get("Seção"), r["Portaria"], r["Resumo"][:200])); continue
    a = best[0]; res["com par"] += 1
    if len(best) > 1: res["par ambiguo"] += 1
    res["titulo igual" if a["tit"] == r["Portaria"] else "titulo dif"] += 1
    if a["tit"] != r["Portaria"]: ex["titulo dif"].append((repr(a["tit"]), repr(r["Portaria"])))
    if a["cat"] != r.get("Órgão"): res["orgao dif"] += 1; ex["orgao dif"].append((a["cat"], r.get("Órgão")))
    else: res["orgao igual"] += 1
    s = BeautifulSoup(a["html"], "html.parser")
    ps = [p.get_text(" ", strip=True) for p in s.find_all(["p", "li"]) if p.name == "li" or not p.get("class") or {"identifica","ementa"} & set(p["class"])]
    c = re.sub(r"[ \t]+", " ", "\n\n".join(x for x in ps if x)).strip()
    n = len(r["Conteúdo"].rstrip("…"))
    ig = norm(c)[:len(norm(r["Conteúdo"].rstrip("…")))] == norm(r["Conteúdo"].rstrip("…"))
    res["conteudo igual" if ig else "conteudo dif"] += 1
    if not ig:
        x, y = norm(c), norm(r["Conteúdo"]); k = next((j for j, (p, q) in enumerate(zip(x, y)) if p != q), min(len(x), len(y)))
        ex["conteudo dif"].append((len(x), len(y), k, x[max(0,k-60):k+60], y[max(0,k-60):k+60]))
    full = norm(" ".join(p.get_text(" ", strip=True) for p in s.find_all("p") if not {"identifica","assina","cargo"} & set(p.get("class") or [])))
    rs = norm(r["Resumo"])
    res["resumo no texto: pos %s" % ("0" if full.startswith(rs[:120]) else "dentro" if rs[:120] in full else "nao")] += 1
    ex["resumo"].append((len(r["Resumo"]), r["Resumo"][:420], " <<>> ", s.get_text(" ")[:500], a["tipo"]))
print(dict(res))
for k in ("sem par", "titulo dif", "orgao dif", "conteudo dif", "resumo"):
    print("==", k, len(ex[k]))
    for e in ex[k][:10 if k != "resumo" else 12]: print("  ", e)
