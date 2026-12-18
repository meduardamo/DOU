# -*- coding: utf-8 -*-
import os
import re
import json
import html
import time
import unicodedata
import gspread
from bs4 import BeautifulSoup
from datetime import datetime, timedelta
from collections import Counter

from google.oauth2.service_account import Credentials

from brevo_python import ApiClient, Configuration
from brevo_python.api.transactional_emails_api import TransactionalEmailsApi
from brevo_python.models.send_smtp_email import SendSmtpEmail
from brevo_python.rest import ApiException

# Timezone BR — evita raspar a data errada perto da meia-noite UTC.
try:
    from zoneinfo import ZoneInfo
except Exception:  # py<3.9
    from backports.zoneinfo import ZoneInfo  # type: ignore

TZ_BR = ZoneInfo("America/Sao_Paulo")
now_br = lambda: datetime.now(TZ_BR)


# ---------------------------------------------------------------------------
# Normalização
# ---------------------------------------------------------------------------

def _normalize(s: str) -> str:
    if s is None:
        return ""
    t = unicodedata.normalize("NFD", str(s))
    t = "".join(c for c in t if unicodedata.category(c) != "Mn")
    return t.lower()


def _normalize_ws(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", _normalize(s)).strip()


def _wholeword_pattern(phrase: str):
    toks = [t for t in _normalize_ws(phrase).split() if t]
    if not toks:
        return None
    return re.compile(r"\b" + r"\s+".join(map(re.escape, toks)) + r"\b")


# ---------------------------------------------------------------------------
# Padrões de exclusão
# ---------------------------------------------------------------------------

EXCLUDE_PATTERNS = [
    # CREF/CONFEF
    _wholeword_pattern("Conselho Regional de Educação Física"),
    _wholeword_pattern("Conselho Federal de Educação Física"),
    _wholeword_pattern("Conselho Regional de Educacao Fisica"),
    _wholeword_pattern("Conselho Federal de Educacao Fisica"),
    re.compile(r"\bCREF\b", re.I),
    re.compile(r"\bCONFEF\b", re.I),

    # CFMV/CRMV
    _wholeword_pattern("Conselho Federal de Medicina Veterinária"),
    _wholeword_pattern("Conselho Federal de Medicina Veterinaria"),
    _wholeword_pattern("Conselho Regional de Medicina Veterinária"),
    _wholeword_pattern("Conselho Regional de Medicina Veterinaria"),
    re.compile(r"\bCFMV\b", re.I),
    re.compile(r"\bCRMV\b", re.I),

    # Educação superior
    _wholeword_pattern("Educação Superior"),
    _wholeword_pattern("Educacao Superior"),
    _wholeword_pattern("Ensino Superior"),
    _wholeword_pattern("Instituição de Ensino Superior"),
    _wholeword_pattern("Instituicao de Ensino Superior"),
    re.compile(r"\bIES\b", re.I),
    _wholeword_pattern("E-MEC"),
    _wholeword_pattern("Autorização de curso"),
    _wholeword_pattern("Autorizacao de curso"),
    _wholeword_pattern("Reconhecimento de curso"),
    _wholeword_pattern("Renovação de reconhecimento"),
    _wholeword_pattern("Renovacao de reconhecimento"),

    # Acórdão
    _wholeword_pattern("Acórdão"),
    _wholeword_pattern("Acordao"),
    re.compile(r"\bac[oó]rd[aã]o\b", re.I),

    # Novo PAC
    _wholeword_pattern("Novo PAC"),
    _wholeword_pattern("Novo Programa de Aceleração do Crescimento"),
    _wholeword_pattern("Novo Programa de Aceleracao do Crescimento"),

    # Registro Especial
    _wholeword_pattern("Registro Especial"),
    re.compile(r"\bregesp\b", re.I),

    # Radiodifusão
    _wholeword_pattern("Radiodifusão"),
    _wholeword_pattern("Radiodifusao"),
    _wholeword_pattern("Serviço de Radiodifusão"),
    _wholeword_pattern("Servico de Radiodifusao"),
    _wholeword_pattern("Radiofrequências"),
    _wholeword_pattern("Radiofrequência"),
    _wholeword_pattern("Renovação de Outorga"),
    _wholeword_pattern("Renovacao de Outorga"),
    _wholeword_pattern("Retransmissão de Televisão"),
    _wholeword_pattern("Retransmissao de Televisao"),
    re.compile(r"\b(radiodifus[aã]o|rtv|retransmiss[aã]o|outorga|canal\s+\d+)\b", re.I),
]

# Os padroes abaixo rodam sobre o texto ja normalizado por _normalize_ws, que
# derruba acento e pontuacao. Por isso sao escritos em ASCII e sem acento:
# "licitacao", "processo n 123", "concessao".

# Licitacao, contratos e editais administrativos. Diferente dos demais
# bloqueios, valem tambem na Secao 3, que e onde esse tipo de ato aparece.
# Aqui ficam os cabecalhos que dizem o tipo do ato: valem no titulo+resumo e
# tambem no corpo da pagina, porque cada pagina do DOU e um ato so.
_LICITACAO_ATO_PATTERNS = [
    re.compile(r"\b(aviso|avisos) de licitac(ao|oes)\b"),
    re.compile(r"\b(aviso|avisos) de (pregao|concorrencia|dispensa|inexigibilidade|contratacao direta)\b"),
    re.compile(r"\b(edital|editais) (de )?licitac(ao|oes)\b"),
    re.compile(r"\bpregao (eletronico|presencial)\b"),
    # ata de registro de precos
    re.compile(r"\b(ata|atas) de (registro|registros) de precos?\b"),
    # editais de notificacao e de intimacao
    re.compile(r"\b(edital|editais) de (notificacao|notificacoes|intimacao|intimacoes)\b"),
    # extratos de contrato e de termo aditivo, no singular e no plural
    re.compile(r"\bextratos? de (contratos?|termos? aditivos?|convenios?|apostilamentos?)\b"),
    re.compile(r"\bextratos?\b.{0,80}\b(contratos?|termos? aditivos?|convenios?)\b"),
]

# Credenciamento sai quando a publicacao e o aviso, inclusive quando vem
# embrulhado em chamada publica. Checado antes da excecao do chamamento.
_CREDENCIAMENTO_REGEX = re.compile(
    r"\b(aviso|avisos) de credenciamento\b"
    r"|\bchamada publica\b.{0,40}\bcredenciamento\b"
    r"|\bcredenciamento\b.{0,40}\bchamada publica\b"
)

# Termos que sozinhos indicam licitacao no titulo+resumo, mas que no corpo da
# pagina podem ser so citacao (a Lei de Licitacoes aparece em ato normativo).
# Por isso ficam fora da checagem do conteudo.
_LICITACAO_TERMO_PATTERNS = [
    _wholeword_pattern("Licitação"),
    _wholeword_pattern("Licitatório"),
    _wholeword_pattern("Pregão"),
    _wholeword_pattern("Tomada de Preços"),
    _wholeword_pattern("Dispensa de Licitação"),
    _wholeword_pattern("Inexigibilidade"),
    _wholeword_pattern("Cotação eletrônica"),
    _wholeword_pattern("Aditamento"),
    _wholeword_pattern("Apostilamento"),
    _wholeword_pattern("Prorrogação de Prazo"),
    _wholeword_pattern("Prorrogação de Vigência"),
    _wholeword_pattern("Termo de Prorrogação"),
    _wholeword_pattern("Registro de Preços"),
    re.compile(r"\b(pregao|concorrencia|tomada de precos|inexigibilidade)\b"),
    re.compile(r"\b(prorrogacao|prorroga se|aditivo|apostilamento|vigencia)\b.{0,80}\b(contrato|convenio)\b"),
]

# Unica excecao dentro do bloco acima: edital de chamamento publico, que a
# equipe acompanha.
_CHAMAMENTO_PATTERNS = [
    _wholeword_pattern("Chamamento Público"),
    _wholeword_pattern("Chamamentos Públicos"),
    # o DOU publica chamamento do PNAE sob cabecalho de licitacao e as vezes
    # sem a palavra "publico"
    re.compile(r"\b(aviso|avisos|edital|editais) de chamamento\b"),
]

# Chamada pública é mais fraca: a mesma expressão aparece em aviso de
# credenciamento, que sai. Só segura a publicação quando não é credenciamento.
_CHAMADA_PUBLICA_PATTERNS = [
    re.compile(r"\b(aviso|avisos|edital|editais) de chamada publica\b"),
    re.compile(r"\bchamada publica\b.{0,80}\bagricultura familiar\b"),
]

# Publicacao de processo individual: ato que decide um caso especifico
# (cassacao de autorizacao, extincao de outorga) e cita o numero do processo.
_PROCESSO_NUM_REGEX = re.compile(r"\bprocessos?( administrativos?)?( sei)? n[o]? ?\d")

_ATO_INDIVIDUAL_PATTERNS = [
    re.compile(r"\bcassacao\b"),
    re.compile(r"\bpor cassacao\b"),
    re.compile(r"\bdeclarar? extint[ao]\b"),
    re.compile(r"\bextincao d[ae] (autorizacao|outorga|permissao|concessao)\b"),
    re.compile(r"\b(autorizacao|outorga) outorgada a\b"),
    re.compile(r"\barquivamento do processo\b"),
]

# Temas que o monitoramento nao acompanha. Valem em todas as secoes, mas so no
# titulo+resumo: no corpo de um ato relevante esses termos podem aparecer de
# passagem (uma norma de energia cita unidade geradora, uma de pessoal da saude
# cita gratificacao).
_TEMAS_FORA_PATTERNS = [
    # portaria de pessoal ligada a universidade / instituto federal
    re.compile(
        r"\b(nomear|nomeia|nomeacao|designar|designa|designacao|exonerar|exonera|exoneracao|"
        r"dispensar|dispensa|remocao|remover|redistribuicao|redistribuir|lotacao|substituto eventual)\b"
        r".{0,120}\b(universidade|universidades|instituto federal|institutos federais|reitoria|pro reitoria|campus)\b"
    ),
    re.compile(
        r"\b(universidade|universidades|instituto federal|institutos federais|reitoria|pro reitoria|campus)\b"
        r".{0,120}\b(nomear|nomeia|nomeacao|designar|designa|designacao|exonerar|exonera|exoneracao|"
        r"dispensar|dispensa|remocao|remover|redistribuicao|redistribuir|lotacao)\b"
    ),
    re.compile(r"\bprogressao funcional\b"),
    re.compile(r"\bretribuicao por titulacao\b"),

    # atos de servidores pesquisadores
    re.compile(r"\bpesquisador(a|es|as)? (visitante|bolsista|colaborador|colaboradora)\b"),
    re.compile(r"\bbolsa de produtividade em pesquisa\b"),
    re.compile(
        r"\bpesquisador(a|es|as)?\b.{0,80}\b(bolsa|bolsista|designacao|nomeacao|concessao|"
        r"afastamento|contratacao|dispensa|exoneracao)\b"
    ),
    re.compile(
        r"\b(bolsa|bolsista|designacao|nomeacao|concessao|afastamento|contratacao)\b"
        r".{0,80}\bpesquisador(a|es|as)?\b"
    ),

    # concessao de rodovia federal
    re.compile(r"\bconcessao (da |de |do )?rodovi\w*"),
    re.compile(r"\brodovia federal\b.{0,120}\b(aditivo|concessao|contrato|concessionaria)\b"),
    re.compile(r"\b(aditivo|contrato) de concessao\b.{0,120}\brodovi\w*"),

    # concessao de gratificacao
    re.compile(r"\b(concede|conceder|concedida|concedido|concessao)\b.{0,80}\bgratificacao\b"),
    re.compile(r"\bgratificacao\b.{0,80}\b(concede|conceder|concedida|concedido|concessao)\b"),
    re.compile(r"\bgratificacao de desempenho\b"),
    re.compile(r"\bgratificacao por encargo de curso\b"),

    # operacao comercial e liberacao de unidade geradora
    re.compile(r"\bunidades? geradoras?\b"),
    re.compile(r"\boperacao comercial\b.{0,120}\b(usina|central geradora|uhe|ute|eol|ufv|pch|aerogerador)\b"),
    re.compile(r"\b(usina|central geradora|uhe|ute|eol|ufv|pch|aerogerador)\b.{0,120}\boperacao comercial\b"),
]

# Mesmos temas, mas em formulacoes que identificam o tipo do ato. Estes valem
# tambem no corpo da pagina.
_TEMAS_FORA_ATO_PATTERNS = [
    # classificacao indicativa de filmes e obras audiovisuais
    re.compile(r"\bclassificacao (indicativa|etaria)\b"),
    re.compile(r"\bclassifica\w*\b.{0,80}\b(obra audiovisual|obras audiovisuais|filme|filmes|jogo eletronico|jogos eletronicos)\b"),
    re.compile(r"\b(obra audiovisual|obras audiovisuais|diversao publica|diversoes publicas)\b.{0,80}\bclassifica\w*\b"),

    # retificacao de criterios de processo seletivo
    re.compile(r"\bretifica\w*\b.{0,120}\bprocesso seletivo\b"),
    re.compile(r"\bprocesso seletivo\b.{0,120}\bretifica\w*\b"),

    # autorizacao individual para explorar servicos de telecomunicacoes
    re.compile(r"\bautorizac(ao|oes)\b.{0,150}\bexplorar servicos? de telecomunicacoes\b"),
    re.compile(r"\bexplorar servicos? de telecomunicacoes\b.{0,150}\bautorizac(ao|oes)\b"),
    re.compile(r"\b(expedicao de|expedir|extincao de|extinguir|cassacao de|cassar) autorizac(ao|oes)\b"),
]


_CNE_PATTERNS = [
    _wholeword_pattern("Conselho Nacional de Educação"),
    _wholeword_pattern("Conselho Nacional de Educacao"),
    re.compile(r"\bCNE\b", re.I),
]

_CES_PATTERNS = [
    _wholeword_pattern("Câmara de Educação Superior"),
    _wholeword_pattern("Camara de Educacao Superior"),
    re.compile(r"\bCES\b", re.I),
]

_DECISAO_CASE_REGEX = re.compile(
    r"\b("
    r"defiro|indefiro|deferido|indeferido|homologo|homologar|"
    r"recredencio|recredenciar|credencio|credenciar|"
    r"credenciado|recredenciado|"
    r"nego\s+provimento|dou\s+provimento"
    r")\b",
    re.I,
)

_PROF_RH_PATTERNS = [
    re.compile(
        r"\b(contratac(?:a|ã)o|admiss(?:a|ã)o|nomeac(?:a|ã)o|designac(?:a|ã)o|convocac(?:a|ã)o|posse|exonerac(?:a|ã)o|dispensa)\b.*\bprofessor(?:a)?\b",
        re.I,
    ),
    re.compile(
        r"\bprofessor(?:a)?\b.*\b(contratac(?:a|ã)o|admiss(?:a|ã)o|nomeac(?:a|ã)o|designac(?:a|ã)o|convocac(?:a|ã)o|posse|exonerac(?:a|ã)o|dispensa)\b",
        re.I,
    ),
    re.compile(r"\b(processo\s+seletivo|selec(?:a|ã)o\s+simplificada|concurso\s+p[uú]blico)\b.*\bprofessor(?:a)?\b", re.I),
    re.compile(r"\bprofessor(?:a)?\b.*\b(processo\s+seletivo|selec(?:a|ã)o\s+simplificada|concurso\s+p[uú]blico)\b", re.I),
    re.compile(r"\bprofessor\s+(substituto|tempor[aá]rio|visitante)\b", re.I),
]

# novo bloqueio: aposentadoria/pensão/vacância/exoneração a pedido
_APOSENT_PATTERNS = [
    # aposentadoria — qualquer menção já é suficientemente específica
    re.compile(r"\baposenta[cç][aã]o\b", re.I),
    re.compile(r"\baposentadori[ao]\b", re.I),
    re.compile(r"\baposentad[oa]\b", re.I),

    # pensão — só bloqueia quando é claramente ato de pessoal
    re.compile(r"\bpens[aã]o\s+por\s+morte\b", re.I),
    re.compile(r"\bpens[aã]o\s+vitalícia\b", re.I),
    re.compile(r"\bpens[aã]o\s+vitalicia\b", re.I),
    re.compile(r"\binstitu[ií].*\bpens[aã]o\b", re.I),
    re.compile(r"\bconcede.*\bpens[aã]o\b", re.I),

    # vacância — só bloqueia quando ligada explicitamente a cargo/emprego
    re.compile(r"\bvac[aâ]ncia\s+do\s+cargo\b", re.I),
    re.compile(r"\bdeclara\s+vac[aâ]ncia\b", re.I),

    # exoneração a pedido — específico o suficiente
    re.compile(r"\bexonera[cç][aã]o\s+a\s+pedido\b", re.I),
]

_ATO_EMPRESA_EXCLUDE_TERMS = [
    "ato declaratorio executivo",
    "registro especial",
    "regesp",
    "defis",
    "srrf",
    "drf",
    "cnpj",
    "ncm",
    "engarrafador",
    "estabelecimentos comerciais atacadistas",
    "cooperativas de produtores",
    "delegacia da receita federal",
]

_ATO_EMPRESA_DECISAO_REGEX = re.compile(
    r"\b("
    r"concede|conceder|defiro|indefiro|deferido|indeferido|"
    r"autoriza|autorizar|homologo|homologar|"
    r"credencio|credenciar|recredencio|recredenciar|"
    r"reconheco|reconhecer|aprovo|aprovar|"
    r"torna\s+publico\s+o\s+resultado"
    r")\b.*\b("
    r"registro\s+especial|regesp"
    r")\b",
    re.I,
)

_BEBIDAS_EXCLUDE_TERMS = [
    "ato declaratorio executivo",
    "registro especial",
    "declara a inscricao",
    "concede o registro",
    "drf", "srrf", "defis", "efi2vit", "regesp",
    "delegacia da receita federal",
    "cnpj", "ncm",
    "engarrafador",
    "marcas comerciais",
    "atualiza as marcas",
]

_BEBIDAS_WHITELIST_TERMS = [
    "lei", "decreto", "projeto de lei",
    "consulta publica", "audiencia publica",
    "campanha", "advertencia",
    "rotulagem", "publicidade", "propaganda",
    "tributacao", "aliquota",
    "saude publica",
    "controle de consumo", "controle de oferta",
    "pontos de venda",
    "seguranca viaria", "alcool e direcao",
    "monitoramento",
]

_IDEC_IRRELEVANT_PATTERNS = [
    re.compile(
        r"\bexped(?:ir|icao\s+de)\s+autorizacao\b.*\bcpf\b.*\bexplorar\s+servicos?\b",
        re.I,
    ),
    re.compile(
        r"\bexped(?:ir|icao\s+de)\s+autorizacao\b.*\bpessoa\s+fisica\b.*\bexplorar\s+servicos?\b",
        re.I,
    ),
    re.compile(
        r"\bexped(?:ir|icao\s+de)\s+autorizacao\b.*\bexplorar\s+servicos?\s+de\s+telecomunicacoes\s+de\s+interesse\s+restrito\b",
        re.I,
    ),
    re.compile(
        r"\breclamacao\s+individual\b.*\b(aneel|anatel|anpd|anvisa|ans|agencia\s+nacional)\b",
        re.I,
    ),
    re.compile(
        r"\bextincao\s+de\s+autorizac(?:ao|oes)\b.*\bservicos?\s+de\s+telecomunicacoes\s+de\s+interesse\s+restrito\b",
        re.I,
    ),
]


def _has_any(text_norm: str, patterns) -> bool:
    return any(p and p.search(text_norm) for p in patterns)


def _is_licitacao_irrelevante(nt: str, apenas_ato: bool = False) -> bool:
    # Chamamento público é a exceção e continua entrando, inclusive quando o
    # chamamento é feito por credenciamento (caso comum no PNAE).
    if _has_any(nt, _CHAMAMENTO_PATTERNS):
        return False
    # Fora daí, aviso de credenciamento sai mesmo vestido de chamada pública.
    if _CREDENCIAMENTO_REGEX.search(nt):
        return True
    if _has_any(nt, _CHAMADA_PUBLICA_PATTERNS):
        return False
    if _has_any(nt, _LICITACAO_ATO_PATTERNS):
        return True
    return not apenas_ato and _has_any(nt, _LICITACAO_TERMO_PATTERNS)


def _is_processo_individual(nt: str) -> bool:
    # Só bloqueia quando o número do processo vem junto de um ato que decide um
    # caso específico. "Processo nº" sozinho aparece em publicação normativa.
    if not _PROCESSO_NUM_REGEX.search(nt):
        return False
    return _has_any(nt, _ATO_INDIVIDUAL_PATTERNS)


def _is_fora_de_escopo(text: str, apenas_ato: bool = False) -> bool:
    """Licitação/contrato, processo individual e temas que não acompanhamos.

    Vale em todas as seções, inclusive na Seção 3. Com apenas_ato=True usa só
    os padrões que identificam o tipo do ato, para rodar sobre o conteúdo
    baixado sem derrubar publicação relevante que cita o termo de passagem.
    """
    if not text:
        return False
    nt = _normalize_ws(text)

    if _is_licitacao_irrelevante(nt, apenas_ato=apenas_ato):
        return True
    if _is_processo_individual(nt):
        return True
    if _has_any(nt, _TEMAS_FORA_ATO_PATTERNS):
        return True
    return not apenas_ato and _has_any(nt, _TEMAS_FORA_PATTERNS)


# Despacho do ministro que homologa parecer do Conselho Pleno ou da Camara de
# Educacao Basica do CNE e norma geral, nao decisao de caso. O da Camara de
# Educacao Superior (credenciamento de IES) continua barrado pela regra CNE+CES.
_HOMOLOGA_PARECER_CNE_REGEX = re.compile(r"\bhomologo\b.{0,40}\bparecer cne (cp|ceb)\b")


_OUTORGA_NOME = re.compile(r"\b(?:superintendencia|gerencia|gerente|superintendente)\s+de\s+outorgas?\b(?:\s+e\s+recursos\s+a\s+prestacao)?")
_ACORDAO_PALAVRA = re.compile(r"\bacordao\b")
_ACORDAO_POLITICA = re.compile(
    r"\bcg\s+fust\b|\bconselho\s+gestor\s+do\s+(?:fust|fundo\s+de\s+universalizacao)\b"
    r"|\bconselho\s+diretor\s+da\s+anatel\b|\bagencia\s+nacional\s+de\s+telecomunicacoes\b"
)
_ACORDAO_ANATEL = re.compile(r"\banatel\b|\bagencia\s+nacional\s+de\s+telecomunicacoes\b")
_ACORDAO_ANATEL_TEMA = re.compile(r"\bescolas?\b|\bconsulta\s+publica\b|\bregulamento\b")


def _is_blocked(text: str) -> bool:
    if not text:
        return False
    nt = _normalize_ws(text)

    # Nome de unidade não é assunto: "Superintendência de Outorga e Recursos à
    # Prestação" assina consulta pública da Anatel e casava com "outorga".
    nt_lista = _OUTORGA_NOME.sub(" ", nt)
    # Acórdão de colegiado que decide política (Conselho Gestor do Fust, Anatel
    # sobre escola, consulta pública ou regulamento) não é acórdão de caso.
    if _ACORDAO_POLITICA.search(nt_lista) and (
            not _ACORDAO_ANATEL.search(nt_lista) or _ACORDAO_ANATEL_TEMA.search(nt_lista)):
        nt_lista = _ACORDAO_PALAVRA.sub(" ", nt_lista)

    for pat in EXCLUDE_PATTERNS:
        if pat and pat.search(nt_lista):
            return True

    # aplica o novo bloqueio aqui
    for pat in _APOSENT_PATTERNS:
        if pat and pat.search(nt):
            return True

    if _has_any(nt, _CNE_PATTERNS) and _has_any(nt, _CES_PATTERNS):
        return True

    if _DECISAO_CASE_REGEX.search(nt) and not _HOMOLOGA_PARECER_CNE_REGEX.search(nt):
        return True

    for pat in _PROF_RH_PATTERNS:
        if pat.search(nt):
            return True

    return False


def _is_bebidas_ato_irrelevante(texto_bruto: str) -> bool:
    nt = _normalize_ws(texto_bruto)
    if any(t in nt for t in _BEBIDAS_WHITELIST_TERMS):
        return False
    if any(t in nt for t in _BEBIDAS_EXCLUDE_TERMS):
        return True
    return False


# Termos de ato de empresa (CNPJ, NCM, DRF...). Em despacho, RE, decisão, ato
# declaratório e extrato valem no texto inteiro, como antes. Em norma
# (portaria, resolução que não é RE, lei, decreto, edital que não é citação)
# só valem no título e no resumo, onde o ato nomeia a empresa: no texto
# inteiro derrubavam norma que só cita CNPJ numa tabela ou na regra de adesão.
# Auditoria de 07 a 14/12/2026: edital da eleição do Conanda, Portaria
# MMulheres 180 (Protocolo Mulheres e Emergências Climáticas), inquérito do
# MPDFT sobre GLP-1, bolsas de residência da SGTES.
_ATO_EMPRESA_EXCLUDE_PATS = [
    re.compile(r"\b" + r"\s+".join(map(re.escape, _normalize_ws(t).split())) + r"(?:s|\d+\w*)?\b")
    for t in _ATO_EMPRESA_EXCLUDE_TERMS
]
_TITULO_NORMA = re.compile(
    r"^(?:portarias?|resolucao(?!\s+re\b)|resolucoes(?!\s+re\b)|leis?|decretos?|medida\s+provisoria|"
    r"instrucao\s+normativa|editais|edital|protocolo|convenios?\s+icms)\b"
)
# Ato de um estabelecimento ou lista de bolsistas segue barrado como antes
# (CEBAS, habilitação de estabelecimento, bolsas de residência, Reidi).
_EMPRESA_CASO = re.compile(
    r"\bcebas\b|\bhabilita\w*\s+(?:o\s+)?estabelecimentos?\b|\bbolsas?\s+(?:de|para)\s+(?:a\s+)?residencia\b|\bcertificacao\s+de\s+entidades?\s+beneficentes?\b|\bconcorreram\s+as\s+bolsas\b|\breidi\b|\bdecreto\s+n\s*6\s+144\b"
)
_EDITAL_CASO = re.compile(r"\b(?:citad[oa]s?|notificad[oa]s?|intimad[oa]s?|citacao|notificacao|intimacao)\b")


def _is_ato_decisao_empresa_irrelevante(texto_bruto: str, titulo: str = "", resumo: str = "") -> bool:
    nt = _normalize_ws(texto_bruto)
    if _ATO_EMPRESA_DECISAO_REGEX.search(nt):
        return True
    tr = _normalize_ws(f"{titulo} {resumo}")
    if any(p.search(tr) for p in _ATO_EMPRESA_EXCLUDE_PATS):
        return True
    if _EMPRESA_CASO.search(tr) and any(p.search(nt) for p in _ATO_EMPRESA_EXCLUDE_PATS):
        return True
    t = _normalize_ws(titulo)
    if titulo and _TITULO_NORMA.search(t) and not (t.startswith("edita") and _EDITAL_CASO.search(tr)):
        return False
    return any(p.search(nt) for p in _ATO_EMPRESA_EXCLUDE_PATS)


def _is_idec_irrelevante(texto_bruto: str) -> bool:
    nt = _normalize_ws(texto_bruto)
    return any(p.search(nt) for p in _IDEC_IRRELEVANT_PATTERNS)


# ---------------------------------------------------------------------------
# Download de conteúdo
# ---------------------------------------------------------------------------

CONTEUDO_MAX = int(os.getenv("DOU_CONTEUDO_MAX", "49500"))
_CONTENT_CACHE: dict[str, str] = {}

_FALHAS_CONTEUDO: set[str] = set()  # links de atos que não abriram na rodada


def avisa_atos_faltando() -> None:
    """Aviso na página da rodada no GitHub quando algum ato não abriu: nele só
    o título e o resumo foram conferidos."""
    if _FALHAS_CONTEUDO:
        print(f"::warning::{len(_FALHAS_CONTEUDO)} atos do DOU não abriram; só título e resumo conferidos.")


def _baixar_conteudo_pagina(url: str) -> str:
    if not url:
        return ""
    if url in _CONTENT_CACHE:
        return _CONTENT_CACHE[url]
    import inlabs
    # Texto do XML do INLABS lido nesta rodada (desde 01/12/2026 não se abre a
    # página do ato no in.gov.br).
    if url not in inlabs.TEXTOS:
        print(f"[conteudo] sem texto do INLABS para {url}")
        _FALHAS_CONTEUDO.add(url)
        return ""
    # O XML não tem a classe dou-paragraph: parágrafo comum vem sem classe.
    s = BeautifulSoup(f'<div class="texto-dou">{inlabs.TEXTOS[url]}</div>', "html.parser")
    for p in s.find_all("p"):
        if not p.get("class"):
            p["class"] = ["dou-paragraph"]
    page_text = str(s)

    try:
        soup = BeautifulSoup(page_text, "html.parser")
        for t in soup(["script", "style", "noscript"]):
            t.decompose()

        bloco = (
            soup.select_one("article#materia div.texto-dou")
            or soup.select_one("div.texto-dou")
        )
        if bloco:
            ps = []
            for p in bloco.find_all(["p", "li"]):
                cls = set(p.get("class") or [])
                if {"dou-paragraph", "identifica", "ementa"} & cls or p.name == "li":
                    txt = p.get_text(" ", strip=True)
                    if txt:
                        ps.append(txt)
            if ps:
                txt = "\n\n".join(ps)
                txt = re.sub(r"[ \t]+", " ", txt).strip()
                if CONTEUDO_MAX and len(txt) > CONTEUDO_MAX:
                    txt = txt[:CONTEUDO_MAX] + "…"
                _CONTENT_CACHE[url] = txt
                return txt

        sels = [
            "div.single-content", "div.article-content", "article",
            "div#content-core", "div#content", "section#content",
        ]
        textos = []
        for sel in sels:
            el = soup.select_one(sel)
            if not el:
                continue
            ps = [p.get_text(" ", strip=True) for p in el.find_all(["p", "li"]) if p.get_text(strip=True)]
            textos.append("\n\n".join(ps) if len(ps) >= 2 else el.get_text(" ", strip=True))

        txt = max(textos, key=len) if textos else soup.get_text(" ", strip=True)
        txt = re.sub(r"[ \t]+", " ", txt).strip()
        if CONTEUDO_MAX and len(txt) > CONTEUDO_MAX:
            txt = txt[:CONTEUDO_MAX] + "…"
        _CONTENT_CACHE[url] = txt
        return txt
    except Exception as e:
        print(f"[conteudo] falha ao parsear {url}: {e}")
        return ""


# ---------------------------------------------------------------------------
# Raspagem — edição regular e extra
# ---------------------------------------------------------------------------

_SECOES_FALTANDO: list[str] = []  # seções que não abriram na última leitura


def _raspa_secoes(data: str, secoes: list[str], campo_secao: str = "secao") -> dict | None:
    # Leitura pelo dou_comum.edicoes: seção fora do ar (502) não derruba a
    # rodada e, com DOU_ESPERA_MIN (regular.yml), é tentada de novo a cada
    # 10 min antes de seguir para o alinhamento e o email.
    from dou_comum import edicoes

    global _SECOES_FALTANDO
    lidas, faltou = edicoes([(data, s) for s in secoes])
    _SECOES_FALTANDO = [s for _d, s in faltou]
    combined: dict[str, list] = {"jsonArray": []}
    for sec in secoes:
        arr = lidas.get((data, sec))
        if arr is None:
            continue
        for it in arr:
            it[campo_secao] = sec
        combined["jsonArray"].extend(arr)
        print(f"[{sec}] itens: {len(arr)}")

    if combined["jsonArray"]:
        print(f"Total coletado: {len(combined['jsonArray'])} itens")
        return combined

    print(f"Nenhum item encontrado nas seções: {secoes}")
    return None


def raspa_dou(data: str | None = None, secoes: list[str] | None = None) -> dict | None:
    if data is None:
        data = now_br().strftime("%d-%m-%Y")
    if secoes is None:
        secoes = [s.strip() for s in (os.getenv("DOU_SECOES") or "DO1,DO2,DO3").split(",") if s.strip()]
    secoes = [s.upper() for s in secoes]
    print(f"Raspando edição regular — {data} — seções: {', '.join(secoes)}")
    return _raspa_secoes(data, secoes, campo_secao="secao")


def raspa_dou_extra(data: str | None = None, secoes: list[str] | None = None) -> dict | None:
    if data is None:
        data = now_br().strftime("%d-%m-%Y")
    if secoes is None:
        secoes = [s.strip() for s in (os.getenv("DOU_EXTRA_SECOES") or "DO1E,DO2E,DO3E").split(",") if s.strip()]
    secoes = [s.upper() for s in secoes]
    print(f"Raspando edição EXTRA — {data} — seções: {', '.join(secoes)}")
    return _raspa_secoes(data, secoes, campo_secao="secao")


# ---------------------------------------------------------------------------
# Palavras-chave gerais
# ---------------------------------------------------------------------------

# Na Seção 3, uma palavra-chave sozinha gera muito ruído. Por isso, tanto no
# monitor geral quanto no monitor por cliente, a publicação só entra quando
# também contém um termo típico dessa seção.
TERMOS_SECAO_3 = [
    "edital", "editais",
    "consulta pública", "consultas públicas",
    "chamamento público", "chamamentos públicos",
    "credenciamento", "credenciamentos",
    "seleção pública", "seleções públicas",
    # Projeto do governo com organismo internacional (InovaSAN, MDS/ABC/PMA,
    # 10/12/2026). "Acordo de cooperação" sozinho soltaria dezenas de ACT de rotina.
    "cooperação técnica internacional",
]
_PATTERNS_SECAO_3 = [
    (termo, _wholeword_pattern(termo)) for termo in TERMOS_SECAO_3
]


PALAVRAS_GERAIS = [
    "Infância", "Criança", "Infantil", "Infâncias", "Crianças",
    "Educação", "Ensino", "Escolaridade",
    "Plano Nacional da Educação", "PNE", "Educacional",
    "Alfabetização", "Letramento",
    "Saúde", "Telessaúde", "Telemedicina",
    "Digital", "Digitais", "Prontuário",
    "Programa Saúde na Escola", "PSE",
    "Psicosocial", "Mental", "Saúde Mental", "Dados para a Saúde", "Morte Evitável",
    "Doenças Crônicas Não Transmissíveis", "Rotulagem de Bebidas Alcoólicas",
    "Educação em Saúde", "Bebidas Alcoólicas", "Imposto Seletivo",
    "Rotulagem de Alimentos", "Alimentos Ultraprocessados",
    "Publicidade Infantil", "Publicidade de Alimentos Ultraprocessados",
    "Tributação de Bebidas Alcoólicas", "Alíquota de Bebidas Alcoólicas",
    "Cigarro Eletrônico", "Controle de Tabaco", "Violência Doméstica",
    "Exposição a Fatores de Risco", "Departamento de Saúde Mental",
    "Hipertensão Arterial", "Alimentação Escolar", "PNAE", "Agora Tem Especialistas",
    "Alfabetização na Idade Certa", "Criança Alfabetizada", "Meta de Alfabetização",
    "Programa Criança Alfabetizada", "Pacto pela Alfabetização",
    "Recomposição das Aprendizagens em Alfabetização",
    "Alfabetização Matemática", "Analfabetismo Matemático",
    "Recomposição das Aprendizagens em Matemática",
    "Política Nacional de Matemática", "Saeb Matemática", "Ideb Matemática", "BNCC Matemática",
    "OBMEP", "Olimpíada Brasileira de Matemática das Escolas Públicas", "PNLD Matemática",
]
_PATTERNS_GERAL = [(kw, _wholeword_pattern(kw)) for kw in PALAVRAS_GERAIS]


def procura_termos(conteudo_raspado: dict | None, campo_secao: str = "secao") -> dict | None:
    if not conteudo_raspado or "jsonArray" not in conteudo_raspado:
        print("Nenhum conteúdo para analisar (geral).")
        return None

    URL_BASE = "https://www.in.gov.br/en/web/dou/-/"
    resultados_por_palavra: dict[str, list] = {kw: [] for kw in PALAVRAS_GERAIS}
    algum = False

    for r in conteudo_raspado["jsonArray"]:
        titulo = r.get("title", "Título não disponível")
        resumo = r.get("content", "")
        link = r.get("link") or URL_BASE + (r.get("urlTitle", "") or "")
        data_pub = (r.get("pubDate", "") or "")[:10]
        secao = (r.get(campo_secao, "") or "").strip().upper()
        eh_secao_3 = secao in {"DO3", "DO3E"}

        # Na Seção 3, "chamamento público" deixa de ser motivo de exclusão e
        # passa a ser parte do filtro de relevância. O resto do bloco de
        # licitação/contrato continua valendo lá, via _is_fora_de_escopo.
        if _is_fora_de_escopo(titulo + " " + resumo):
            continue

        if not eh_secao_3 and _is_blocked(titulo + " " + resumo):
            continue

        # Gate barato no título+resumo: o termo-âncora da Seção 3 continua
        # exigido aqui, para não baixar conteúdo à toa fora de edital/seleção.
        titulo_resumo_norm = _normalize_ws(titulo + " " + resumo)

        if eh_secao_3 and not any(
            pat and pat.search(titulo_resumo_norm) for _termo, pat in _PATTERNS_SECAO_3
        ):
            continue

        # Busca a palavra-chave no conteúdo COMPLETO (título + resumo + corpo).
        conteudo_pagina = _baixar_conteudo_pagina(link) if r.get("link") or r.get("urlTitle") else ""

        # O título+resumo do DOU muitas vezes não diz que tipo de ato é; o
        # corpo da página diz. Cada página é um ato só, então repetir o filtro
        # aqui não arrasta publicação relevante junto.
        if _is_fora_de_escopo(f"{titulo}\n{resumo}\n{conteudo_pagina or ''}", apenas_ato=True):
            continue

        texto_norm = _normalize_ws(f"{titulo} {resumo} {conteudo_pagina or ''}")

        for palavra, patt in _PATTERNS_GERAL:
            if not (patt and patt.search(texto_norm)):
                continue

            if palavra.strip().lower() == "bebidas alcoólicas":
                if _is_bebidas_ato_irrelevante(f"{titulo}\n{resumo}\n{conteudo_pagina or ''}"):
                    continue

            if _is_ato_decisao_empresa_irrelevante(f"{titulo}\n{resumo}\n{conteudo_pagina or ''}", titulo, resumo):
                continue

            resultados_por_palavra[palavra].append({
                "date": data_pub,
                "title": titulo,
                "href": link,
                "abstract": resumo,
                "content_page": conteudo_pagina or "",
                "secao": secao,
            })
            algum = True

    if not algum:
        print("Nenhum resultado encontrado (geral).")
        return None

    print("Palavras-chave gerais encontradas.")
    return resultados_por_palavra


# ---------------------------------------------------------------------------
# Palavras-chave por cliente
# ---------------------------------------------------------------------------

# Quem manda nas palavras-chave é a planilha "Eixo | Escopo e palavras-chave dos
# clientes", lida a cada rodada (palavras_planilha.py). Este bloco diz quais são os
# clientes e o tema de cada um, e é a reserva se a planilha não abrir.
CLIENT_THEME_DATA = """
ISG|Educação|tempo integral; fundeb; ensino técnico profissionalizante; educação profissional e tecnológica; ensino médio [exceto em: exame nacional do ensino médio]; infraestrutura escolar; ensino fundamental integral; plano nacional de educação; programa pé-de-meia; pneerq; conselho nacional de educação; pdde; sne; sistema nacional de educação; celular nas escolas; conselhos de educação; educação domiciliar; ensino domiciliar; homeschooling; política nacional de alfabetização; compromisso nacional criança alfabetizada; criança alfabetizada; políticas de alfabetização; meta de alfabetização; alfabetização estruturada; saeb; sistema de avaliação da educação básica; ideb; índice de desenvolvimento da educação básica; evasão escolar; FNDE [com: obra | obras | construção | construções | construída | construídas | construído | construídos | construir | reforma | reformas | ampliação | ampliações | infraestrutura | financiamento | tempo integral | educação integral]; fundo nacional de desenvolvimento da educação [com: obra | obras | construção | construções | construída | construídas | construído | construídos | construir | reforma | reformas | ampliação | ampliações | infraestrutura | financiamento | tempo integral | educação integral]
IU|Educação|recomposição da aprendizagem; recomposição das aprendizagens; recomposição de aprendizagens; educação em tempo integral; fundeb; educação e equidade; educação profissional e tecnológica; ensino técnico profissionalizante; gestão educacional; diretores escolares; magistério; valorização dos profissionais da educação; ensino médio [exceto em: exame nacional do ensino médio]; adaptações de escolas; infraestrutura escolar; educação ambiental [sem: animal | animais]; climatização nas escolas; plano nacional de educação; pdde; programa pé de meia; saeb; sistema de avaliação da educação básica; ideb; índice de desenvolvimento da educação básica; conselho nacional de educação; vaat; vaar; secretaria estadual de educação; celular nas escolas; ead; escolas conectadas; educação conectada; lei nº 14.172; FNDE [com: obra | obras | construção | construções | construída | construídas | construído | construídos | construir | reforma | reformas | ampliação | ampliações | infraestrutura | financiamento | tempo integral | educação integral]; fundo nacional de desenvolvimento da educação [com: obra | obras | construção | construções | construída | construídas | construído | construídos | construir | reforma | reformas | ampliação | ampliações | infraestrutura | financiamento | tempo integral | educação integral]; conectividade [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]; internet [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]; banda larga [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]; eventos climáticos extremos [com: escola | escolas | escolar | escolares | ensino | aulas]
REMS|Esportes|esporte e desenvolvimento social; esporte e educação; esporte e equidade; esporte educacional; esporte comunitário; esporte de participação; esporte de base; esporte amador; esporte e saúde; esporte para toda a vida; esporte feminino; futebol feminino; paradesporto; paralímpico; paralimpismo; pessoa com deficiência no esporte; plano nacional de esporte; plano nacional do esporte; sistema nacional de esporte; sistema nacional do esporte; política nacional do esporte; conselho nacional de esporte; lei de incentivo ao esporte; incentivo ao esporte; incentivos fiscais ao esporte; lei nº 11.438; lei complementar nº 222; lei geral do esporte; fundo nacional do esporte; fundesporte; bolsa atleta; políticas públicas de esporte; prática esportiva; práticas esportivas; atividade física; atividades físicas; atividades esportivas; universidade federal do esporte; universidade do esporte; semana nacional do esporte; fórum legislativo do esporte; inclusão social por meio do esporte
FMCSV|Primeira infância|primeira infância; 1ª infância; primeiríssima infância; educação infantil; creche; creches; pré-escola; pré-escolas; materno-infantil; criança alfabetizada; política nacional de alfabetização; meta de alfabetização; políticas de alfabetização; alfabetização estruturada; fundeb; vaar; vaat; financiamento da educação básica; plano nacional de educação; homeschooling; educação domiciliar; licença-maternidade; salário-maternidade; salário maternidade; licença-paternidade; salário-paternidade; paternidade; parentalidade positiva; licença parentalidade; bolsa família; política nacional de cuidados; gestante; gestantes; pré-natal; parto; puerpério; neonatal; recém-nascido; recém-nascidos; prematuro; prematuros; bebês; amamentação; aleitamento materno; mortalidade infantil; desenvolvimento infantil; fórmula infantil; calendário infantil; orçamento da criança; fundos dos direitos da criança; criança feliz; visitação domiciliar
IEPS|Saúde|sus; sistema único de saúde; equidade em saúde; atenção primária à saúde; vigilância epidemiológica; planos de saúde; caps; seguros de saúde; desigualdades sociais; organização do sus; políticas públicas em saúde; governança do sus; regionalização em saúde; população negra em saúde; população negra; saúde indígena; saúde da pessoa idosa; envelhecimento ativo; saúde da criança; saúde do adolescente; saúde da mulher; saúde do homem; saúde da pessoa com deficiência; saúde da população lgbtqia+; financiamento da saúde; emendas e orçamento da saúde; emendas parlamentares; ministério da saúde; trabalhadores e profissionais de saúde; força de trabalho em saúde; política de recursos humanos em saúde; formação profissional de saúde; cuidados primários em saúde; agentes comunitários de saúde; enfermagem; mais médicos; agora tem especialistas; residência médica; emergências climáticas e ambientais em saúde; emergências climáticas; mudanças ambientais; saúde ambiental; políticas climáticas; vigilância em saúde; vigilância sanitária; epidemiológica; emergência em saúde; saúde suplementar; planos populares; anvisa; ans; cartões e administradoras de benefícios em saúde; economia solidária em saúde mental; pessoa em situação de rua; população em situação de rua; saúde mental; transtornos mentais; fiscalização de comunidades terapêuticas; comunidades terapêuticas; rede de atenção psicossocial; raps; unidades de acolhimento; assistência multiprofissional; centros de convivência; cannabis; canabidiol; tratamento terapêutico; desinstitucionalização; manicômios; hospitais de custódia; saúde mental na infância; comunidades escolares; protagonismo juvenil; dependência química; automutilação; ludopatia; apostas; bets; jogos de azar; transtorno do jogo; capacitação em saúde mental; intervenções terapêuticas em saúde mental; internet e redes sociais na saúde mental; surto psicótico
Umane|Saúde|sus; sistema único de saúde; atenção primária à saúde; atenção primária; cuidados primários em saúde; mais médicos; equidade em saúde; organização do sus; políticas públicas em saúde; governança do sus; regionalização em saúde; população negra em saúde; saúde indígena; saúde da criança; saúde do adolescente; saúde da mulher; saúde do homem; saúde da população lgbtqia+; envelhecimento ativo; financiamento da saúde; emendas e orçamento da saúde; ações e serviços públicos de saúde; trabalhadores e profissionais de saúde; força de trabalho em saúde; política de recursos humanos em saúde; formação profissional de saúde; emergências climáticas e ambientais em saúde; emergências climáticas; mudanças ambientais; saúde ambiental; políticas climáticas; emergência em saúde; conass; conasems; diabetes; doenças cardiovasculares; cardiovasculares; acidente vascular cerebral; obesidade; tirzepatida; glp-1; ultraprocessados; gestante; gestantes; parto; pré-natal; materno-infantil; materno infantil; mortalidade materna; telessaúde; saúde digital
Cactus|Saúde|saúde mental; saúde mental para meninas; saúde mental para juventude; saúde mental para mulheres; pse; programa saúde na escola; eca digital; rede de atenção psicossocial; raps; caps; centros de atenção psicossocial; atenção psicossocial; bullying; cyberbullying; automutilação; prevenção do suicídio; transtorno mental; transtornos mentais; atendimento psicológico; comunidades terapêuticas; 10.216; 14.819
Vital Strategies|Saúde|dados para a saúde; morte evitável; doenças crônicas não transmissíveis; rotulagem de bebidas alcoólicas; educação em saúde; bebidas alcoólicas; imposto seletivo; rotulagem de alimentos; rotulagem nutricional; alimentos ultraprocessados; publicidade infantil; publicidade de alimentos ultraprocessados; tributação de bebidas alcoólicas; alíquota de bebidas alcoólicas; bebidas açucaradas; cigarro eletrônico; cigarros eletrônicos; controle de tabaco; tabaco; produtos fumígenos; dispositivos eletrônicos para fumar; metanol; exposição a fatores de risco; hipertensão arterial; saúde digital; diagnóstico precoce do câncer; inteligência artificial na saúde; inteligência artificial na área da saúde; violência contra mulheres; feminicídio; medidas protetivas de urgência; monitoramento eletrônico; avaliação de risco; monitoramento de agressores; segurança viária; acidentes de trânsito; embriaguez; qualidade do ar; poluição do ar; poluição atmosférica; saúde mental de crianças; saúde mental infantojuvenil; saúde mental infantil; saúde mental de adolescentes; saúde mental na infância; automutilação; prevenção do suicídio; violência contra crianças; violência contra a criança; violência sexual contra crianças; castigo físico; violência doméstica [com: prevenção | medida protetiva | medidas protetivas | monitoramento | avaliação de risco | dados | cadastro | campanha | campanhas | arma de fogo | armas de fogo | inteligência artificial | acolhimento | atendimento | reeducação | proteção]
ASBAI|Saúde|alergia e imunologia; asbai; doenças imunoalérgicas; alergistas; imunologistas; alergia; alergias; alérgicas; alergologia; imunologia; estratégia saúde da família; esf; residência médica; bolsas de residência; titulação médica; cnrm; comissão mista de especialidades; sgtes; saes; saps; pcdt; svsa; tabela sus; linhas de cuidado; referência e contrarreferência; anafilaxia; choque anafilático; angioedema; adrenalina autoinjetável; epinefrina autoinjetável; epinefrina; autoinjetor; caneta de adrenalina; epipen; pl 85/2024; pl 793/2024; asma; rinite; alergia alimentar; dermatite atópica; urticária crônica; imunodeficiências; erros inatos da imunidade; imunobiológico; imunização; vacina; doenças raras; doença rara; incorporação tecnológica; assistência farmacêutica; registro sanitário; regulação sanitária; inovação em saúde; ciência, tecnologia e inovação em saúde; acesso a tecnologias em saúde
Infinis|Primeira infância|primeira infância; conanda; criança; estatuto da criança e do adolescente; infinis; saúde mental; raps; violência contra crianças; violência psicológica; saúde indígena; plano nacional de enfrentamento da violência contra crianças e adolescentes; protagonismo juvenil; coalizão brasileira pelo fim da violência contra crianças e adolescentes; violência sexual contra crianças; pesquisa nacional de saúde mental; adolescente; insegurança alimentar; orçamento primeira infância; saúde mental indígena; crianças e adolescentes; automutilação; ECA Digital; exploração sexual de crianças; 13.019; ultraprocessados; bullying; conselhos tutelares; 13.431; maioridade penal; imputabilidade penal; sinase; socioeducativo; socioeducativa; medida socioeducativa; medidas socioeducativas
UNFPA|Saúde|casamento de menores; casamento de menores de 16 anos; idade mínima para casamento; nulidade do casamento; anulabilidade do casamento; união estável de menores; união estável adolescente; capacidade civil para casamento; prevenção ao casamento infantil; erradicação do casamento infantil; diretrizes para prevenção do casamento infantil; proteção de meninas adolescentes; enfrentamento das uniões informais precoces; prevenção de uniões envolvendo crianças e adolescentes; casamento infantil; casamento de adolescentes; casamento ou união; união conjugal; menor de 14; menores de 14
Coletivo Feminista|Direitos reprodutivos|direitos reprodutivos; aborto; aborto legal; nascituro; gestação acima de 22 semanas; interrupção legal da gestação; interrupção da gestação; resolução 258 conanda; conanda; vida por nascer; vida desde a concepção; desde a concepção; criança por nascer; infanticídio; feticídio; assistolia fetal; medicamento abortivo; misoprostol; citotec; cytotec; mifepristona; ventre; assassinato de bebês; luto parental; síndrome pós aborto; síndrome pós-aborto; gravidez; violência sexual contra mulheres; violência sexual contra meninas; autonomia reprodutiva; planejamento reprodutivo; contracepção; objeção de consciência; escusa de consciência; natimorto; gravidez decorrente de estupro; gravidez infantil; gravidez na infância; maternidade forçada; gestação decorrente de estupro; menina mãe; menina-mãe; caderneta brasileira da gestante; caderneta da gestante; pessoas que gestam; 12.845; contraceptivo; contraceptivos; anticoncepcional; saúde reprodutiva; violência obstétrica; direitos sexuais
IDEC|Saúde|defesa do consumidor; ação civil pública; sac; ultraprocessados; codex alimentarius; gordura trans; adoçantes; edulcorantes; rotulagem de alimentos; transgênicos; organismos geneticamente modificados; ogms; marketing e publicidade de alimentos; comunicação mercadológica; bebidas açucaradas; refrigerante; programa nacional de alimentação escolar; pnae; educação alimentar e nutricional; agrotóxicos; pesticidas; defensivos fitossanitários; tributação de alimentos não saudáveis; desertos alimentares; desperdício de alimentos; direito humano à alimentação; plástico; gestão de resíduos; economia circular; greenwashing; energia elétrica; encargos tarifários; subsídios na tarifa de energia; descontos na tarifa de energia; energia pré-paga; abertura do mercado de energia para consumidor cativo; mercado livre de energia; qualidade do serviço de energia; serviço de energia; tarifa social de energia elétrica; geração térmica; combustíveis fósseis; transição energética; descarbonização da matriz elétrica; acordo de paris; objetivos do desenvolvimento sustentável; reestruturação do setor de energia; reforma do setor elétrico; modernização do setor elétrico; universalização do acesso à energia; geração distribuída; carvão mineral; painel solar; crédito imobiliário; crédito consignado; publicidade de crédito; cartão de crédito; pagamento de fatura; parcelamento com e sem juros; cartões pré-pagos; programas de fidelidade; cheque especial; taxa de juros; contrato de crédito; endividamento de jovens; crédito estudantil; endividamento de idosos; crédito por meio de aplicativos; abertura e movimentação de conta bancária; cobrança de serviços sem autorização; cadastro positivo; contratação de serviços bancários com imposição de seguros e títulos de capitalização; acessibilidade aos canais de serviços bancários; serviços bancários; caixa eletrônico; internet banking; aplicativos móveis; contratação de pacotes de contas bancárias; acesso à informação em caso de negativa de crédito; plano de saúde; saúde suplementar; antimicrobianos; patentes; licença compulsória; preços de medicamentos; complexo econômico-industrial da saúde; saúde digital; prontuário eletrônico; rede nacional de dados em saúde; rnds; datasus; proteção de dados pessoais; telessaúde; telecomunicações; internet; tv por assinatura; serviço de acesso condicionado; telefonia móvel; telefonia fixa; tv digital; lei geral de proteção de dados; autoridade nacional de proteção de dados; reconhecimento facial; lei geral de telecomunicações; bens reversíveis; fundo de universalização dos serviços de telecomunicações; provedores de acesso; franquia de dados; franquia de internet; marco civil da internet; neutralidade de rede; zero rating; privacidade; regulação de plataformas digitais; dados biométricos; vazamento de dados; telemarketing; serviço de valor adicionado; segurança alimentar; insegurança alimentar; planos de saúde; planos privados de assistência à saúde; 9.656; 8.078; superendividamento; direito ao reparo; redata; datacenter; data center; imposto seletivo; ECA Digital; Estatuto Digital da Criança e do Adolescente; 13.709; 12.965; conta de desenvolvimento energético; alimentação escolar; licenciamento compulsório; agrotóxico; rotulagem nutricional; rotulagem frontal; suplementos alimentares
MegaEdu|Educação|fust; fundo de universalização dos serviços de telecomunicações; lei nº 9.998; escolas conectadas; educação conectada; conectividade nas escolas; conectividade em escolas; conectividade significativa; lei nº 14.172; plano nacional de inclusão digital; leilão do 5g; infraestrutura escolar; conectividade [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]; internet [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]; banda larga [com: escola | escolas | escolar | escolares | estudante | estudantes | aluno | alunos | ensino | professor | professores]
Desiderata|Saúde|obesidade infantil; obesidade infantojuvenil; obesidade infanto-juvenil; obesidade na adolescência; obesidade em crianças; obesidade em adolescentes; prevenção da obesidade; sobrepeso infantil; sobrepeso e obesidade; bebidas açucaradas; bebidas ultraprocessadas; refrigerantes; açúcares; alimentação saudável; alimentação adequada e saudável; ambiente alimentar; ambientes alimentares; ultraprocessado; ultraprocessados; gôndolas de supermercados; rotulagem frontal; informação nutricional; rotulagem de alimentos; alimentação escolar; alimentação nas escolas; pnae; merenda escolar; segurança alimentar e nutricional; alimentação hospitalar; alimentação em hospitais; alimentação de pacientes; hospitais federais; hospitais universitários federais; departamento de gestão hospitalar; guia alimentar para a população brasileira
""".strip()


def _parse_client_keywords(text: str) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        cliente, _tema, kws = [x.strip() for x in line.split("|", 2)]
        out.setdefault(cliente, [])
        for kw in [k.strip() for k in kws.split(";") if k.strip()]:
            if kw not in out[cliente]:
                out[cliente].append(kw)
    return out


CLIENT_KEYWORDS = _parse_client_keywords(CLIENT_THEME_DATA)

# Regra de palavra junto, escrita na própria lista de palavras-chave (igual nos três robôs):
#   "fnde [com: obras | reforma]"            só conta se o texto tiver também um dos termos
#   "educação ambiental [sem: animal | animais]"  não conta se o texto tiver um dos termos
#   "ensino médio [exceto em: exame nacional do ensino médio]"  não conta a ocorrência dentro do trecho
# O rótulo gravado na planilha é só a palavra (sem a regra).
_RX_REGRA_KW = re.compile(r"^(.*?)\s*\[\s*(com|sem|exceto em)\s*:\s*(.*?)\s*\]\s*$", re.IGNORECASE)


def _separar_regra(kw: str):
    m = _RX_REGRA_KW.match(kw.strip())
    if not m:
        return kw.strip(), None, []
    termos = [t.strip() for t in m.group(3).split("|") if t.strip()]
    return m.group(1).strip(), m.group(2).lower(), termos


def _casa_kw(pat, regra, termos, texto: str) -> bool:
    if regra == "exceto em":
        for t in termos:
            texto = t.sub(" ", texto)
        return bool(pat.search(texto))
    if not pat.search(texto):
        return False
    if regra == "com":
        return any(t.search(texto) for t in termos)
    if regra == "sem":
        return not any(t.search(texto) for t in termos)
    return True


def _monta_padroes(palavras: dict[str, list[str]]) -> list[tuple]:
    padroes = []
    for cli, kws in palavras.items():
        for kw in kws:
            base, regra, termos = _separar_regra(kw)
            pat = _wholeword_pattern(base)
            if pat:
                padroes.append((pat, cli, base, regra,
                                [t for t in map(_wholeword_pattern, termos) if t]))
    return padroes


CLIENT_PATTERNS: list[tuple] = _monta_padroes(CLIENT_KEYWORDS)
_PALAVRAS = None  # palavras_planilha.Palavras, depois de lida a planilha


def carrega_palavras() -> None:
    """Troca a lista do código pela da planilha, uma vez por rodada."""
    global CLIENT_KEYWORDS, CLIENT_PATTERNS, _PALAVRAS
    if _PALAVRAS is not None:
        return
    from palavras_planilha import Palavras
    _PALAVRAS = Palavras(CLIENT_THEME_DATA, "DOU", _gs_client_from_env)
    CLIENT_KEYWORDS = _parse_client_keywords(_PALAVRAS.bloco)
    CLIENT_PATTERNS = _monta_padroes(CLIENT_KEYWORDS)


# Trechos apagados do texto antes de procurar uma palavra-chave específica.
# "magistério" é nome de carreira federal (Lei 12.772) e aparece em todo ato
# de pessoal de universidade e instituto federal; medido de 27/07 a 28/10/2026,
# 3.053 casamentos com IU, todos ruído. O nome da carreira sai; "magistério"
# em qualquer outro contexto (piso, valorização) continua casando.
# Rotina administrativa que nunca alinha com cliente, reconhecida pelo título e
# pelo resumo, antes de baixar o ato. Medido em 16/11/2026 nas abas de cliente
# (06/08 a 16/11, 9.241 atos por link, 1.295 alinhados para algum cliente):
# as sete regras juntas tiram 5.284 dos 7.946 atos de ruído e tocam 47
# alinhados, todos lidos e de rotina (afastamento para evento, designação de
# coordenador de curso, cessão de servidor). Só para a busca por cliente.
_ROTINA_ASSINANTE = re.compile(
    r"^(?:o|a)\s+(?:"
    r"(?:vice\s+|pro\s+)?reitora?\b"                                   # 3.426 / 17
    r"|decan[oa]\b"
    r"|subsecretari[oa]\s+de\s+assuntos\s+administrativos\b"          # 259 / 6
    r"|presidente\s+do\s+fundo\s+nacional\s+de\s+desenvolvimento\s+da\s+educacao\b"  # 138 / 0
    r")"
)
_ROTINA_GESTAO_PESSOAS = re.compile(r"^(?:o|a)\s+[a-z ]{0,80}?\bgestao\s+de\s+pessoas\b")  # 801 / 3
_ROTINA_AFASTAMENTO = re.compile(r"\bautoriza\w*\s+(?:o\s+)?afastamento\s+do\s+pais\b")   # +155 / 19
_ROTINA_EDITAL_DOCENTE = re.compile(                                                     # +85 / 1
    r"\bprofessora?\s+(?:substitut[oa]|visitante)\b"
    r"|\bconcurso\s+publico\s+de\s+provas\s+e\s+titulos\s+para\s+(?:o\s+)?(?:provimento\s+de\s+)?"
    r"(?:cargos?\s+)?(?:de\s+)?professor"
)
# Designação para colegiado (Comitê Nacional de Prevenção, conselhos) alinhou
# com Umane e Infinis: portaria de pessoal e afastamento que citem colegiado ficam.
_ROTINA_COLEGIADO = re.compile(
    r"\b(?:comite|conselho|comissao|grupo\s+de\s+trabalho|grupo\s+permanente|"
    r"camara\s+tecnica|forum|conanda|cnas|cns)\b"
)


# Compra de alimentos para merenda ou PAA por prefeitura, governo estadual ou
# escola federal (chamada pública da agricultura familiar, dispensa, resultado,
# suspensão). É rotina de compra, sem política. Decisão dela em 14/12/2026;
# em dezembro eram 16 linhas na Desiderata, 5 no IDEC e algumas no Infinis.
# Resolução do FNDE, regra do PNAE e conselho de alimentação escolar seguem.
_COMPRA_ALIMENTO = re.compile(
    r"\bagricultura\s+familiar\b|\bagricultores?\s+familiares?\b"
    r"|\bgeneros\s+alimenticios\b|\baquisicao\s+de\s+alimentos\b"
)
_COMPRA_FORMA = re.compile(
    r"\bchamada\s+publica\b|\bchamamento\s+publico\b|\bdispensa\b|\bjulgamento\b|\baquisicao\b"
)
_COMPRADOR_FEDERAL = re.compile(r"\binstituto\s+federal\b|\buniversidade\b|\bcolegio\b|\bescola\b")


def _is_compra_alimento_local(titulo: str, resumo: str, orgao: str, secao: str) -> bool:
    if secao not in {"DO3", "DO3E"}:
        return False
    tr = _normalize_ws(f"{titulo} {resumo}")
    if not (_COMPRA_ALIMENTO.search(tr) and _COMPRA_FORMA.search(tr)):
        return False
    org = _normalize_ws(orgao)
    return not org.startswith("ministerio") or bool(_COMPRADOR_FEDERAL.search(org))


def _is_rotina_administrativa(titulo: str, resumo: str) -> bool:
    t = _normalize_ws(titulo)
    r = _normalize_ws(resumo)
    if t and r.startswith(t):
        r = r[len(t):].strip()   # o resumo do DOU começa repetindo o título
    if _ROTINA_ASSINANTE.search(r) or _ROTINA_GESTAO_PESSOAS.search(r[:140]):
        return True
    colegiado = bool(_ROTINA_COLEGIADO.search(f"{t} {r}"))
    if t.startswith("portaria de pessoal") and not colegiado:                 # 940 / ~20
        return True
    if _ROTINA_AFASTAMENTO.search(r[:400]) and not colegiado:
        return True
    if (t.startswith("edital") and _ROTINA_EDITAL_DOCENTE.search(r[:500])
            and "formacao continuada" not in r[:500]):
        return True
    return False


_TRECHOS_IGNORADOS_POR_KW = {
    "magistério": re.compile(
        r"\bmagisterio\s+(?:"
        # O resumo do DOU vem cortado ("magistério superi…", "magistério s…").
        r"s(?:u(?:p(?:e(?:r(?:i(?:o(?:r)?)?)?)?)?)?)?"
        r"|do\s+ensino\s+basico(?:\s+tecnico\s+e\s+tecnologico|\s+federal|\s+dos\s+ex\s+territorios)?"
        r"|federal"
        r"|militar|do\s+exercito|da\s+marinha|da\s+aeronautica"
        r")\b"
    ),
    # Regime de trabalho de professor e servidor (40 horas, dedicação
    # exclusiva, afastamento). Medido em 16/11/2026 na aba ISG: tira 180 de
    # 185 linhas de ruído e 2 de 23 alinhadas (editais de concurso docente).
    "tempo integral": re.compile(
        r"\bregime\s+de\s+(?:trabalho\s+(?:de|em)\s+)?tempo\s+integral\b"
        r"|\bhoras\s+semanais\s+em\s+tempo\s+integral\b"
        r"|\bquarenta\s+(?:horas\s+)?em\s+tempo\s+integral\b"
        r"|\btempo\s+integral\s+(?:com|sem)\s+dedicacao\s+exclusiva\b"
        r"|\bafastamento\s+em\s+tempo\s+integral\b"
    ),
    # Cota de seleção ("egressos do ensino médio", "ter cursado o ensino
    # médio em escola pública"), nome de diretoria de instituto federal e
    # curso técnico citado em designação de função (FUC/FCC/CD). Medido em
    # 16/11/2026: IU 188 -> 104 de ruído sem perder alinhada; ISG 175 -> 96,
    # perde 2 designações de instituto federal. "Conclusão do ensino médio" e
    # "ensino médio completo" ficaram de fora: derrubavam decreto e portarias
    # alinhadas.
    "ensino médio": re.compile(
        r"\begressos?\s+do\s+ensino\s+medio\b"
        r"|\bcursado\s+(?:integralmente\s+)?o\s+ensino\s+medio\b"
        r"|\b(?:diretoria|departamento|coordenacao|coordenadoria)\s+de\s+ensino\s+medio\s+e\s+tecnico\b"
        r"|\b(?:integrado|subsequente)\s+ao\s+ensino\s+medio(?=\s+(?:fuc|fcc|fg|cd|codigo|do\s+campus)\b)"
    ),
    # Só expressões que nunca vinham em linha alinhada (IDEC, 16/11/2026:
    # 743 -> 601 de ruído, 0 alinhada perdida). "Na internet" solto ficou de
    # fora: tiraria 80 de 127 alinhadas (resolução da ANS, consulta pública
    # da Anatel e do CMN que só casaram por citar o site).
    # 14/12/2026: "por meio da internet", "sítio na internet" e afins (edital
    # de pós-graduação, concurso e seleção, que satisfaziam o [com: ensino]).
    # Auditoria de 07 a 14/12: tira 37 entradas, nenhuma Relevante.
    "internet": re.compile(
        r"\bsistemas\s+para\s+internet\b"
        r"|\bcarf\s+na\s+internet\b"
        r"|\batas?\s+na\s+internet\b"
        r"|\b(?:por\s+meio\s+da|pela|via)\s+internet\b"
        r"|\b(?:sitio|site|pagina|endereco)\s+(?:eletronico\s+|oficial\s+)?(?:na|da)\s+internet\b"
        r"|\bna\s+internet\s+(?:no|nos)\s+(?:endereco|sitio|site)s?\b"
    ),
    # Forma de pagamento de taxa (editais do TCU pelo PagTesouro, anuidade de
    # conselho). 14/12/2026: tira 10 entradas do IDEC, todas Rotina.
    "cartão de crédito": re.compile(
        r"\b(?:pix|boleto|pagtesouro)\b.{0,60}\bcartao\s+de\s+credito\b"
        r"|\bcartao\s+de\s+credito\b.{0,20}\b(?:pix|boleto)\b"
    ),
    # Nome do departamento da Funasa que assina ato de pessoal.
    "saúde ambiental": re.compile(r"\bdepartamento\s+de\s+saude\s+ambiental\b"),
    # Atendimento especial a candidata gestante em edital de concurso.
    "gestantes": re.compile(
        r"\b(?:candidat[oa]s?)\b.{0,40}\bgestantes?\b"
        r"|\bgestantes?\b.{0,40}\b(?:atendimento\s+especial|realizacao\s+da\s+prova)\b"
    ),
    # Número solto (resolução de saneante da Anvisa); a Lei 10.216 continua.
    "10.216": re.compile(r"(?<!\blei\s)(?<!\blei\sn\s)\b10\s+216\b"),
}


def procura_termos_clientes(conteudo_raspado: dict | None, campo_secao: str = "secao") -> dict[str, list]:
    if not conteudo_raspado or "jsonArray" not in conteudo_raspado:
        print("Nenhum conteúdo para analisar (clientes).")
        return {}

    URL_BASE = "https://www.in.gov.br/en/web/dou/-/"
    agreg: dict[tuple, dict] = {}

    for r in conteudo_raspado["jsonArray"]:
        titulo = r.get("title", "Título não disponível")
        resumo = r.get("content", "")
        link = r.get("link") or URL_BASE + (r.get("urlTitle", "") or "")
        data_pub = (r.get("pubDate", "") or "")[:10]
        secao = (r.get(campo_secao, "") or "").strip().upper()
        eh_secao_3 = secao in {"DO3", "DO3E"}

        if not link:
            continue
        # Mesma regra do monitor geral: licitação/contrato, processo
        # individual e temas fora de escopo saem em qualquer seção.
        if _is_fora_de_escopo(titulo + " " + resumo):
            continue

        if not eh_secao_3 and _is_blocked(titulo + " " + resumo):
            continue

        if _is_rotina_administrativa(titulo, resumo):
            continue

        if _is_compra_alimento_local(titulo, resumo, r.get("hierarchyStr", "") or "", secao):
            continue

        titulo_resumo_norm = _normalize_ws(titulo + " " + resumo)

        if eh_secao_3 and not any(
            pat and pat.search(titulo_resumo_norm) for _termo, pat in _PATTERNS_SECAO_3
        ):
            continue

        # Busca as keywords do cliente no conteúdo COMPLETO (título + resumo + corpo).
        conteudo_pagina = _baixar_conteudo_pagina(link) if r.get("link") or r.get("urlTitle") else ""

        if _is_fora_de_escopo(f"{titulo}\n{resumo}\n{conteudo_pagina or ''}", apenas_ato=True):
            continue

        texto_norm = _normalize_ws(f"{titulo} {resumo} {conteudo_pagina or ''}")

        hits = []
        for pat, cliente, kw, regra, termos in CLIENT_PATTERNS:
            texto_kw = texto_norm
            ignorar = _TRECHOS_IGNORADOS_POR_KW.get(kw.strip().lower())
            if ignorar:
                texto_kw = ignorar.sub(" ", texto_norm)
            if not _casa_kw(pat, regra, termos, texto_kw):
                continue
            hits.append((cliente, kw))

        if not hits:
            continue

        alltxt = f"{titulo}\n{resumo}\n{conteudo_pagina or ''}"

        if any(kw.strip().lower() == "bebidas alcoólicas" for _, kw in hits):
            if _is_bebidas_ato_irrelevante(alltxt):
                continue

        if _is_ato_decisao_empresa_irrelevante(alltxt, titulo, resumo):
            continue

        for cliente, kw in hits:
            if cliente == "IDEC" and _is_idec_irrelevante(alltxt):
                continue
            key = (cliente, link)
            if key not in agreg:
                agreg[key] = {
                    "date": data_pub,
                    "cliente": cliente,
                    "kws": set(),
                    "title": titulo,
                    "href": link,
                    "abstract": resumo,
                    "content_page": conteudo_pagina or "",
                    "secao": secao,
                    "orgao": (r.get("hierarchyStr", "") or "").strip(),
                }
            agreg[key]["kws"].add(kw)

    # Palavra nova na planilha que trouxe resultado demais: sai desta rodada e
    # fica pausada. O ato que também casou com outra palavra do cliente continua.
    if _PALAVRAS is not None:
        amplas = _PALAVRAS.amplas(Counter((c, kw) for (c, _l), d in agreg.items() for kw in d["kws"]))
        for chave, d in list(agreg.items()):
            d["kws"] = {kw for kw in d["kws"] if (chave[0], kw) not in amplas}
            if not d["kws"]:
                del agreg[chave]

    por_cliente: dict[str, list] = {c: [] for c in CLIENT_KEYWORDS}
    for (_cli, _href), d in agreg.items():
        kws_join = "; ".join(sorted(d["kws"], key=lambda x: _normalize_ws(x)))
        por_cliente[d["cliente"]].append([
            d["date"],
            d["cliente"],
            kws_join,
            d["title"],
            d["href"],
            d["abstract"],
            d["content_page"],
            "",
            "",
            d["secao"],
            d["orgao"],
        ])

    return por_cliente


# ---------------------------------------------------------------------------
# Google Sheets
# ---------------------------------------------------------------------------

def _gs_client_from_env():
    raw = os.getenv("GOOGLE_APPLICATION_CREDENTIALS_JSON")
    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    if not raw:
        jf = "credentials.json"
        if os.path.exists(jf):
            creds = Credentials.from_service_account_file(jf, scopes=scopes)
            return gspread.authorize(creds)
        raise RuntimeError("Secret GOOGLE_APPLICATION_CREDENTIALS_JSON não encontrado.")
    info = json.loads(raw)
    if "private_key" in info and "\\n" in info["private_key"]:
        info["private_key"] = info["private_key"].replace("\\n", "\n")
    creds = Credentials.from_service_account_info(info, scopes=scopes)
    return gspread.authorize(creds)


COLS_GERAL = ["Data", "Palavra-chave", "Portaria", "Link", "Resumo", "Conteúdo", "Seção"]
# Órgão (hierarchyStr da listagem do in.gov.br) fica no fim: o alinhamento regrava a aba com as
# colunas conhecidas primeiro e as extras depois, então a ordem se mantém. A Síntese da Semana
# (gerador-de-envios) lê o órgão daqui porque o servidor dela não abre a página do ato.
COLS_CLIENTE = ["Data", "Cliente", "Palavra-chave", "Portaria", "Link", "Resumo", "Conteúdo", "Relevância", "Justificativa", "Seção", "Órgão"]


def _ws_gid(ws) -> str:
    try:
        return str(ws.id)
    except Exception:
        return ""


# Erros transitórios do Google Sheets. A raspagem do DOU já tem retry próprio,
# mas as chamadas ao Sheets não tinham: em 28/07/2026 um 500 na leitura da base
# derrubou o run inteiro com o DOU já raspado, e em 23/07 foi um 429 de cota.
_GS_TRANSITORIO_LEITURA = {429, 500, 502, 503, 504}
# Em escrita só repetimos o que com certeza não chegou a ser aplicado: 429 é
# recusa por cota e 503 é indisponibilidade, ambos antes de gravar. Um 500 pode
# ter gravado antes de falhar, e repetir duplicaria linhas (a deduplicação aqui
# é feita na leitura, não na gravação), então ele sobe e o run falha alto.
_GS_TRANSITORIO_ESCRITA = {429, 503}


def _gs_codigo(erro) -> int | None:
    """Código HTTP de um erro do gspread, por qualquer um dos caminhos."""
    resposta = getattr(erro, "response", None)
    codigo = getattr(resposta, "status_code", None)
    if isinstance(codigo, int):
        return codigo
    codigo = getattr(erro, "code", None)
    if isinstance(codigo, int):
        return codigo
    m = re.search(r"\[(\d{3})\]", str(erro))
    return int(m.group(1)) if m else None


def _gs_retry(descricao: str, fn, *args, _escrita: bool = False, **kwargs):
    """Repete uma chamada ao Sheets em erro transitório: 10s, 20s, 40s."""
    repetiveis = _GS_TRANSITORIO_ESCRITA if _escrita else _GS_TRANSITORIO_LEITURA
    ultimo = None
    for tentativa in range(4):
        try:
            return fn(*args, **kwargs)
        except gspread.exceptions.APIError as e:
            codigo = _gs_codigo(e)
            if codigo not in repetiveis:
                raise
            ultimo = e
            if tentativa == 3:
                break
            espera = 10 * (2 ** tentativa)
            print(f"[sheets] {descricao}: erro {codigo}, tentativa "
                  f"{tentativa + 1}/4 falhou. Aguardando {espera}s...")
            time.sleep(espera)
    print(f"[sheets] {descricao}: falhou após 4 tentativas.")
    raise ultimo


def _fix_header(ws, all_vals: list[list], header: list[str]) -> None:
    """Corrige cabeçalho usando dados já lidos em memória — zero chamadas extras à API."""
    current = all_vals[0] if all_vals else []
    if current == header:
        return
    ws.resize(rows=max(2, ws.row_count), cols=len(header))
    _gs_retry("corrigir cabeçalho", ws.update, "1:1", [header], _escrita=True)
    # atualiza all_vals in-place para refletir o novo header
    if all_vals:
        all_vals[0] = header
    else:
        all_vals.insert(0, header)


URL_ATO_ANTIGO = "https://www.in.gov.br/en/web/dou/-/"


def _antigo(data, secao, titulo, conteudo, *resto) -> tuple:
    """Ato já gravado com o link da página do ato (leitura anterior ao INLABS):
    reconhece por data, seção, título e texto. Os 3.000 primeiros caracteres,
    porque decisões em série (ANS) têm começo igual."""
    return (data, secao, _normalize_ws(titulo), _normalize_ws(conteudo)[:3000], *resto)


def _antigos(all_vals: list[list[str]], cols: list[str], resto: list[str]) -> set[tuple]:
    i = {c: cols.index(c) for c in ["Data", "Seção", "Portaria", "Conteúdo", "Link", *resto]}
    out = set()
    for row in all_vals[1:]:
        v = lambda c: (row[i[c]].strip() if i[c] < len(row) else "")
        if v("Link").startswith(URL_ATO_ANTIGO):
            out.add(_antigo(v("Data"), v("Seção"), v("Portaria"), v("Conteúdo"), *map(v, resto)))
    return out


def salva_na_base(palavras_raspadas: dict | None) -> tuple[int, list, object | None, object | None]:
    if not palavras_raspadas:
        print("Sem resultados gerais para salvar.")
        return 0, [], None, None

    gc = _gs_client_from_env()
    planilha_id = os.getenv("PLANILHA")
    if not planilha_id:
        raise RuntimeError("Env PLANILHA não definido.")

    sh = _gs_retry("abrir planilha geral", gc.open_by_key, planilha_id)
    try:
        ws = _gs_retry("abrir aba geral", sh.worksheet, "Página1")
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title="Página1", rows="2000", cols=str(len(COLS_GERAL)))

    # 1 leitura única — header + dados juntos
    all_vals = _gs_retry("ler base geral", ws.get_all_values)
    _fix_header(ws, all_vals, COLS_GERAL)

    link_idx = COLS_GERAL.index("Link")
    palavra_idx = COLS_GERAL.index("Palavra-chave")

    existing: set[tuple] = set()
    for row in all_vals[1:]:
        if len(row) > link_idx:
            existing.add((
                row[link_idx].strip(),
                row[palavra_idx].strip() if len(row) > palavra_idx else "",
            ))

    antigos = _antigos(all_vals, COLS_GERAL, ["Palavra-chave"])
    rows_to_insert = []
    inserted_items = []

    for palavra, lista in (palavras_raspadas or {}).items():
        for item in lista:
            href = (item.get("href", "") or "").strip()
            key = (href, palavra)
            if not href or key in existing or _antigo(
                    item.get("date", ""), item.get("secao", ""), item.get("title", ""),
                    item.get("content_page", ""), palavra) in antigos:
                continue
            rows_to_insert.append([
                item.get("date", ""),
                palavra,
                item.get("title", ""),
                href,
                item.get("abstract", ""),
                item.get("content_page", ""),
                item.get("secao", ""),
            ])
            inserted_items.append({
                "date": item.get("date", ""),
                "secao": item.get("secao", ""),
                "keyword": palavra,
                "title": item.get("title", ""),
                "href": href,
                "abstract": item.get("abstract", ""),
            })
            existing.add(key)

    if rows_to_insert:
        _gs_retry("gravar linhas na base geral", ws.insert_rows, rows_to_insert,
                  row=2, value_input_option="USER_ENTERED", _escrita=True)
        print(f"{len(rows_to_insert)} linhas adicionadas (geral).")
    else:
        print("Nenhuma linha nova (geral).")

    return len(rows_to_insert), inserted_items, sh, ws


def salva_por_cliente(por_cliente: dict) -> tuple[int, dict, object | None, dict]:
    plan_id = os.getenv("PLANILHA_CLIENTES")
    if not plan_id:
        print("PLANILHA_CLIENTES não definido; pulando saída por cliente.")
        return 0, {}, None, {}

    gc = _gs_client_from_env()
    sh = _gs_retry("abrir planilha de clientes", gc.open_by_key, plan_id)

    link_idx = COLS_CLIENTE.index("Link")
    kw_idx   = COLS_CLIENTE.index("Palavra-chave")
    cli_idx  = COLS_CLIENTE.index("Cliente")

    # -----------------------------------------------------------------------
    # FASE 1 — garantir abas e ler TUDO de uma vez (1 leitura por cliente)
    # -----------------------------------------------------------------------
    ws_map:  dict[str, object]      = {}  # cli -> worksheet
    gids:    dict[str, str]         = {}
    cache:   dict[str, list[list]]  = {}  # cli -> all_vals já lidos

    for cli in CLIENT_KEYWORDS:
        try:
            ws = _gs_retry(f"abrir aba {cli}", sh.worksheet, cli)
        except gspread.WorksheetNotFound:
            ws = sh.add_worksheet(title=cli, rows="2", cols=len(COLS_CLIENTE))

        # única leitura por cliente
        all_vals = _gs_retry(f"ler aba {cli}", ws.get_all_values)
        _fix_header(ws, all_vals, COLS_CLIENTE) # corrige header em memória + API se necessário

        ws_map[cli] = ws
        gids[cli]   = _ws_gid(ws)
        cache[cli]  = all_vals

    # -----------------------------------------------------------------------
    # FASE 2 — deduplicar em memória e escrever (só escritas, zero leituras)
    # -----------------------------------------------------------------------
    total_new    = 0
    inserted_map: dict[str, list] = {}

    # Links que o alinhamento apagou por Fora do tema, antes Não Alinha (aba oculta _descartadas):
    # não voltam para a aba nem para o email.
    descartadas: dict[str, set[str]] = {}
    try:
        for r in _gs_retry("ler _descartadas", sh.worksheet("_descartadas").get_all_values)[1:]:
            if len(r) >= 2:
                descartadas.setdefault(r[0], set()).add(r[1].strip())
    except Exception:
        pass

    for cli, rows in (por_cliente or {}).items():
        if not rows:
            continue

        all_vals = cache.get(cli, [])
        existing: set[tuple] = set()
        for row in all_vals[1:]:
            if len(row) > link_idx:
                existing.add((
                    row[link_idx].strip(),
                    row[kw_idx].strip()  if len(row) > kw_idx  else "",
                    row[cli_idx].strip() if len(row) > cli_idx else "",
                ))

        antigos = _antigos(all_vals, COLS_CLIENTE, ["Palavra-chave", "Cliente"])
        new_rows:       list[list] = []
        inserted_items: list[dict] = []

        for r in rows:
            if len(r) <= link_idx:
                continue
            href = (r[link_idx] or "").strip()
            kw   = (r[kw_idx]   or "").strip()
            cli_ = (r[cli_idx]  or "").strip()
            key  = (href, kw, cli_)
            if not href or key in existing or href in descartadas.get(cli, ()):
                continue
            if _antigo(r[0], r[COLS_CLIENTE.index("Seção")], r[3], r[COLS_CLIENTE.index("Conteúdo")],
                       kw, cli_) in antigos:
                continue
            new_rows.append(r)
            inserted_items.append({
                "date":     r[0],
                "cliente":  cli_,
                "keyword":  kw,
                "title":    r[3],
                "href":     href,
                "abstract": r[5],
                "secao":    r[COLS_CLIENTE.index("Seção")] if len(r) > COLS_CLIENTE.index("Seção") else "",
            })
            existing.add(key)

        if new_rows:
            _gs_retry(f"gravar linhas de {cli}", ws_map[cli].insert_rows,
                      new_rows, row=2, value_input_option="USER_ENTERED",
                      _escrita=True)
            print(f"[{cli}] +{len(new_rows)} linhas.")
            total_new += len(new_rows)
            inserted_map[cli] = inserted_items
        else:
            print(f"[{cli}] nada novo.")

    return total_new, inserted_map, sh, gids


# ---------------------------------------------------------------------------
# E-mail (2 e-mails por edição -> Geral + Clientes)
# ---------------------------------------------------------------------------

EMAIL_RE = re.compile(r'<?("?)([^"\s<>@]+@[^"\s<>@]+\.[^"\s<>@]+)\1>?$')


def _sanitize_emails(raw_list: str) -> list[str]:
    if not raw_list:
        return []
    parts = re.split(r"[,\n;]+", raw_list)
    emails, seen = [], set()
    for it in parts:
        s = unicodedata.normalize("NFKC", it)
        s = re.sub(r"[\u200B-\u200D\uFEFF]", "", s).strip().strip("'").strip('"')
        if not s:
            continue
        m = EMAIL_RE.match(s)
        candidate = (m.group(2) if m else s).strip()
        if re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", candidate) and candidate.lower() not in seen:
            seen.add(candidate.lower())
            emails.append(candidate.lower())
    return emails


def _brevo_client():
    api_key = os.getenv("BREVO_API_KEY")
    if not api_key:
        return None
    cfg = Configuration()
    cfg.api_key["api-key"] = api_key
    return TransactionalEmailsApi(ApiClient(configuration=cfg))


def _gs_tab_url(sheet_id: str, gid: str | None) -> str:
    if not sheet_id:
        return ""
    if not gid:
        return f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit"
    return f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit#gid={gid}"


def _pick_recipients(env_primary: str, env_fallback: str = "DESTINATARIOS") -> list[str]:
    raw = os.getenv(env_primary, "").strip()
    if not raw:
        raw = os.getenv(env_fallback, "").strip()
    return _sanitize_emails(raw)


def _unique_hrefs(*inserted_lists) -> int:
    hrefs: set[str] = set()
    for lst in inserted_lists:
        if isinstance(lst, list):
            for it in lst:
                h = (it.get("href", "") or "").strip()
                if h:
                    hrefs.add(h)
        elif isinstance(lst, dict):
            for items in lst.values():
                for it in items:
                    h = (it.get("href", "") or "").strip()
                    if h:
                        hrefs.add(h)
    return len(hrefs)


def _truncate(s: str, n: int = 260) -> str:
    s = (s or "").strip()
    if len(s) <= n:
        return s
    return s[: n - 1].rstrip() + "…"


# Palavras que ficam em minúscula no título; o resto, se curto, é sigla (MEC, FNDE, CNE/CP).
_MINUSC = set("""a o as os e de da do das dos em na no nas nos para por com sem ao aos à às
um uma que se sua seu nº n° º ato atos aviso avisos edital editais lei leis extrato extratos
despacho despachos portaria portarias resolução resoluções decreto decretos retificação
instrução normativa conjunta deliberação acórdão parecer termo contrato pregão
janeiro fevereiro março abril maio junho julho agosto setembro outubro novembro dezembro""".split())


def _titulo_dou(t: str) -> str:
    """DOU publica título em caixa alta; no email sai em caixa normal, siglas mantidas."""
    t = (t or "").strip()
    letras = re.sub(r"[^A-Za-zÀ-ÖØ-Þà-öø-ÿ]", "", t)  # "Nº" tem º minúsculo
    if not letras or not letras.isupper():
        return t
    out = []
    for i, w in enumerate(t.split()):
        nucleo = re.sub(r"[^\wÀ-ÿ/]", "", w)
        low = w.lower()
        if "/" not in nucleo and (nucleo.lower() in _MINUSC or len(re.sub(r"[^A-Za-zÀ-ÿ]", "", nucleo)) > 6):
            out.append(low)
        else:
            out.append(w)  # sigla (CNE/CP, FNDE) ou número
    if out:
        out[0] = out[0][:1].upper() + out[0][1:]
    return " ".join(out)


def _resumo_dou(titulo: str, resumo: str) -> str:
    """O resumo do DOU começa repetindo o título; corta a repetição."""
    r = (resumo or "").strip()
    t = (titulo or "").strip()
    if t and r.upper().startswith(t.upper()):
        r = r[len(t):].lstrip(" .,:;-")
    return r


def _itens_dou(items: list[dict], limite: int) -> str:
    import email_layout as L
    linhas = "".join(
        L.item(_titulo_dou(it.get("title") or "(sem título)"), href=it.get("href") or "",
               meta=(it.get("secao") or "").strip(),
               texto=_truncate(_resumo_dou(it.get("title"), it.get("abstract")), 280))
        for it in items[:limite])
    if len(items) > limite:
        linhas += (f'<tr><td style="padding:14px 40px;font:500 12px/1.5 {L.FONTE};color:{L.CINZA}">'
                   f'Mais {len(items) - limite} na planilha.</td></tr>')
    return linhas


def _build_html_email_geral(
    inserted_geral: list[dict],
    planilha_id: str,
    planilha_gid: str | None,
    titulo: str,
    subtitulo: str,
) -> str:
    import email_layout as L
    if not inserted_geral:
        return ""

    by_kw: dict[str, list[dict]] = {}
    for it in inserted_geral:
        kw = (it.get("keyword") or "-").strip() or "-"
        by_kw.setdefault(kw, []).append(it)

    corpo = ""
    for kw, items in sorted(by_kw.items(), key=lambda kv: len(kv[1]), reverse=True):
        items_sorted = sorted(items, key=lambda x: (x.get("secao") or "", x.get("title") or ""))
        corpo += L.secao(kw, len(items_sorted)) + _itens_dou(items_sorted, 25)

    secoes = Counter((it.get("secao") or "").strip() for it in inserted_geral)
    return L.pagina(
        "DOU · Geral", titulo, subtitulo, corpo,
        nums=[(len(inserted_geral), "atos novos"), (len(by_kw), "palavras-chave"),
              (len([s for s in secoes if s]), "seções")],
        previa=" · ".join(f"{k} ({len(v)})" for k, v in
                          sorted(by_kw.items(), key=lambda kv: len(kv[1]), reverse=True)[:4]),
        botoes=[("Abrir a planilha", _gs_tab_url(planilha_id, planilha_gid))],
    )


def _fora_do_alinhamento(it: dict) -> bool:
    """Fora do tema ou Rotina (antes Não Alinha ou Não se aplica). Sem
    classificação (alinhamento falhou ou não rodou) conta como dentro: na dúvida
    o item fica na lista principal."""
    a = _normalize(it.get("alinhamento") or "").strip()
    return a in _ETIQUETA_CONFERIR


# Ligado em 16/11/2026 (aprovado por ela): relevante x provável lixo. Para o
# formato anterior, DOU_CONFERIR_COMPACTO=0.
CONFERIR_COMPACTO = os.getenv("DOU_CONFERIR_COMPACTO", "1").strip().lower() not in ("0", "false", "nao", "não")

# Classificação do modelo: (texto da etiqueta, cor, fundo). Desde 10/12/2026 a
# etiqueta é o próprio rótulo da planilha; as grafias antigas seguem valendo
# para linhas gravadas antes da troca.
_ETIQUETA_CONFERIR = {
    "fora do tema": ("Fora do tema", "#5F5F5F", "#E4E2DB"),
    "rotina": ("Rotina", "#5F5F5F", "#E4E2DB"),
    "nao alinha": ("Fora do tema", "#5F5F5F", "#E4E2DB"),
    "nao se aplica": ("Rotina", "#5F5F5F", "#E4E2DB"),
}


def _linhas_descartados(items: list[dict], limite: int) -> str:
    """Atos descartados de um cliente: etiqueta, palavra-chave, título e motivo numa linha."""
    import email_layout as L
    linhas = ""
    for k, it in enumerate(items[:limite]):
        chave = _normalize(it.get("alinhamento") or "").strip()
        texto, cor, fundo = _ETIQUETA_CONFERIR.get(chave, ((it.get("alinhamento") or "Fora").strip(),
                                                            L.CINZA, "#E4E2DB"))
        kw = (it.get("keyword") or "").strip()
        tit = L.esc(_titulo_dou(it.get("title") or "(sem título)"))
        href = it.get("href") or ""
        if href.startswith("http"):
            tit = f'<a href="{L.esc(href)}" style="color:#4A4A4A;text-decoration:none">{tit}</a>'
        just = (it.get("justificativa") or "").strip()
        fio = "border-top:1px solid #E1DED6;" if k else ""
        linhas += (
            f'<div style="padding:12px 0;{fio}">'
            f'<div style="padding-bottom:5px">'
            f'<span style="display:inline-block;font:600 11px/1 {L.FONTE};color:{cor};background:{fundo};'
            f'padding:4px 8px;border-radius:10px">{L.esc(texto)}</span>'
            + (f'<span style="font:500 12px/1 {L.FONTE};color:{L.CINZA}">&nbsp;&nbsp;{L.esc(kw)}</span>' if kw else "")
            + f'</div><div style="font:600 14px/1.4 {L.FONTE};color:#4A4A4A">{tit}</div>'
            + (f'<div style="font:400 13px/1.5 {L.FONTE};color:{L.CINZA};padding-top:3px">'
               f'Motivo: {L.esc(_truncate(just, 110))}</div>' if just else "")
            + '</div>')
    if len(items) > limite:
        linhas += (f'<div style="padding:10px 0 0;border-top:1px solid #E1DED6;font:500 12px/1.5 {L.FONTE};'
                   f'color:{L.CINZA}">Mais {len(items) - limite} na planilha.</div>')
    return linhas


def _anexo_descartados(por_cliente: list[tuple[str, list[dict]]], limite: int) -> str:
    """Anexo no fim do email: o descartado de todos os clientes, numa caixa
    gelo só, agrupado por cliente. Fica depois da parte útil para quem lê
    parar antes; o Gmail não aceita bloco de abrir e fechar."""
    import email_layout as L
    por_cliente = [(c, its) for c, its in por_cliente if its]
    if not por_cliente:
        return ""
    total = sum(len(its) for _, its in por_cliente)
    grupos = ""
    for n, (cli, its) in enumerate(por_cliente):
        topo = "padding-top:18px;" if n else "padding-top:8px;"
        grupos += (f'<div style="{topo}font:700 12px/1.4 {L.FONTE};color:#4A4A4A;letter-spacing:1px;'
                   f'text-transform:uppercase">{L.esc(cli)} &nbsp;<span style="color:{L.CINZA};'
                   f'font-weight:600">{len(its)}</span></div>'
                   + _linhas_descartados(its, limite))
    return (
        f'<tr><td style="padding:48px 40px 0"><div style="border-top:1px solid {L.FILETE}"></div></td></tr>'
        f'<tr><td style="padding:28px 40px 0">'
        f'<div style="font:700 18px/1.3 {L.FONTE};color:#4A4A4A">Descartados na triagem'
        f'<span style="font:600 14px/1 {L.FONTE};color:{L.CINZA}"> &nbsp;{total}</span></div>'
        f'<div style="font:400 13px/1.5 {L.FONTE};color:{L.CINZA};padding:4px 0 14px">'
        f'Atos que não parecem ter relação com o cliente. Se algum importa, avise a equipe de Dados.</div>'
        f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        f'style="background:{L.GELO};border-radius:8px"><tr><td style="padding:10px 20px 8px">'
        f'{grupos}</td></tr></table></td></tr>'
    )


def _itens_conferir(items: list[dict], limite: int) -> str:
    """Itens que o modelo tirou: rótulo com a classificação, justificativa embaixo.
    Compacto: só o título com link e uma linha com classificação, palavra e motivo."""
    import email_layout as L
    linhas = ""
    if CONFERIR_COMPACTO:
        for it in items[:limite]:
            # Classificação em vinho acima do título (como o rótulo do formato
            # completo), palavra-chave em cinza ao lado; motivo numa linha só.
            classif = L.esc((it.get("alinhamento") or "").strip())
            kw = L.esc((it.get("keyword") or "").strip())
            rotulo = (f'<span style="color:{L.VINHO}">{classif}</span>'
                      + (f'<span style="color:{L.CINZA};font-weight:500"> · {kw}</span>' if kw else ""))
            just = (it.get("justificativa") or "").strip()
            tit = L.esc(_titulo_dou(it.get("title") or "(sem título)"))
            href = it.get("href") or ""
            if href.startswith("http"):
                tit = f'<a href="{L.esc(href)}" style="color:{L.MARINHO};text-decoration:none">{tit}</a>'
            linhas += (f'<tr><td style="padding:0 40px"><div style="padding:12px 0;border-bottom:1px solid {L.FILETE}">'
                       f'<div style="font:600 12px/1.4 {L.FONTE};padding-bottom:3px">{rotulo}</div>'
                       f'<div style="font:600 14px/1.4 {L.FONTE};color:{L.MARINHO}">{tit}</div>'
                       + (f'<div style="font:400 13px/1.5 {L.FONTE};color:{L.CINZA};padding-top:3px">'
                          f'{L.esc(_truncate(just, 110))}</div>' if just else "")
                       + '</div></td></tr>')
        if len(items) > limite:
            linhas += (f'<tr><td style="padding:14px 40px;font:500 12px/1.5 {L.FONTE};color:{L.CINZA}">'
                       f'Mais {len(items) - limite} na planilha.</td></tr>')
        return linhas
    for it in items[:limite]:
        meta = " · ".join(x for x in ((it.get("secao") or "").strip(),
                                      (it.get("keyword") or "").strip()) if x)
        just = (it.get("justificativa") or "").strip()
        extra = (f'<div style="font:500 13px/1.5 {L.FONTE};color:{L.CINZA};padding-top:6px">'
                 f'Modelo: {L.esc(_truncate(just, 240))}</div>') if just else ""
        linhas += L.item(_titulo_dou(it.get("title") or "(sem título)"), href=it.get("href") or "",
                         rotulo=(it.get("alinhamento") or "").strip(), meta=meta,
                         texto=_truncate(_resumo_dou(it.get("title"), it.get("abstract")), 200),
                         extra=extra)
    if len(items) > limite:
        linhas += (f'<tr><td style="padding:14px 40px;font:500 12px/1.5 {L.FONTE};color:{L.CINZA}">'
                   f'Mais {len(items) - limite} na planilha.</td></tr>')
    return linhas


def _build_html_email_clientes(
    inserted_clientes: dict[str, list[dict]],
    planilha_clientes_id: str,
    titulo: str,
    subtitulo: str,
) -> str:
    import email_layout as L
    if not inserted_clientes or all(not v for v in inserted_clientes.values()):
        return ""

    total = sum(len(v) for v in inserted_clientes.values())
    clientes = sorted(((c, v) for c, v in inserted_clientes.items() if v),
                      key=lambda kv: len(kv[1]), reverse=True)
    if CONFERIR_COMPACTO:   # quem tem mais ato relevante vem primeiro
        clientes.sort(key=lambda kv: (sum(1 for it in kv[1] if not _fora_do_alinhamento(it)),
                                      len(kv[1])), reverse=True)
    n_conferir = sum(1 for v in inserted_clientes.values() for it in v if _fora_do_alinhamento(it))

    corpo = ""
    descartados: list[tuple[str, list[dict]]] = []
    sem_relevante: list[str] = []
    for cliente, items in clientes:
        principais = [it for it in items if not _fora_do_alinhamento(it)]
        conferir = [it for it in items if _fora_do_alinhamento(it)]
        # No formato enxuto o número do cliente (e do sumário) conta só o relevante.
        # Cliente sem nada relevante não ganha seção: entra na linha única
        # "Nada relevante nesta edição para ..." antes do anexo.
        if CONFERIR_COMPACTO and not principais:
            sem_relevante.append(cliente)
            descartados.append((cliente, conferir))
            continue
        corpo += L.secao(cliente, len(principais) if CONFERIR_COMPACTO else len(items))
        grouped: dict[str, list[dict]] = {}
        for it in principais:
            k = (it.get("keyword") or "").strip() or "-"
            grouped.setdefault(k, []).append(it)
        for kws_join, its in sorted(grouped.items(), key=lambda kv: len(kv[1]), reverse=True):
            its_sorted = sorted(its, key=lambda x: ((x.get("secao") or ""), (x.get("title") or "")))
            if kws_join != "-":
                corpo += L.subsecao(" · ".join(k.strip() for k in kws_join.split(";") if k.strip()))
            corpo += _itens_dou(its_sorted, 30)
        # Desde 16/11/2026 o DOU não apaga o Fora do tema: o item vem no fim do
        # cliente, com a justificativa do modelo, para a equipe conferir.
        if conferir:
            conferir.sort(key=lambda x: ((x.get("alinhamento") or ""), (x.get("secao") or ""),
                                         (x.get("title") or "")))
            if CONFERIR_COMPACTO:
                descartados.append((cliente, conferir))
            else:
                corpo += L.subsecao(f"Para conferir: o modelo marcou como fora ({len(conferir)})")
                corpo += _itens_conferir(conferir, 40)

    if CONFERIR_COMPACTO:
        # Logo abaixo do sumário (corpo começa ali), onde a equipe olha primeiro.
        if sem_relevante:
            nomes = ' <span style="color:#B5B2AA">·</span> '.join(L.esc(c) for c in sem_relevante)
            corpo = (f'<tr><td style="padding:24px 40px 0">'
                     f'<div style="font:700 14px/1.4 {L.FONTE};color:{L.MARINHO};padding-bottom:6px">'
                     f'Sem atos relevantes nesta edição</div>'
                     f'<div style="font:600 14px/1.6 {L.FONTE};color:{L.TINTA}">{nomes}</div>'
                     f'</td></tr>') + corpo
        corpo += _anexo_descartados(descartados, 20)
        # Relevante = o modelo marcou Relevante ou Relevante em parte, ou ainda não classificou,
        # seja o ato favorável ou contrário ao cliente.
        n_rel = total - n_conferir
        nums = [(n_rel, "relevante" if n_rel == 1 else "relevantes"), (n_conferir, "descartados na triagem"),
                (len(clientes), "clientes")]
    else:
        nums = [(total, "atos novos"), (len(clientes), "clientes")]
        if n_conferir:
            nums.append((n_conferir, "para conferir"))
    return L.pagina(
        "DOU · Clientes", titulo, subtitulo, corpo,
        nums=nums,
        previa=" · ".join(f"{c} ({len(v)})" for c, v in clientes[:5]),
        botoes=[("Abrir a planilha de clientes", _gs_tab_url(planilha_clientes_id, None))],
    )


def _send_email(subject: str, html_body: str, recipients: list[str]) -> None:
    api = _brevo_client()
    sender_email = os.getenv("EMAIL")
    if not (api and sender_email and recipients and html_body):
        print("Dados de e-mail incompletos ou HTML vazio; pulando envio.")
        return

    for dest in recipients:
        try:
            api.send_transac_email(SendSmtpEmail(
                to=[{"email": dest}],
                sender={"email": sender_email},
                subject=subject,
                html_content=html_body,
            ))
            print(f"✅ E-mail enviado para {dest}")
        except (ApiException, Exception) as e:
            print(f"❌ Falha ao enviar para {dest}: {e}")


ENVIAR_EMAIL_GERAL = False
_ENVIANDO_PENDENTE = False


def _ler_alinhamento(planilha_clientes_id: str, clientes) -> dict[tuple, tuple[str, str]]:
    """(cliente, link, palavra-chave) -> (Relevância, Justificativa), uma leitura por aba."""
    out: dict[tuple, tuple[str, str]] = {}
    sh = _gs_retry("abrir planilha de clientes", _gs_client_from_env().open_by_key,
                   planilha_clientes_id)
    for cli in clientes:
        try:
            vals = _gs_retry(f"ler aba {cli}", sh.worksheet(cli).get_all_values)
        except Exception as e:
            print(f"[{cli}] aviso: não li o alinhamento ({e})")
            continue
        if not vals:
            continue
        cab = vals[0]
        try:
            il, ik = cab.index("Link"), cab.index("Palavra-chave")
            ia = cab.index("Relevância") if "Relevância" in cab else cab.index("Alinhamento")
            ij = cab.index("Justificativa")
        except ValueError:
            continue
        for r in vals[1:]:
            if len(r) > max(il, ik, ia, ij):
                out[(cli, r[il].strip(), r[ik].strip())] = (r[ia].strip(), r[ij].strip())
    return out


def enviar_pendente(caminho: str) -> None:
    """Manda o email que a raspagem deixou na fila, com o alinhamento já feito.
    Se a leitura falhar, manda sem a separação: o email não pode ficar preso."""
    global _ENVIANDO_PENDENTE
    if not caminho or not os.path.exists(caminho):
        print("Nenhum email na fila.")
        return
    with open(caminho, encoding="utf-8") as f:
        fila = json.load(f)
    _ENVIANDO_PENDENTE = True
    for e in fila:
        ins_c = e.get("inserted_clientes") or {}
        if ins_c and any(ins_c.values()):
            try:
                mapa = _ler_alinhamento(e["planilha_clientes_id"], [c for c, v in ins_c.items() if v])
                for cli, its in ins_c.items():
                    for it in its:
                        a, j = mapa.get((cli, it.get("href", ""), it.get("keyword", "")), ("", ""))
                        it["alinhamento"], it["justificativa"] = a, j
            except Exception as ex:
                print(f"aviso: email sai sem o alinhamento ({ex})")
        envia_emails_edicao(**e)


def envia_emails_edicao(
    edicao_label: str,
    subtitulo: str,
    inserted_geral: list[dict],
    inserted_clientes: dict[str, list[dict]],
    planilha_id: str,
    planilha_gid: str | None,
    planilha_clientes_id: str,
    subject_prefix: str,
) -> None:
    # DOU_SEM_EMAIL=1: backfill de dia antigo grava na planilha e não manda email.
    if os.getenv("DOU_SEM_EMAIL", "").strip().lower() in ("1", "true", "sim"):
        total_cli = sum(len(v) for v in (inserted_clientes or {}).values())
        print(f"Sem email (DOU_SEM_EMAIL) — {total_cli} linhas novas de clientes só na planilha.")
        return

    # No GitHub o email espera o alinhamento: a raspagem só deixa o envio na
    # fila (DOU_EMAIL_PENDENTE = arquivo) e o passo "enviar_pendente", depois
    # do alinhamento_dou.py, lê a classificação na planilha e manda.
    pendente = os.getenv("DOU_EMAIL_PENDENTE", "").strip()
    if pendente and not _ENVIANDO_PENDENTE:
        fila = []
        if os.path.exists(pendente):
            with open(pendente, encoding="utf-8") as f:
                fila = json.load(f)
        fila.append({
            "edicao_label": edicao_label, "subtitulo": subtitulo,
            "inserted_geral": inserted_geral, "inserted_clientes": inserted_clientes,
            "planilha_id": planilha_id, "planilha_gid": planilha_gid,
            "planilha_clientes_id": planilha_clientes_id, "subject_prefix": subject_prefix,
        })
        with open(pendente, "w", encoding="utf-8") as f:
            json.dump(fila, f, ensure_ascii=False)
        total_cli = sum(len(v) for v in (inserted_clientes or {}).values())
        print(f"Email na fila ({pendente}): {total_cli} linhas de clientes, sai depois do alinhamento.")
        return

    # Email geral desligado em 20/10/2026 (decisão dela): só o de clientes sai.
    # As linhas gerais continuam gravadas na planilha. Para religar, True.
    rec_geral = _pick_recipients("DESTINATARIOS_GERAL")
    if ENVIAR_EMAIL_GERAL and inserted_geral:
        html_geral = _build_html_email_geral(
            inserted_geral=inserted_geral,
            planilha_id=planilha_id,
            planilha_gid=planilha_gid,
            titulo=edicao_label,
            subtitulo=subtitulo,
        )
        subj_geral = f"{subject_prefix} | Geral: {len(inserted_geral)}"
        _send_email(subj_geral, html_geral, rec_geral)
    elif not ENVIAR_EMAIL_GERAL:
        print("Email geral desligado — não envia.")
    else:
        print("Nada novo (geral) — não envia e-mail geral.")

    rec_cli = _pick_recipients("DESTINATARIOS_CLIENTES")
    if inserted_clientes and any(inserted_clientes.values()):
        html_cli = _build_html_email_clientes(
            inserted_clientes=inserted_clientes,
            planilha_clientes_id=planilha_clientes_id,
            titulo=edicao_label,
            subtitulo=subtitulo,
        )
        total_cli = sum(len(v) for v in inserted_clientes.values())
        subj_cli = f"{subject_prefix} | Clientes: {total_cli}"
        _send_email(subj_cli, html_cli, rec_cli)
    else:
        print("Nada novo (clientes) — não envia e-mail de clientes.")


# ---------------------------------------------------------------------------
# Entrypoints
# ---------------------------------------------------------------------------

def avisa_secoes_faltando(data: str, secoes: list[str]) -> None:
    """Email curto à equipe quando o site não abriu alguma seção nem depois da
    espera (DOU_ESPERA_MIN): sem ele, a edição incompleta passaria calada."""
    import email_layout as L
    if not secoes or os.getenv("DOU_SEM_EMAIL", "").strip().lower() in ("1", "true", "sim"):
        return
    dia = data.replace("-", "/")
    lista = ", ".join(secoes)
    agora = now_br()
    hora = f"{agora.hour}h{agora:%M}"
    texto = (f"{'As seções' if len(secoes) > 1 else 'A seção'} {L.esc(lista)} do Diário Oficial de {dia} não "
             f"{'abriram' if len(secoes) > 1 else 'abriu'} no INLABS, da Imprensa Nacional, até as {hora}. "
             f"A equipe de Dados roda de novo depois.")
    html = L.pagina("DOU Regular", "Edição incompleta", dia, L.nota(texto),
                    previa=f"{lista} não abriu")
    _send_email(f"DOU Regular - {data} | {lista} não abriu", html,
                _pick_recipients("DESTINATARIOS_CLIENTES"))


def executar_regular(data: str | None = None):
    conteudo = raspa_dou(data=data)
    avisa_secoes_faltando(data or now_br().strftime("%d-%m-%Y"), _SECOES_FALTANDO)
    # Para o regular.yml: com seção faltando, a MegaEdu não espera mais 3h
    # (em 17/12/2026 as duas esperas somaram 6h e o GitHub cancelou o email).
    saida = os.getenv("GITHUB_OUTPUT")
    if saida:
        with open(saida, "a", encoding="utf-8") as f:
            f.write(f"faltou={','.join(_SECOES_FALTANDO)}\n")

    geral = procura_termos(conteudo)
    _qtd_g, ins_g, _sh, ws_geral = salva_na_base(geral)

    carrega_palavras()
    por_cliente = procura_termos_clientes(conteudo)
    _qtd_c, ins_c, _sh_c, _gids = salva_por_cliente(por_cliente)

    hoje = data or now_br().strftime("%d-%m-%Y")
    envia_emails_edicao(
        edicao_label="Edição Regular",
        subtitulo=hoje.replace("-", "/"),
        inserted_geral=ins_g,
        inserted_clientes=ins_c,
        planilha_id=os.getenv("PLANILHA", ""),
        planilha_gid=_ws_gid(ws_geral) if ws_geral else None,
        planilha_clientes_id=os.getenv("PLANILHA_CLIENTES", ""),
        subject_prefix=f"DOU Regular - {hoje}",
    )


def executar_extra(data: str | None = None):
    conteudo = raspa_dou_extra(data=data)

    geral = procura_termos(conteudo)
    _qtd_g, ins_g, _sh, ws_geral = salva_na_base(geral)

    carrega_palavras()
    por_cliente = procura_termos_clientes(conteudo)
    _qtd_c, ins_c, _sh_c, _gids = salva_por_cliente(por_cliente)

    data_label = data or now_br().strftime("%d-%m-%Y")
    hora = now_br().strftime("%H:%M")
    envia_emails_edicao(
        edicao_label="Edição Extra",
        subtitulo=f"{data_label.replace('-', '/')}, {hora.replace(':', 'h')}",
        inserted_geral=ins_g,
        inserted_clientes=ins_c,
        planilha_id=os.getenv("PLANILHA", ""),
        planilha_gid=_ws_gid(ws_geral) if ws_geral else None,
        planilha_clientes_id=os.getenv("PLANILHA_CLIENTES", ""),
        subject_prefix=f"DOU Extra - {data_label} {hora}",
    )


def executar_tudo():
    executar_regular()
    executar_extra()


if __name__ == "__main__":
    import sys
    modo = sys.argv[1] if len(sys.argv) > 1 else "tudo"

    # Backfill de um dia específico (formato dd-mm-aaaa). Vazio = hoje.
    data_env = os.getenv("DOU_DATE", "").strip() or None

    if modo == "regular":
        executar_regular(data=data_env)
    elif modo == "extra":
        # DOU_DATE aceita várias datas separadas por vírgula (backfill em lote).
        for d in ([x.strip() for x in data_env.split(",") if x.strip()] if data_env else [None]):
            executar_extra(data=d)
    elif modo == "extra_retroativo":
        executar_extra()
        ontem = (now_br() - timedelta(days=1)).strftime("%d-%m-%Y")
        executar_extra(data=ontem)
    elif modo == "enviar_pendente":
        enviar_pendente(os.getenv("DOU_EMAIL_PENDENTE", "").strip())
    else:
        executar_tudo()
    avisa_atos_faltando()
