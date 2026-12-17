# DOU

Robôs que leem o Diário Oficial da União (DOU) pelo INLABS, o canal de download da Imprensa Nacional, e gravam o que interessa em Google Sheets, com email para a equipe.

## Robôs e horários

Todos rodam só por disparo externo (cron-job.org, `POST /repos/meduardamo/DOU/dispatches`), sem `schedule` do GitHub, que atrasava de 1h a 13h. Horários no fuso America/Recife.

| Workflow | Disparo (`event_type`) | Horário | O que faz |
|---|---|---|---|
| `regular.yml` | `raspar-dou` | 05:40 | Edição regular (DO1 a DO3) por cliente, alinhamento e email; no mesmo job, a MegaEdu |
| `extra.yml` | `raspar-dou-extra` | 12h, 15h, 18h, 21h, 23h | Edições extras de hoje e ontem, por cliente, alinhamento e email |
| `transicao.yml` | `raspar-dou-transicao` | 07:30, 13h, 19h, 23h | Cargos da transição federal e desenho ministerial |
| `cargos_dou.yml` | `raspar-dou-cargos` | 07:12 | Nomeações e exonerações em cargos de direção (DO2) |
| `megaedu.yml` | `raspar-dou-megaedu` | à mão | MegaEdu sozinha (dias específicos, teste de email); a rodada diária é o passo do `regular.yml` |
| `exemplo.yml` | à mão | | Manda o email DOU Clientes da última data gravada para um endereço só, para conferir o layout |

Todos aceitam `workflow_dispatch` para rodar à mão (recuperar dia, testar). Rodar de novo não repete linha nem email: o dedup é pela planilha.

## Arquivos

- `inlabs.py`: login no INLABS, lista de arquivos da pasta do dia e leitura do zip de cada seção (um XML por ato). Com `INLABS_PASTA`, guarda os zips em disco para o passo seguinte do mesmo job não baixar de novo. Secrets `INLABS_EMAIL` e `INLABS_SENHA`.
- `dou_comum.py`: leitura das seções com novas tentativas (`edicoes`; seção fora do ar é tentada de novo a cada 10 min até `DOU_ESPERA_MIN`), texto do ato, abertura de planilha pela conta de serviço e formato de aba da Eixo. Usado por todos os robôs.
- `dou_unificado.py`: DOU por cliente (edição regular e extra). Palavras-chave por cliente lidas da planilha da equipe (`palavras_planilha.py`), com o bloco `CLIENT_THEME_DATA` de reserva; grava na planilha geral e nas abas de cada cliente e monta o email.
- `palavras_planilha.py`: lê a aba "Lista por cliente" da planilha "Eixo | Escopo e palavras-chave dos clientes" no começo da rodada, guarda a última lista boa e anota as mudanças na aba "Histórico". Palavra nova que passa do limite de resultados numa rodada fica pausada. Arquivo igual nos repositórios DOU, monitorlegislativo e googlenews.
- `alinhamento_dou.py`: classifica cada linha de cliente com o Gemini (Relevante, Relevante em parte, Fora do tema, Rotina; até 10/12/2026 eram Alinha, Parcial, Não Alinha e Não se aplica) antes do email.
- `transicao_dou.py`: nomeação, exoneração e designação nos cargos acompanhados na transição federal, e atos de desenho ministerial (Lei 14.600, estrutura regimental); grava na aba "DOU federal" da planilha de transição e manda email quando há ato novo (secrets `PLANILHA_TRANSICAO` e `DESTINATARIOS_TRANSICAO`).
- `megaedu_dou.py`: raspagem própria da MegaEdu; lê as regras da aba "Regras DOU" da planilha de monitoramento federal (palavra-chave com termo de contexto e exclusão, troca de titular por cargo, movimentação por nome de pessoa), grava na aba "Atos encontrados" e manda email quando há ato novo (secrets `PLANILHA_MEGAEDU_DOU` (regras), `PLANILHA_MEGAEDU_ACHADOS` (onde gravar; vazio = planilha das regras) e `DESTINATARIOS_MEGAEDU`). `--regras` mostra como cada regra foi lida; `--seco` raspa sem gravar nem mandar email.
- `cargos_dou.py`: atos da DO2 (e da extra DO2E) com verbo de movimentação (nomear, exonerar, designar, dispensar, tornar sem efeito) e cargo de direção (secretário-executivo, nacional ou especial, chefe de gabinete, assessor especial, coordenador-geral, consultoria jurídica) em ministério ou órgão da Presidência; grava na primeira aba da planilha do secret `PLANILHA_CARGOS`, sem email.
- `email_layout.py`: layout dos emails. `email_exemplo.py`: script do `exemplo.yml`.
- `requirements.txt`: dependências Python.
