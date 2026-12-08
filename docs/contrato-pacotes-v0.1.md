# Contrato provisório de pacotes — Módulo 4

**Versão:** 0.1, 16/11/2026  
**Situação:** perfil local do M4 mais adaptadores para os pacotes M1 `99/1` e eventos M2 `101/1`/`101/2` documentados no repositório de referência do colega. A integração com as versões que o grupo executa ainda depende de confirmação dos campos, códigos e endereços.

**Referência do formato M2:** [guia de integração do projeto de Módulo 2](https://github.com/mthsleal13/protecao-sobrecorrente-50-51/blob/main/docs/integracao.md). O M4 reutiliza os formatos publicados como referência de interoperabilidade; não incorpora código-fonte do Módulo 2.

## 1. Decisões de formato

- O conteúdo das mensagens será JSON codificado em UTF-8, sem BOM. Na entrada, o adaptador aceita o nome `timpeStamping` do exemplo do professor e o nome proposto `timestampUtc`, convertendo os dois para um único campo interno.
- Um objeto JSON representa uma mensagem. No protótipo, cada datagrama UDP transporta um objeto JSON.
- `URI` identifica a categoria da mensagem; `versao` identifica a versão do contrato.
- Campos de amostras numéricas declaram fase, modalidade e unidade.
- Mensagens de medição levam sessão e sequência da origem para distinguir uma mensagem repetida de uma nova mensagem com o mesmo valor.
- O relatório do Módulo 4 contém contagens da janela e acumuladas e será produzido a cada 500 ms.
- O Módulo 4 normaliza mensagens recebidas para um modelo interno antes de entregá-las ao avaliador.

JSON/UTF-8 foi escolhido por ser legível e coincidir com os exemplos da disciplina. UDP foi escolhido como transporte do protótipo por ser leve e adequado às mensagens periódicas. Essa escolha ainda precisa ser compatibilizada com os outros módulos. UDP não garante entrega nem ordenação; sessão e sequência ajudam a detectar duplicatas e lacunas, mas não recuperam uma mensagem perdida. Se o grupo exigir entrega garantida para algum resultado, será preciso combinar confirmação e reenvio ou rever o transporte antes da integração.

## 2. Identificadores e status de cada mensagem

| `URI` | Fluxo | Situação |
|---|---|---|
| `99/1` | M1 → M4 | Medição periódica; baseado no exemplo de pacote da disciplina, com campos adicionais propostos. |
| `99/2` | M1 → M4 | Medição urgente/instantânea; baseada no exemplo, modalidade explícita. |
| `protecao/estado` | M2 → M4 | Perfil provisório usado pelo simulador local. |
| `supervisor/estado` | M3 → M4 | Nome proposto; confirmar com o grupo. |
| `uri: 101/1` (`evento: TRIP`) | M2 → M4 | Adaptador para o pacote do M2 de referência; três cópias deduplicadas por `idEventoProtecao`. |
| `uri: 101/2` (`evento: FIM_EVENTO`) | M2 → M4 | Adaptador para o pacote de fim de evento do M2 de referência. |
| `URI: 101/1` | M4 → M3 | Relatório periódico proposto pelo projeto, publicado a cada 500 ms. |

O adaptador M1 também aceita o perfil documentado pelo M2 de referência: `uri`, `versaoSchema`, `idMU`, `svID`, `numPct`, `smpCnt`, `timeStamping` e `medidas` com `fase`, `corrente` e `qualidade`. `99/1` é normalizado como RMS; `99/2` usa `correnteMeioCiclo` como leitura instantânea quando o campo existe. Este suporte foi ensaiado com pacotes de exemplo do contrato publicado, ainda não com a MU real do grupo.

Para os eventos M2, `TRIP` atualiza a observação `estado=trip`; `FIM_EVENTO` atualiza `estado=normal`. As cópias repetidas de TRIP podem ter `numPct` diferentes, por isso a deduplicação usa `(idMU, idEventoProtecao, evento)`. A condição M2 já existente pode filtrar também a função 50 ou 51.

Mensagens de controle ou configuração de outros exemplos não fazem parte do núcleo do Módulo 4.

## 3. Medição periódica — `99/1`

```json
{
  "URI": "99/1",
  "versao": 1,
  "origemModulo": 1,
  "idMU": 7,
  "sessaoOrigem": "mu7-a",
  "numPct": 42,
  "timestampUtc": "2026-11-16T15:42:10.120Z",
  "freqEnvioMS": 100,
  "medidas": [
    {
      "fase": "A",
      "corrente": 350.0,
      "tensao": 127.0,
      "tipoMedida": "RMS",
      "unidadeCorrente": "A",
      "unidadeTensao": "V"
    }
  ]
}
```

`medidas` aceita até quatro entradas, com fases `A`, `B`, `C` ou `N`. A mesma fase/campo/modalidade não deve se repetir no pacote. Os valores são números finitos; cada valor presente requer sua unidade.

O protótipo aceita campos numéricos adicionais dentro de cada registro de `medidas`, desde que tenham sua unidade explícita em uma chave formada por `unidade` + nome do campo com inicial maiúscula (por exemplo, `angTensao` e `unidadeAngTensao`). `corrente` usa `A` e `tensao` usa `V` neste contrato. Os nomes efetivos das demais grandezas devem ser confirmados com o produtor M1.

O material da disciplina apresenta a grafia `timpeStamping`. Para interoperar com esse produtor, o adaptador de entrada pode aceitar essa chave como alias e normalizá-la internamente para `timestampUtc`. O protótipo também usará `timestampUtc` nos exemplos novos. Essa compatibilidade não significa que a turma tenha aprovado uma renomeação no pacote transmitido.

## 4. Medição urgente — `99/2`

O pacote usa os campos comuns de `99/1`, declara `tipoMedida` como `instantanea` e acrescenta `variavelDescrepante` e `faseDescrepante`, listas não vazias de textos conforme a Tabela 3.4.1.3 do exemplo da disciplina. O decodificador valida os tipos, as fases e se as variáveis/fases indicadas aparecem nas medições recebidas. Uma medição instantânea nunca será tratada como RMS por inferência.

## 5. Estado de proteção — `protecao/estado` (proposta)

```json
{
  "URI": "protecao/estado",
  "versao": 1,
  "origemModulo": 2,
  "idMU": 7,
  "sessaoOrigem": "m2-a",
  "numPct": 18,
  "timestampUtc": "2026-11-16T15:42:10.120Z",
  "funcao": "50",
  "estado": "trip"
}
```

Valores exemplificados para `estado`: `normal`, `trip` e `indisponivel`. `indisponivel` não equivale a `normal`. O significado, os campos e a repetição de estados precisam ser acordados com M2.

## 6. Estado de supervisão — `supervisor/estado` (proposta)

```json
{
  "URI": "supervisor/estado",
  "versao": 1,
  "origemModulo": 3,
  "idMU": 7,
  "sessaoOrigem": "m3-a",
  "numPct": 18,
  "timestampUtc": "2026-11-16T15:42:10.120Z",
  "monitorada": true
}
```

O campo `monitorada` informa o estado lógico de supervisão; não confirma a posição física de um relé. Confirmar com M3 se esse pacote é produzido e quais são seus campos.

## 7. Relatório periódico — `101/1` (proposta)

```json
{
  "URI": "101/1", "versao": 1, "tipo": "relatorio_modulo4",
  "sessao": "m4-a", "sequencia": 12, "parte": 1, "partes": 1,
  "geradoEm": "2026-11-16T15:42:10.500Z",
  "periodoMs": 500, "janelaMs": 500,
  "registros": [
    {"tipo": "geral", "total": 10, "janela": 2},
    {"tipo": "ied", "idMU": 7, "total": 10, "janela": 2},
    {
      "tipo": "regra",
      "id": "R001",
      "versao": 1,
      "total": 10,
      "janela": 2,
      "descartes": 0,
      "expressao": "corrente A RMS > 300 A"
    },
    {"tipo": "estado", "id": "R001", "alvos": [7], "situacao": "atendida"}
  ]
}
```

O relatório agrega resultados; não retransmite a lista inteira das medições. `total` preserva o acumulado e `janela` informa as ocorrências desde o corte anterior. Em uma janela vazia, a publicação continua com `janela` igual a zero. O envelope inclui `parte` e `partes` mesmo quando só há uma parte.

## 8. Regras para o adaptador de entrada

1. Decodificar UTF-8 estritamente e exigir um único objeto JSON por mensagem.
2. Rejeitar JSON malformado, chaves duplicadas, números não finitos, versão não aceita ou campos obrigatórios ausentes.
3. Verificar `URI` antes de interpretar campos específicos.
4. Decodificar um pacote em uma ou mais observações e consultar `ControleSequencia` uma vez usando a primeira observação. A chave do fluxo é origem + IED; sequência repetida é duplicata, sequência menor é atrasada, lacuna é admitida e sinalizada, e uma sessão nova encerra a atual. Uma sessão já encerrada é rejeitada se reaparecer. Só encaminhar todas as observações do pacote ao avaliador quando o resultado indicar admissão.
5. Aceitar `timestampUtc` como nome canônico interno; adaptar a grafia antiga `timpeStamping` na fronteira de entrada enquanto for necessário.
6. Validar nomes, tipos e unidades com os produtores reais antes da integração. Este contrato provisório não substitui o contrato comum da turma.

No código, `decodificar_medicao_m1` cuida da leitura e validação do JSON; `ControleSequencia.admitir` cuida da identidade temporal do pacote. Essa separação permite trocar o transporte ou ajustar o esquema sem misturar rede, análise do pacote e lógica das regras. A lista de sessões encerradas cresce durante a execução; a política de retenção ou persistência deve ser revista se o protótipo operar por períodos longos.

## 9. Datagramas e tamanho

O relatório 1.3 propõe até 1.200 bytes de conteúdo UDP por parte e no máximo 64 partes; isso é uma proposta do projeto, não um limite universal do UDP. Para evitar fragmentação IP, o protótipo segmenta relatórios maiores na camada de aplicação, incluindo sessão, sequência, índice e quantidade de partes. O Módulo 3 precisa implementar a remontagem e confirmar esse limite antes da integração.

## 10. Estado implementado e verificação

- `avaliador.py`: comparações numéricas `<`, `=` e `>`, estado atual e contagens totais por regra e IED, com acesso sincronizado.
- `protocolo.py`: validação JSON/UTF-8 para os perfis M1/M2/M3, normalização das mensagens e controle de sequência/sessão.
- `condicao_composta.py`: até quatro predicados unidos por E, com seletores numéricos M1, estado enumerado M2 e booleano M3, cache, validade de dados e contagem por IED distinto.
- `trabalhador.py`: uma thread e uma fila FIFO limitada por condição. A capacidade padrão é 256; ao lotar, descarta o pedido novo e contabiliza a perda.
- `processador.py`: valida/admite na recepção e distribui lotes sem esperar as threads de condição. Regras numéricas M1 simples podem acompanhar um IED ou qualquer IED; condições compostas usam IDs explícitos por predicado nesta versão.
- `publicacao.py`: monta o relatório `101/1` com total acumulado, total da janela, resultados por IED, estados e descartes. Divide o conteúdo em partes JSON de até 1.200 bytes (máximo padrão de 64 partes) e agenda a entrega periódica a uma função de transporte, sem abrir um socket.
- `interface.py`: interface Tkinter para registrar regras simples M1 ou condições com até quatro predicados em tempo de execução, exibir estados e configurar a comunicação.
- `persistencia.py`: salva/restaura definições de condições em `dados/condicoes_m4.json`; dados de sensores, estados e contadores começam novos a cada execução.
- `simulador.py`: envia datagramas de teste M1/M2/M3 para a porta configurada, permitindo exercitar o receptor e as condições sem os módulos reais.
- `monitor_relatorios.py`: recebe relatórios UDP `101/1` localmente e exibe um resumo de cada datagrama.
- `receptor_udp.py`: recebe datagramas em uma thread, encaminha bytes ao processador e mantém diagnósticos de entradas inválidas.
- `transporte.py`: transporte UDP IPv4 com host e porta obrigatórios na configuração; não presume o destino do grupo. Pode ser passado ao publicador e envia as partes em ordem.
- `test_m4.py`: testes automatizados com a biblioteca padrão `unittest`, incluindo pacotes M1/M2 de referência, deduplicação das cópias de TRIP, pacotes locais M3, montagem de condições pela interface, persistência, resumo de relatórios e fluxo UDP M1 → M4 → relatório M3 em `localhost`. Para executá-los na pasta raiz: `python -m unittest discover -s prototipo -p "test*.py" -v`.

As filas cheias são reportadas na resposta da recepção e acumuladas por condição; a idade do dado inclui o tempo passado na fila. Medições simples M1 com mais de 500 ms na fila não são contadas e deixam o estado do IED indeterminado. `snapshots()` também torna indeterminado o estado M1 que ultrapassou 500 ms sem nova medição e recalcula a validade antes de retornar resultados. `publicacao.py` zera os contadores da janela sob o bloqueio individual de cada condição e preserva os totais acumulados; portanto, os cortes de várias condições não são um retrato global atômico. `aguardar_processamento()` é uma ferramenta de drenagem e verificação, não faz parte do caminho normal de recepção.

O protótipo tem interface gráfica e configuração de condições, mas os endereços exibidos são valores de demonstração. O receptor e o transporte UDP foram testados em `localhost`. Os pacotes de exemplo do contrato do M2 foram alimentados no M4 por testes automatizados; isso verifica a compatibilidade do adaptador com os exemplos publicados, não uma execução conjunta com o programa do colega. O M3 real ainda não foi conectado e precisa confirmar os pacotes de entrada e a remontagem de relatórios segmentados. O envio UDP confirma que o sistema operacional aceitou cada datagrama, não que o destinatário real o recebeu. Se a montagem ou o callback de transporte falhar, as ocorrências da janela são devolvidas aos contadores.
