# Módulo 4 — Monitoramento de condições

Protótipo acadêmico da disciplina **Sistemas Computacionais em Tempo Real**. O Módulo 4 recebe medições e estados dos Módulos 1, 2 e 3, avalia condições cadastradas, contabiliza ocorrências e publica relatórios para o Módulo 3.

> **Estado da integração:** o fluxo foi exercitado localmente com simulador e monitor UDP. Os endereços, portas e formatos de mensagens de M2/M3 ainda precisam ser confirmados com o grupo. O simulador não substitui os módulos reais.

## Visão do sistema

```mermaid
flowchart LR
    M1[Módulo 1<br/>medições] -->|JSON sobre UDP| M4[Módulo 4<br/>validação e avaliação]
    M2[Módulo 2<br/>estado de proteção] -->|JSON sobre UDP| M4
    M3[Módulo 3<br/>estado de supervisão] -->|JSON sobre UDP| M4
    M4 -->|relatório 101/1<br/>JSON sobre UDP| M3
    UI[Interface Tkinter<br/>cadastro e acompanhamento] <--> M4
    SIM[Simulador local] -. ensaio .-> M4
    MON[Monitor local de relatórios] -. ensaio .-> M4
```

O fluxo interno é: **recepção → validação/normalização → distribuição às condições → avaliação e contagem → relatório periódico**. As definições das condições podem ser restauradas entre execuções; medições, estados e contadores são reiniciados, pois os dados anteriores podem estar vencidos.

## O que está implementado

- Interface gráfica para cadastrar condições simples e compostas (predicados combinados por **E**), acompanhar estado, ocorrências acumuladas e ocorrências da janela, e excluir condições.
- Recepção UDP e validação dos pacotes M1 `99/1` do formato aceito pelo M2 de referência, além dos eventos M2 `101/1` (TRIP) e `101/2` (fim do evento). Também mantém o perfil local de estados de M2/M3 para a demonstração.
- Avaliação concorrente das condições com uma fila e uma thread por condição.
- Persistência das definições cadastradas em `dados/condicoes_m4.json`.
- Montagem e envio periódico de relatórios `101/1`, com contagens e estados; segmentação de relatórios longos.
- Simulador de entradas M1/M2/M3 e monitor local dos relatórios de saída.
- Testes automatizados com `unittest`, incluindo validação, condições, persistência, publicação e fluxo UDP local.

## Requisitos

- Python 3.10 ou mais recente.
- Nenhuma dependência de terceiros: interface e testes usam a biblioteca padrão.

## Executar no Windows

Abra o PowerShell na pasta deste repositório.

**Terminal 1 — monitor dos relatórios enviados:**

```powershell
python -m prototipo.monitor_relatorios
```

**Terminal 2 — interface do Módulo 4:**

```powershell
python -m prototipo.interface
```

Na interface, cadastre uma condição de teste e clique em **Iniciar comunicação**. Para o ensaio local, o perfil inicial usa entrada `0.0.0.0:12345`, destino `127.0.0.1:12346` e publicação a cada 500 ms. Esses valores são provisórios.

**Terminal 3 — enviar pacotes simulados:**

```powershell
python -m prototipo.simulador --modulo todos --quantidade 10 --intervalo-ms 100
```

O simulador envia 10 pacotes de cada módulo (30 no total). A interface deve contabilizar os recebimentos e atualizar as condições compatíveis; o monitor deve mostrar os relatórios recebidos em `localhost`. Para encerrar o monitor, use `Ctrl+C`.

Para uma demonstração em etapas, cadastre uma condição composta para MU 7 (corrente A RMS > 30 A **E** M2 `estado = trip`, função 50). Envie primeiro uma medição M1 e depois o evento de trip:

```powershell
python -m prototipo.simulador --modulo m1 --quantidade 1 --corrente-a 350
python -m prototipo.simulador_m2_referencia
python -m prototipo.simulador --modulo m3 --quantidade 1 --monitorada sim
```

O M2 de referência emite três cópias do mesmo TRIP; o M4 deve contar uma única ocorrência. A execução com `--com-fim-evento` envia o 101/2 e a condição de trip passa a não atendida, mantendo o acumulado.

Para reproduzir os **eventos do Módulo 2 de referência** (três cópias 101/1 com o mesmo `idEventoProtecao`):

```powershell
python -m prototipo.simulador_m2_referencia
```

Para também enviar o pacote 101/2 que encerra o evento e deixa a proteção em estado normal:

```powershell
python -m prototipo.simulador_m2_referencia --com-fim-evento
```

O simulador M1/M3 do protótipo também pode ser executado separadamente com `--modulo m1` ou `--modulo m3`. O M3 continua usando o formato provisório local até o grupo fornecer um pacote real.

Para explorar entradas que não satisfazem as regras, consulte:

```powershell
python -m prototipo.simulador --help
```

## Testes

Na raiz do repositório:

```powershell
python -m unittest discover -s prototipo -p "test*.py" -v
```

Os 99 testes rodam sem hardware e sem conexão com os módulos reais. Um sucesso do envio UDP local comprova o fluxo no ambiente de ensaio; não comprova interoperabilidade com o Módulo 3 do grupo.

## Estrutura

```text
├── README.md                         visão geral e guia de execução
├── .gitignore                        exclui estado local, caches e artefatos
├── prototipo/
│   ├── interface.py                  interface Tkinter
│   ├── protocolo.py                  leitura, validação e normalização
│   ├── receptor_udp.py               entrada de datagramas
│   ├── processador.py                distribuição e processamento
│   ├── avaliador.py                  avaliação de condições simples
│   ├── condicao_composta.py          condições compostas
│   ├── trabalhador.py                fila e thread de condição
│   ├── persistencia.py                gravação das definições
│   ├── publicacao.py                  relatórios periódicos 101/1
│   ├── transporte.py                  saída UDP
│   ├── simulador.py                   fonte local de pacotes de teste
│   ├── simulador_m2_referencia.py     eventos M2 101/1 e 101/2 do contrato do colega
│   ├── monitor_relatorios.py          monitor local de saída
│   └── test_m4.py                     testes automatizados
└── docs/
    ├── contrato-pacotes-v0.1.md       esquemas e pendências de integração
    └── relatorio-modulo4.pdf          relatório do projeto
```

## Documentos

- [Relatório do Módulo 4](docs/relatorio-modulo4.pdf): requisitos, modelagem, decisões e verificação.
- [Contrato de pacotes v0.1](docs/contrato-pacotes-v0.1.md): formatos atualmente tratados pelo protótipo e pontos que dependem de acordo do grupo.
- [README detalhado do protótipo](prototipo/README.md): notas de uso e responsabilidades de cada módulo de código.

## Limites conhecidos

- Os endereços e portas da demonstração são locais e provisórios.
- Os formatos de estado de M2/M3 e alguns campos adicionais de M1 precisam ser confirmados pelos respectivos produtores.
- O formato de eventos do M2 de referência foi conferido no repositório do colega; confirme que a versão que ele executa corresponde a esse contrato.
- Ainda não recebemos um pacote real do Módulo 3. A demonstração M3 usa o formato provisório do simulador.
- A saída é UDP: a contagem de datagramas enviados não é uma confirmação de recebimento pelo destinatário. A confirmação do monitor vale apenas para o ensaio local.
- O Módulo 3 precisa confirmar o esquema e a remontagem dos relatórios segmentados antes da integração real.

## Créditos e licença

Este repositório documenta o protótipo acadêmico do Módulo 4. A organização foi inspirada na clareza documental de repositórios de referência da turma; o código e os textos de Módulo 2 não foram copiados. Os arquivos de outros estudantes e os slides da disciplina não fazem parte deste repositório.

Não foi definida uma licença de redistribuição para o código. Consulte o autor antes de reutilizar fora do contexto acadêmico.
