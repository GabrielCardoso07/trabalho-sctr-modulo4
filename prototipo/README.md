# Protótipo do Módulo 4

Este protótipo recebe pacotes JSON dos módulos 1, 2 e 3, avalia condições e monta relatórios JSON `101/1` para o Módulo 3. A comunicação é UDP configurável. O adaptador reconhece o formato `99/1` do M1 e os eventos `101/1` e `101/2` do M2 documentados pelo repositório de referência do colega. Os campos do Módulo 3 e o destino real ainda precisam ser confirmados com o grupo.

## Abrir a interface

Na pasta raiz do projeto, execute:

```powershell
python -m prototipo.interface
```

A janela permite cadastrar condições durante a execução. Cada condição tem um identificador e um nome. Adicione de um a quatro predicados; o protótipo combina os predicados com **E**. Uma condição M1 simples pode acompanhar uma MU específica ou qualquer MU. Condições compostas usam identificadores de IED explícitos.

As definições das condições são salvas automaticamente em `dados/condicoes_m4.json` e restauradas ao abrir o programa. Estados, contadores e dados recebidos não são restaurados; eles começam zerados/indeterminados, pois as medições da execução anterior já podem estar vencidas. Para remover uma condição, selecione sua linha e use **Excluir selecionada**; a interface pede confirmação e atualiza o arquivo salvo.

A interface inicia a rede somente quando você seleciona **Iniciar comunicação**. Os campos começam com o perfil de demonstração `0.0.0.0:12345` para entrada e `127.0.0.1:12346` para saída. Ajuste-os ao contrato confirmado pelo grupo antes da integração real. A publicação é programada a cada 500 ms.

## Testar a interface com pacotes simulados

1. Abra a interface e cadastre uma condição M1 para corrente RMS da fase A maior que `300 A`, usando a MU `7`.
2. Opcionalmente, cadastre condições para M2 (`estado = trip`, função `50`) e M3 (`monitorada = True`), também para a MU `7`. Você também pode combinar predicados em uma condição composta.
3. Clique em **Iniciar comunicação**. Em outro terminal, na pasta raiz do projeto, execute:

   ```powershell
   python -m prototipo.simulador --modulo todos --quantidade 10 --intervalo-ms 100
   ```

   Para exercitar os eventos 101/1 do Módulo 2 de referência (inclui as três cópias com o mesmo ID de evento), execute `python -m prototipo.simulador_m2_referencia`. Acrescente `--com-fim-evento` para também enviar o 101/2 e observar o estado voltar para normal.

   O simulador envia 10 pacotes de cada módulo, 30 no total, para `127.0.0.1:12345`. A tela deve mostrar os pacotes recebidos e processados, sem erros, e as condições correspondentes devem mudar de estado e acumular ocorrências.

Para enviar apenas um módulo, use `--modulo m1`, `--modulo m2` ou `--modulo m3`. Para observar condições não satisfeitas, por exemplo, use `--corrente-a 200`, `--estado-m2 normal` ou `--monitorada nao`. O simulador é apenas uma fonte de teste e não substitui os módulos reais nem confirma os contratos do grupo.

## Conferir relatórios enviados pelo M4

Com a comunicação ativa e o campo **Porta M3** configurado como `12346`, abra outro terminal e execute:

```powershell
python -m prototipo.monitor_relatorios
```

O monitor escuta em `127.0.0.1:12346` e resume cada datagrama recebido, incluindo URI, sequência, parte, contagens e estados de condição. Para limitar a captura, informe `--quantidade 5`; para parar o modo contínuo, use `Ctrl+C`. A mensagem aparecer no monitor confirma a recepção local do datagrama, mas não a compatibilidade com o Módulo 3 real.

## Rodar os testes

Na pasta raiz do projeto, execute:

```powershell
python -m unittest discover -s . -p "test*.py" -v
```

Os testes incluem validação de pacotes, regras simples e compostas, threads e filas, validade temporal, montagem e segmentação de relatórios, recuperação após falha e um fluxo completo de M1 → M4 → M3 usando sockets UDP em `localhost`.

## Organização

- `protocolo.py`: valida e normaliza JSON de entrada.
- `avaliador.py`, `condicao_composta.py` e `processador.py`: cadastram, avaliam e contam condições.
- `trabalhador.py`: mantém uma thread e uma fila por condição.
- `interface.py`: interface Tkinter e cadastro dinâmico.
- `persistencia.py`: grava e restaura definições de condições em JSON, sem dados temporais ou contadores.
- `simulador.py`: envia pacotes provisórios M1/M2/M3 por UDP para ensaio local.
- `monitor_relatorios.py`: recebe e resume relatórios `101/1` em UDP para ensaio local.
- `publicacao.py`: relatório periódico `101/1` e segmentação por tamanho.
- `receptor_udp.py` e `transporte.py`: comunicação UDP configurável.
- `../docs/contrato-pacotes-v0.1.md`: campos aceitos, formatos de referência e pendências de integração.
- `simulador_m2_referencia.py`: emite as três cópias do 101/1 e, opcionalmente, o 101/2.
- O Módulo 2 de referência emite três cópias do evento `101/1` com `numPct` distintos e `idEventoProtecao` comum. O processador deduplica essas cópias pelo identificador do evento. `101/2` transforma a observação de proteção para `normal`.
