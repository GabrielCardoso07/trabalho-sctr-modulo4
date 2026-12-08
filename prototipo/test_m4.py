"""Testes automatizados do decodificador, avaliador e fluxo M1/M2/M3 do M4."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
from socket import AF_INET, SOCK_DGRAM, socket
from threading import Event
from time import monotonic_ns
from unittest.mock import patch
import unittest
from uuid import uuid4

from prototipo.avaliador import Condicao, ContadorCondicao
from prototipo.condicao_composta import CondicaoComposta, PredicadoM4
from prototipo.interface import construir_condicao, construir_predicado
from prototipo.processador import ProcessadorM4, RegraNumericaM1
from prototipo.publicacao import MontadorRelatorioM4, PublicadorPeriodico
from prototipo.persistencia import ErroArquivoCondicoes, RepositorioCondicoes
from prototipo.receptor_udp import ReceptorUdp
from prototipo.monitor_relatorios import resumir_datagrama
from prototipo.simulador import montar_pacotes_simulados
from prototipo.simulador_m2_referencia import (
    montar_fim_evento_referencia,
    montar_trip_referencia,
)
from prototipo.protocolo import (
    ControleSequencia,
    ErroDeProtocolo,
    Observacao,
    ResultadoSequencia,
    codificar_json_utf8,
    decodificar_estado_m2,
    decodificar_estado_m3,
    decodificar_medicao_m1,
    decodificar_pacote_m4,
)
from prototipo.trabalhador import ErroTrabalhador, TrabalhadorCondicao
from prototipo.transporte import TransporteUdp


def pacote_padrao(**alteracoes: object) -> dict[str, object]:
    pacote: dict[str, object] = {
        "URI": "99/1",
        "versao": 1,
        "origemModulo": 1,
        "idMU": 7,
        "sessaoOrigem": "mu7-a",
        "numPct": 1,
        "timpeStamping": "2026-11-16T15:42:10.120Z",
        "freqEnvioMS": 100,
        "medidas": [
            {
                "fase": "A",
                "corrente": 350.0,
                "tensao": 127.0,
                "tipoMedida": "RMS",
                "unidadeCorrente": "A",
                "unidadeTensao": "V",
            }
        ],
    }
    pacote.update(alteracoes)
    return pacote


def bytes_json(pacote: object) -> bytes:
    return json.dumps(pacote, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def observacao_teste(
    *, ied: int = 7, sessao: str = "sessao-a", sequencia: int = 1
) -> Observacao:
    return Observacao(
        uri="99/1",
        origem_modulo=1,
        id_ied=ied,
        sessao_origem=sessao,
        sequencia=sequencia,
        timestamp_utc="2026-11-16T15:42:10.120Z",
        frequencia_envio_ms=100,
        campo="corrente",
        fase="A",
        modalidade="RMS",
        valor=350.0,
        unidade="A",
    )


def pacote_m2(*, seq: int = 1, ied: int = 7, sessao: str = "m2-a", estado: str = "trip") -> dict[str, object]:
    return {
        "URI": "protecao/estado",
        "versao": 1,
        "origemModulo": 2,
        "idMU": ied,
        "sessaoOrigem": sessao,
        "numPct": seq,
        "timestampUtc": "2026-11-16T15:42:10.120Z",
        "funcao": "50",
        "estado": estado,
    }


def pacote_m1_referencia(*, seq: int = 1, corrente: float = 41.237) -> dict[str, object]:
    """99/1 no formato que o Módulo 2 de referência recebe do Módulo 1."""
    return {
        "uri": "99/1",
        "versaoSchema": "1.0",
        "idMU": 7,
        "svID": "MU07",
        "numPct": seq,
        "smpCnt": seq,
        "timeStamping": "2026-12-08T14:32:05.470Z",
        "medidas": [{"fase": "A", "corrente": corrente, "qualidade": "BOA", "flags": []}],
    }


def pacote_evento_m2_referencia(
    *, evento: str = "TRIP", seq: int = 1, copia: int = 1, id_evento: int = 42
) -> dict[str, object]:
    """101/1 ou 101/2 no formato real publicado pelo Módulo 2 de referência."""
    pacote: dict[str, object] = {
        "uri": "101/1" if evento == "TRIP" else "101/2",
        "versaoSchema": "1.0",
        "evento": evento,
        "idOrigem": "M2",
        "numPct": seq,
        "idMU": 7,
        "svID": "MU07",
        "idEventoProtecao": id_evento,
        "funcao": "50",
        "teste": False,
    }
    if evento == "TRIP":
        pacote.update({
            "copia": copia,
            "fase": "A",
            "corrente": 41.237,
            "ajuste": 30.0,
            "timeStampingMedida": "2026-12-08T14:32:05.470Z",
            "timeStampingRecepcao": "2026-12-08T14:32:05.471Z",
            "timeStampingTrip": "2026-12-08T14:32:05.472Z",
        })
    else:
        pacote.update({
            "timeStampingFim": "2026-12-08T14:32:06.852Z",
            "duracaoMs": 1380,
        })
    return pacote


def pacote_m3(*, seq: int = 1, ied: int = 7, sessao: str = "m3-a", monitorada: bool = True) -> dict[str, object]:
    return {
        "URI": "supervisor/estado",
        "versao": 1,
        "origemModulo": 3,
        "idMU": ied,
        "sessaoOrigem": sessao,
        "numPct": seq,
        "timestampUtc": "2026-11-16T15:42:10.120Z",
        "monitorada": monitorada,
    }


class TesteTrabalhadorCondicao(unittest.TestCase):
    def test_fila_limitada_descarta_e_preserva_ordem(self) -> None:
        iniciou = Event()
        liberar = Event()
        processadas: list[int] = []

        def avaliar(lote: tuple[Observacao, ...], recebido_ns: int) -> int:
            sequencia = lote[0].sequencia
            if sequencia == 10:
                iniciou.set()
                if not liberar.wait(2):
                    raise TimeoutError("teste não liberou o worker")
            processadas.append(sequencia)
            return sequencia

        trabalhador = TrabalhadorCondicao("R-WORKER", avaliar, capacidade_fila=1)
        try:
            self.assertTrue(trabalhador.enfileirar((observacao_teste(sequencia=10),), 10))
            self.assertTrue(iniciou.wait(1))
            self.assertTrue(trabalhador.enfileirar((observacao_teste(sequencia=11),), 11))
            self.assertFalse(trabalhador.enfileirar((observacao_teste(sequencia=12),), 12))
            self.assertEqual(trabalhador.descartes, 1)
            liberar.set()
            trabalhador.aguardar(timeout_s=1)
            self.assertEqual(processadas, [10, 11])
            self.assertEqual(trabalhador.processadas, 2)
            self.assertEqual(trabalhador.ultimo_resultado, 11)
        finally:
            liberar.set()
            trabalhador.encerrar(timeout_s=1)

    def test_threads_de_condicoes_diferentes_progridem_independentemente(self) -> None:
        iniciou_lenta = Event()
        liberar_lenta = Event()
        terminou_rapida = Event()

        def lenta(lote: tuple[Observacao, ...], recebido_ns: int) -> None:
            iniciou_lenta.set()
            liberar_lenta.wait(2)

        def rapida(lote: tuple[Observacao, ...], recebido_ns: int) -> None:
            terminou_rapida.set()

        worker_lento = TrabalhadorCondicao("R-lenta", lenta)
        worker_rapido = TrabalhadorCondicao("R-rapida", rapida)
        try:
            worker_lento.enfileirar((observacao_teste(),), 1)
            self.assertTrue(iniciou_lenta.wait(1))
            worker_rapido.enfileirar((observacao_teste(),), 1)
            self.assertTrue(terminou_rapida.wait(1))
            self.assertEqual(worker_lento.pendentes, 1)
            self.assertEqual(worker_rapido.descartes, 0)
        finally:
            liberar_lenta.set()
            worker_lento.encerrar(timeout_s=1)
            worker_rapido.encerrar(timeout_s=1)

    def test_falha_do_callback_e_exposta_ao_chamador(self) -> None:
        def falhar(lote: tuple[Observacao, ...], recebido_ns: int) -> None:
            raise ValueError("erro controlado do teste")

        trabalhador = TrabalhadorCondicao("R-erro", falhar)
        try:
            trabalhador.enfileirar((observacao_teste(),), 1)
            with self.assertRaises(ErroTrabalhador):
                trabalhador.aguardar(timeout_s=1)
            self.assertIn("ValueError", trabalhador.erro or "")
        finally:
            trabalhador.encerrar(timeout_s=1)

    def test_capacidade_invalida_e_rejeitada(self) -> None:
        for capacidade in (0, -1, True, 1.5):
            with self.subTest(capacidade=capacidade), self.assertRaises(ValueError):
                TrabalhadorCondicao("R-invalid", lambda *_: None, capacidade_fila=capacidade)


class TesteDecodificador(unittest.TestCase):
    def test_decodifica_corrente_e_tensao(self) -> None:
        observacoes = decodificar_medicao_m1(bytes_json(pacote_padrao()))
        self.assertEqual(len(observacoes), 2)
        self.assertEqual(
            [(o.campo, o.fase, o.valor, o.unidade) for o in observacoes],
            [("corrente", "A", 350.0, "A"), ("tensao", "A", 127.0, "V")],
        )
        self.assertEqual(observacoes[0].timestamp_utc, "2026-11-16T15:42:10.120Z")

    def test_decodifica_medicao_real_m1_aceita_pelo_m2_do_colega(self) -> None:
        observacoes = decodificar_pacote_m4(bytes_json(pacote_m1_referencia()))
        self.assertEqual(len(observacoes), 1)
        self.assertEqual(
            (observacoes[0].origem_modulo, observacoes[0].id_ied,
             observacoes[0].campo, observacoes[0].modalidade,
             observacoes[0].valor, observacoes[0].unidade),
            (1, 7, "corrente", "RMS", 41.237, "A"),
        )

    def test_aceita_timestamp_canonico(self) -> None:
        pacote = pacote_padrao()
        pacote["timestampUtc"] = pacote.pop("timpeStamping")
        resultado = decodificar_medicao_m1(bytes_json(pacote))
        self.assertEqual(resultado[0].timestamp_utc, "2026-11-16T15:42:10.120Z")

    def test_aceita_campo_numerico_extensivel_com_unidade(self) -> None:
        pacote = pacote_padrao()
        medida = pacote["medidas"][0]  # type: ignore[index]
        medida["angTensao"] = 15.0
        medida["unidadeAngTensao"] = "grau"
        resultado = decodificar_medicao_m1(bytes_json(pacote))
        self.assertIn(("angTensao", 15.0, "grau"), [(o.campo, o.valor, o.unidade) for o in resultado])

    def test_aceita_modalidade_urgente_instantanea(self) -> None:
        pacote = pacote_padrao(
            URI="99/2",
            variavelDescrepante=["corrente"],
            faseDescrepante=["A"],
        )
        medida = pacote["medidas"][0]  # type: ignore[index]
        medida["tipoMedida"] = "instantanea"
        resultado = decodificar_medicao_m1(bytes_json(pacote))
        self.assertTrue(all(o.modalidade == "instantanea" for o in resultado))
        self.assertEqual(resultado[0].variaveis_descrepantes, ("corrente",))
        self.assertEqual(resultado[0].fases_descrepantes, ("A",))

    def test_99_2_exige_listas_de_variaveis_e_fases_coerentes(self) -> None:
        base = {
            "URI": "99/2",
            "variavelDescrepante": ["corrente"],
            "faseDescrepante": ["A"],
        }
        invalidos = (
            {"URI": "99/2", "faseDescrepante": ["A"]},
            {**base, "variavelDescrepante": "corrente"},
            {**base, "variavelDescrepante": [""]},
            {**base, "faseDescrepante": ["X"]},
            {**base, "variavelDescrepante": ["freq"]},
        )
        for campos in invalidos:
            with self.subTest(campos=campos), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(bytes_json(pacote_padrao(**campos)))

    def test_rejeita_99_1_com_modalidade_instantanea(self) -> None:
        pacote = pacote_padrao()
        pacote["medidas"][0]["tipoMedida"] = "instantanea"  # type: ignore[index]
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(bytes_json(pacote))

    def test_rejeita_timestamps_divergentes(self) -> None:
        pacote = pacote_padrao(timestampUtc="2026-11-16T15:42:11.120Z")
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(bytes_json(pacote))

    def test_rejeita_uri_com_tipo_incorreto(self) -> None:
        for uri in (None, [], {}, 99):
            with self.subTest(uri=uri), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(bytes_json(pacote_padrao(URI=uri)))

    def test_rejeita_json_invalido_ou_nao_utf8(self) -> None:
        for conteudo in (b"{", b"\xff", b"NaN", b"[]"):
            with self.subTest(conteudo=conteudo), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(conteudo)

    def test_rejeita_chaves_json_duplicadas(self) -> None:
        texto = (
            '{"URI":"99/1","versao":1,"versao":1,"origemModulo":1}'
        ).encode("utf-8")
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(texto)

    def test_rejeita_numero_nao_finito(self) -> None:
        pacote = pacote_padrao()
        pacote["medidas"][0]["corrente"] = math.inf  # type: ignore[index]
        conteudo = json.dumps(pacote).encode("utf-8")
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(conteudo)

    def test_rejeita_inteiro_grande_demais_para_float(self) -> None:
        pacote = pacote_padrao()
        pacote["medidas"][0]["corrente"] = 10**1000  # type: ignore[index]
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(bytes_json(pacote))

    def test_rejeita_cabecalho_invalido(self) -> None:
        alteracoes = (
            {"versao": 2},
            {"origemModulo": 2},
            {"idMU": True},
            {"numPct": -1},
            {"sessaoOrigem": " "},
            {"freqEnvioMS": 0},
            {"timpeStamping": "ontem"},
        )
        for alteracao in alteracoes:
            with self.subTest(alteracao=alteracao), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(bytes_json(pacote_padrao(**alteracao)))

    def test_rejeita_lista_de_medidas_invalida(self) -> None:
        for medidas in ([], [1], [{"fase": "A", "corrente": 1, "unidadeCorrente": "A", "tipoMedida": "RMS"}] * 5):
            with self.subTest(medidas=medidas), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(bytes_json(pacote_padrao(medidas=medidas)))

    def test_rejeita_fase_valor_unidade_ou_medida_invalida(self) -> None:
        casos = (
            {"fase": "X", "corrente": 1, "unidadeCorrente": "A", "tipoMedida": "RMS"},
            {"fase": "A", "corrente": True, "unidadeCorrente": "A", "tipoMedida": "RMS"},
            {"fase": "A", "corrente": 1, "unidadeCorrente": "V", "tipoMedida": "RMS"},
            {"fase": "A", "corrente": 1, "tipoMedida": "RMS"},
            {"fase": "A", "corrente": 1, "unidadeTensao": "V", "tipoMedida": "RMS"},
            {"fase": "A", "tipoMedida": "RMS"},
        )
        for medida in casos:
            with self.subTest(medida=medida), self.assertRaises(ErroDeProtocolo):
                decodificar_medicao_m1(bytes_json(pacote_padrao(medidas=[medida])))

    def test_rejeita_medida_repetida_na_mesma_fase(self) -> None:
        pacote = pacote_padrao()
        pacote["medidas"].append(pacote["medidas"][0])  # type: ignore[index]
        with self.assertRaises(ErroDeProtocolo):
            decodificar_medicao_m1(bytes_json(pacote))

    def test_rejeita_tipo_de_entrada_incorreto(self) -> None:
        with self.assertRaises(TypeError):
            decodificar_medicao_m1("não é bytes")  # type: ignore[arg-type]


class TesteCodificador(unittest.TestCase):
    def test_codifica_utf8_compacto_e_preserva_unicode(self) -> None:
        pacote = {"URI": "101/1", "mensagem": "condição atendida"}
        codificado = codificar_json_utf8(pacote)
        self.assertIn("condição".encode("utf-8"), codificado)
        self.assertEqual(json.loads(codificado.decode("utf-8")), pacote)

    def test_rejeita_nan_e_objeto_nao_codificavel(self) -> None:
        for pacote in ({"valor": math.nan}, {"objeto": object()}):
            with self.subTest(pacote=pacote), self.assertRaises(ErroDeProtocolo):
                codificar_json_utf8(pacote)

    def test_rejeita_raiz_que_nao_seja_dicionario(self) -> None:
        with self.assertRaises(TypeError):
            codificar_json_utf8([1, 2])  # type: ignore[arg-type]


class TesteDecodificadoresDeEstado(unittest.TestCase):
    def test_decodifica_estado_m2(self) -> None:
        observacao, = decodificar_estado_m2(bytes_json(pacote_m2()))
        self.assertEqual(observacao.origem_modulo, 2)
        self.assertEqual(observacao.campo, "estado")
        self.assertEqual(observacao.funcao, "50")
        self.assertEqual(observacao.valor, "trip")
        self.assertIsNone(observacao.unidade)

    def test_decodifica_estado_m3(self) -> None:
        observacao, = decodificar_estado_m3(bytes_json(pacote_m3(monitorada=False)))
        self.assertEqual(observacao.origem_modulo, 3)
        self.assertEqual(observacao.campo, "monitorada")
        self.assertIs(observacao.valor, False)

    def test_decodifica_evento_101_1_real_do_m2(self) -> None:
        observacao, = decodificar_pacote_m4(bytes_json(pacote_evento_m2_referencia()))
        self.assertEqual((observacao.uri, observacao.origem_modulo, observacao.id_ied), ("101/1", 2, 7))
        self.assertEqual((observacao.campo, observacao.valor, observacao.funcao), ("estado", "trip", "50"))
        self.assertEqual((observacao.id_evento_protecao, observacao.tipo_evento), (42, "TRIP"))

    def test_decodifica_fim_evento_101_2_real_do_m2(self) -> None:
        observacao, = decodificar_pacote_m4(
            bytes_json(pacote_evento_m2_referencia(evento="FIM_EVENTO", seq=4))
        )
        self.assertEqual((observacao.uri, observacao.valor), ("101/2", "normal"))
        self.assertEqual((observacao.id_evento_protecao, observacao.tipo_evento), (42, "FIM_EVENTO"))

    def test_simulador_m2_produz_trip_triplicado_e_fim_no_esquema_de_referencia(self) -> None:
        trips = montar_trip_referencia(
            id_mu=7, id_evento=42, funcao="50", corrente=41.237, ajuste=30.0
        )
        self.assertEqual(len(trips), 3)
        decodificados = [decodificar_pacote_m4(pacote)[0] for pacote in trips]
        self.assertEqual([o.tipo_evento for o in decodificados], ["TRIP"] * 3)
        self.assertEqual([o.id_evento_protecao for o in decodificados], [42] * 3)
        self.assertEqual([o.sequencia for o in decodificados], [1, 2, 3])
        fim = decodificar_pacote_m4(
            montar_fim_evento_referencia(id_mu=7, id_evento=42, funcao="50", duracao_ms=300)
        )[0]
        self.assertEqual((fim.tipo_evento, fim.valor), ("FIM_EVENTO", "normal"))

    def test_rejeita_estado_m2_ou_booleano_m3_invalido(self) -> None:
        with self.assertRaises(ErroDeProtocolo):
            decodificar_estado_m2(bytes_json(pacote_m2(estado="desconhecido")))
        with self.assertRaises(ErroDeProtocolo):
            decodificar_estado_m3(bytes_json(pacote_m3(monitorada=1)))

    def test_dispatch_por_uri_dos_tres_modulos(self) -> None:
        self.assertEqual(decodificar_pacote_m4(bytes_json(pacote_padrao()))[0].origem_modulo, 1)
        self.assertEqual(decodificar_pacote_m4(bytes_json(pacote_m2()))[0].origem_modulo, 2)
        self.assertEqual(decodificar_pacote_m4(bytes_json(pacote_m3()))[0].origem_modulo, 3)

    def test_dispatch_rejeita_uri_com_tipo_incorreto(self) -> None:
        for uri in ([], {}, None, 99):
            with self.subTest(uri=uri), self.assertRaises(ErroDeProtocolo):
                decodificar_pacote_m4(bytes_json(pacote_padrao(URI=uri)))

    def test_rejeita_origem_que_nao_corresponde_ao_uri(self) -> None:
        pacote = pacote_m2()
        pacote["origemModulo"] = 3
        with self.assertRaises(ErroDeProtocolo):
            decodificar_estado_m2(bytes_json(pacote))


class TesteControleSequencia(unittest.TestCase):
    def test_classifica_nova_duplicada_atrasada_e_lacuna(self) -> None:
        controle = ControleSequencia()
        self.assertEqual(controle.admitir(observacao_teste(sequencia=5)), ResultadoSequencia.NOVA)
        self.assertEqual(controle.admitir(observacao_teste(sequencia=5)), ResultadoSequencia.DUPLICADA)
        self.assertEqual(controle.admitir(observacao_teste(sequencia=4)), ResultadoSequencia.ATRASADA)
        self.assertEqual(controle.admitir(observacao_teste(sequencia=6)), ResultadoSequencia.NOVA)
        self.assertEqual(controle.admitir(observacao_teste(sequencia=9)), ResultadoSequencia.LACUNA)

    def test_sessao_nova_fecha_a_anterior(self) -> None:
        controle = ControleSequencia()
        controle.admitir(observacao_teste(sessao="a", sequencia=10))
        self.assertEqual(
            controle.admitir(observacao_teste(sessao="b", sequencia=0)),
            ResultadoSequencia.NOVA_SESSAO,
        )
        self.assertEqual(
            controle.admitir(observacao_teste(sessao="a", sequencia=11)),
            ResultadoSequencia.SESSAO_ENCERRADA,
        )

    def test_fluxos_de_ieds_diferentes_sao_independentes(self) -> None:
        controle = ControleSequencia()
        controle.admitir(observacao_teste(ied=7, sessao="a", sequencia=4))
        self.assertEqual(
            controle.admitir(observacao_teste(ied=8, sessao="a", sequencia=4)),
            ResultadoSequencia.NOVA,
        )

    def test_admite_apenas_uma_copia_em_chamadas_concorrentes(self) -> None:
        controle = ControleSequencia()
        observacao = observacao_teste(sequencia=1)
        with ThreadPoolExecutor(max_workers=8) as executor:
            resultados = list(executor.map(controle.admitir, [observacao] * 32))
        self.assertEqual(sum(resultado.admitida for resultado in resultados), 1)
        self.assertEqual(resultados.count(ResultadoSequencia.DUPLICADA), 31)


class TesteAvaliador(unittest.TestCase):
    def test_comparacoes_e_limites(self) -> None:
        self.assertTrue(Condicao("R1", ">", 10).avaliar(11))
        self.assertFalse(Condicao("R2", ">", 10).avaliar(10))
        self.assertTrue(Condicao("R3", "=", 10).avaliar(10))
        self.assertTrue(Condicao("R4", "<", 10).avaliar(9))

    def test_conta_cada_mensagem_verdadeira_por_ied(self) -> None:
        contador = ContadorCondicao(Condicao("R1", ">", 300))
        self.assertTrue(contador.processar("MU-7", 350))
        self.assertTrue(contador.processar("MU-7", 350))
        self.assertFalse(contador.processar("MU-8", 250))
        self.assertEqual(contador.total, 2)
        self.assertEqual(contador.por_ied, {"MU-7": 2})
        self.assertEqual(contador.estado_por_ied, {"MU-7": True, "MU-8": False})

    def test_dado_vencido_marca_estado_indeterminado(self) -> None:
        contador = ContadorCondicao(Condicao("R1", ">", 300))
        contador.processar("MU-7", 350)
        contador.marcar_indeterminada("MU-7")
        self.assertEqual(contador.snapshot()[2], {"MU-7": None})
        self.assertEqual(contador.snapshot()[0], 1)

    def test_rejeita_regra_e_valores_invalidos(self) -> None:
        for args in (("", ">", 1), ("R1", "!", 1), ("R1", ">", math.inf)):
            with self.subTest(args=args), self.assertRaises((TypeError, ValueError)):
                Condicao(*args)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            Condicao("R" * 33, ">", 1)
        contador = ContadorCondicao(Condicao("R1", ">", 0))
        for valor in (True, math.nan, "2", 10**1000):
            with self.subTest(valor=valor), self.assertRaises((TypeError, ValueError)):
                contador.processar("MU-1", valor)  # type: ignore[arg-type]

    def test_contador_e_snapshot_sao_seguros_em_chamadas_concorrentes(self) -> None:
        contador = ContadorCondicao(Condicao("R1", ">", 0))
        with ThreadPoolExecutor(max_workers=8) as executor:
            resultados = list(executor.map(lambda _: contador.processar("MU-1", 1), range(200)))
        self.assertTrue(all(resultados))
        total, por_ied, estados = contador.snapshot()
        self.assertEqual(total, 200)
        self.assertEqual(por_ied, {"MU-1": 200})
        self.assertEqual(estados, {"MU-1": True})


class TesteCondicaoComposta(unittest.TestCase):
    def criar_condicao(self) -> CondicaoComposta:
        return CondicaoComposta(
            identificador="R004",
            nome="Corrente elevada com proteção atuada",
            predicados=(
                PredicadoM4(
                    origem_modulo=1,
                    id_ied=3,
                    campo="corrente",
                    fase="A",
                    modalidade="RMS",
                    operador=">",
                    valor_esperado=15,
                    unidade="A",
                ),
                PredicadoM4(
                    origem_modulo=2,
                    id_ied=3,
                    campo="estado",
                    funcao="50",
                    operador="=",
                    valor_esperado="trip",
                ),
            ),
        )

    def test_espera_dependencias_e_conta_uma_vez_com_e(self) -> None:
        condicao = self.criar_condicao()
        medicao = decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3)) )
        parcial = condicao.atualizar_lote(medicao, recebido_ns=100)
        self.assertIsNone(parcial.situacao if parcial else None)
        estado = decodificar_estado_m2(bytes_json(pacote_m2(ied=3)))
        completo = condicao.atualizar_lote(estado, recebido_ns=200)
        self.assertIsNotNone(completo)
        assert completo is not None
        self.assertTrue(completo.situacao)
        self.assertEqual(completo.total, 1)
        self.assertEqual(completo.por_ied_total, {3: 1})

    def test_pacote_com_dois_predicados_m1_gera_uma_ocorrencia(self) -> None:
        predicados = (
            PredicadoM4(1, 7, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
            PredicadoM4(1, 7, "corrente", ">", 300, fase="B", modalidade="RMS", unidade="A"),
        )
        condicao = CondicaoComposta("R005", "Duas fases elevadas", predicados)
        pacote = pacote_padrao(
            medidas=[
                {"fase": fase, "corrente": 350, "tipoMedida": "RMS", "unidadeCorrente": "A"}
                for fase in ("A", "B")
            ]
        )
        resultado = condicao.atualizar_lote(decodificar_medicao_m1(bytes_json(pacote)), 1_000)
        self.assertIsNotNone(resultado)
        assert resultado is not None
        self.assertTrue(resultado.situacao)
        self.assertEqual(resultado.total, 1)
        self.assertEqual(resultado.por_ied_total, {7: 1})

    def test_predicado_m3_booleano(self) -> None:
        condicao = CondicaoComposta(
            "R006",
            "Corrente alta com supervisão ativa",
            (
                PredicadoM4(1, 7, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(3, 7, "monitorada", "=", True),
            ),
        )
        condicao.atualizar_lote(
            decodificar_medicao_m1(bytes_json(pacote_padrao())), 100_000
        )
        resultado = condicao.atualizar_lote(
            decodificar_estado_m3(bytes_json(pacote_m3())), 200_000
        )
        self.assertIsNotNone(resultado)
        assert resultado is not None
        self.assertTrue(resultado.situacao)
        self.assertEqual(resultado.total, 1)

    def test_dados_expirados_deixam_estado_indeterminado_sem_contar(self) -> None:
        condicao = self.criar_condicao()
        medicao = decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3)))
        estado = decodificar_estado_m2(bytes_json(pacote_m2(ied=3)))
        condicao.atualizar_lote(medicao, recebido_ns=1_000)
        condicao.atualizar_lote(estado, recebido_ns=500_001_001)
        self.assertIsNone(condicao.consultar(500_001_001))
        self.assertEqual(condicao.snapshot().total, 0)

    def test_tempo_na_fila_conta_para_validade_da_medicao(self) -> None:
        condicao = self.criar_condicao()
        medicao = decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3)))
        estado = decodificar_estado_m2(bytes_json(pacote_m2(ied=3)))
        condicao.atualizar_lote(medicao, recebido_ns=100, agora_ns=100)
        resultado = condicao.atualizar_lote(
            estado,
            recebido_ns=200,
            agora_ns=500_000_101,
        )
        assert resultado is not None
        self.assertIsNone(resultado.situacao)
        self.assertEqual(resultado.total, 0)

    def test_prazos_de_validade_propostos_para_m2_e_m3(self) -> None:
        condicao_m2 = CondicaoComposta(
            "R030",
            "Proteção atuada",
            (PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),),
        )
        condicao_m3 = CondicaoComposta(
            "R031",
            "IED supervisionada",
            (PredicadoM4(3, 7, "monitorada", "=", True),),
        )
        condicao_m2.atualizar_lote(decodificar_estado_m2(bytes_json(pacote_m2())), 100)
        condicao_m3.atualizar_lote(decodificar_estado_m3(bytes_json(pacote_m3())), 100)
        self.assertTrue(condicao_m2.consultar(1_000_000_100))
        self.assertIsNone(condicao_m2.consultar(1_000_000_101))
        self.assertTrue(condicao_m3.consultar(2_000_000_100))
        self.assertIsNone(condicao_m3.consultar(2_000_000_101))

    def test_estado_normal_faz_e_falso_e_nao_incrementa(self) -> None:
        condicao = self.criar_condicao()
        medicao = decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3)))
        normal = decodificar_estado_m2(bytes_json(pacote_m2(ied=3, estado="normal")))
        condicao.atualizar_lote(medicao, recebido_ns=1_000)
        resultado = condicao.atualizar_lote(normal, recebido_ns=2_000)
        self.assertIsNotNone(resultado)
        assert resultado is not None
        self.assertFalse(resultado.situacao)
        self.assertEqual(resultado.total, 0)

    def test_predicados_podem_apontar_para_ieds_distintos(self) -> None:
        condicao = CondicaoComposta(
            "R007",
            "Corrente alta e proteção de outra MU",
            (
                PredicadoM4(1, 3, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(2, 8, "estado", "=", "trip", funcao="50"),
            ),
        )
        condicao.atualizar_lote(
            decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3))), 100
        )
        resultado = condicao.atualizar_lote(
            decodificar_estado_m2(bytes_json(pacote_m2(ied=8))), 200
        )
        assert resultado is not None
        self.assertTrue(resultado.situacao)
        self.assertEqual(resultado.por_ied_total, {3: 1, 8: 1})

    def test_corte_de_janela_preserva_acumulados(self) -> None:
        condicao = self.criar_condicao()
        condicao.atualizar_lote(
            decodificar_medicao_m1(bytes_json(pacote_padrao(idMU=3))), 100
        )
        condicao.atualizar_lote(
            decodificar_estado_m2(bytes_json(pacote_m2(ied=3))), 200
        )
        publicado = condicao.cortar_janela()
        depois = condicao.snapshot()
        self.assertEqual((publicado.total, publicado.janela), (1, 1))
        self.assertEqual((depois.total, depois.janela), (1, 0))
        self.assertEqual(depois.por_ied_total, {3: 1})
        self.assertEqual(depois.por_ied_janela, {3: 0})

    def test_rejeita_condicao_ou_predicado_invalido(self) -> None:
        with self.assertRaises(ValueError):
            CondicaoComposta("R1", "", (PredicadoM4(1, 7, "corrente", ">", 1, fase="A", modalidade="RMS", unidade="A"),))
        with self.assertRaises(ValueError):
            CondicaoComposta(
                "R1",
                "Muitos predicados",
                [PredicadoM4(1, 7, "corrente", ">", 1, fase="A", modalidade="RMS", unidade="A")] * 5,
            )
        with self.assertRaises(ValueError):
            PredicadoM4(2, 7, "estado", ">", "trip", funcao="50")


class TesteProcessadorIntegrado(unittest.TestCase):
    def setUp(self) -> None:
        self.processador = ProcessadorM4()
        self.addCleanup(self.processador.encerrar)
        self.regra_corrente = RegraNumericaM1(
            condicao=Condicao("R001", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        self.regra_tensao = RegraNumericaM1(
            condicao=Condicao("R002", ">", 130),
            campo="tensao",
            fase="A",
            modalidade="RMS",
            unidade="V",
        )
        self.processador.cadastrar_regra(self.regra_corrente)
        self.processador.cadastrar_regra(self.regra_tensao)

    def datagrama(self, *, seq: int, sessao: str = "mu7-a", corrente: float = 350.0) -> bytes:
        pacote = pacote_padrao(numPct=seq, sessaoOrigem=sessao)
        pacote["medidas"][0]["corrente"] = corrente  # type: ignore[index]
        return bytes_json(pacote)

    def test_fluxo_completo_avalia_e_conta(self) -> None:
        resultado = self.processador.processar_datagrama(self.datagrama(seq=1))
        self.assertEqual(resultado.sequencia, ResultadoSequencia.NOVA)
        self.assertEqual(resultado.observacoes_no_pacote, 2)
        self.assertEqual(set(resultado.condicoes_enfileiradas), {"R001", "R002"})
        self.assertEqual(resultado.filas_cheias, ())
        self.processador.aguardar_processamento(timeout_s=1)
        total_corrente, por_ied_corrente, estados_corrente = self.regra_corrente.contador.snapshot()
        total_tensao, _, estados_tensao = self.regra_tensao.contador.snapshot()
        self.assertEqual(total_corrente, 1)
        self.assertEqual(por_ied_corrente, {"MU-7": 1})
        self.assertEqual(estados_corrente, {"MU-7": True})
        self.assertEqual(total_tensao, 0)
        self.assertEqual(estados_tensao, {"MU-7": False})

    def test_remover_condicao_encerra_worker_e_para_de_enfileirar(self) -> None:
        self.assertTrue(self.processador.remover_condicao("R001"))
        self.assertFalse(self.processador.remover_condicao("NAO-EXISTE"))

        resultado = self.processador.processar_datagrama(self.datagrama(seq=1))
        self.processador.aguardar_processamento(timeout_s=1)

        self.assertNotIn("R001", resultado.condicoes_enfileiradas)
        self.assertIn("R002", resultado.condicoes_enfileiradas)
        self.assertNotIn("R001", self.processador.snapshots())
        self.assertIn("R002", self.processador.snapshots())

    def test_duplicata_e_atrasado_nao_alteram_contadores(self) -> None:
        self.processador.processar_datagrama(self.datagrama(seq=2))
        duplicada = self.processador.processar_datagrama(self.datagrama(seq=2))
        atrasada = self.processador.processar_datagrama(self.datagrama(seq=1))
        self.assertEqual(duplicada.sequencia, ResultadoSequencia.DUPLICADA)
        self.assertEqual(atrasada.sequencia, ResultadoSequencia.ATRASADA)
        self.assertEqual(duplicada.condicoes_enfileiradas, ())
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(self.regra_corrente.contador.snapshot()[0], 1)

    def test_lacuna_e_admitida_e_sessao_nova_reinicia_sequencia(self) -> None:
        self.processador.processar_datagrama(self.datagrama(seq=1))
        lacuna = self.processador.processar_datagrama(self.datagrama(seq=4))
        sessao = self.processador.processar_datagrama(self.datagrama(seq=0, sessao="mu7-b"))
        self.assertEqual(lacuna.sequencia, ResultadoSequencia.LACUNA)
        self.assertEqual(sessao.sequencia, ResultadoSequencia.NOVA_SESSAO)
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(self.regra_corrente.contador.snapshot()[0], 3)

    def test_sessao_encerrada_nao_volta_a_contar(self) -> None:
        self.processador.processar_datagrama(self.datagrama(seq=1, sessao="mu7-a"))
        nova = self.processador.processar_datagrama(self.datagrama(seq=0, sessao="mu7-b"))
        antiga = self.processador.processar_datagrama(self.datagrama(seq=2, sessao="mu7-a"))
        self.assertEqual(nova.sequencia, ResultadoSequencia.NOVA_SESSAO)
        self.assertEqual(antiga.sequencia, ResultadoSequencia.SESSAO_ENCERRADA)
        self.assertEqual(antiga.condicoes_enfileiradas, ())
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(self.regra_corrente.contador.snapshot()[0], 2)

    def test_regra_por_ied_filtra_outros_dispositivos(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R001", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
            id_ied=7,
        )
        processador.cadastrar_regra(regra)
        pacote = pacote_padrao(idMU=8)
        resultado = processador.processar_datagrama(bytes_json(pacote))
        self.assertEqual(resultado.condicoes_enfileiradas, ())
        processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(regra.contador.snapshot()[0], 0)

    def test_regra_sem_ied_especifico_contabiliza_por_ied(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R010", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processador.cadastrar_regra(regra)
        processador.processar_datagrama(bytes_json(pacote_padrao(idMU=7)))
        pacote_ied8 = pacote_padrao(idMU=8, sessaoOrigem="mu8-a")
        processador.processar_datagrama(bytes_json(pacote_ied8))
        processador.aguardar_processamento(timeout_s=1)
        total, por_ied, _ = regra.contador.snapshot()
        self.assertEqual(total, 2)
        self.assertEqual(por_ied, {"MU-7": 1, "MU-8": 1})

    def test_processamentos_concorrentes_da_mesma_copia_contam_uma_vez(self) -> None:
        datagrama = self.datagrama(seq=1)
        with ThreadPoolExecutor(max_workers=8) as executor:
            resultados = list(
                executor.map(self.processador.processar_datagrama, [datagrama] * 24)
            )
        self.assertEqual(sum(r.sequencia.admitida for r in resultados), 1)
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(self.regra_corrente.contador.snapshot()[0], 1)

    def test_condicao_lenta_nao_bloqueia_outra_thread_do_processador(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        iniciou_lenta = Event()
        liberar_lenta = Event()
        terminou_rapida = Event()
        regra_lenta = RegraNumericaM1(
            condicao=Condicao("R040", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        regra_rapida = RegraNumericaM1(
            condicao=Condicao("R041", ">", 200),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        original_lenta = regra_lenta.contador.processar
        original_rapida = regra_rapida.contador.processar

        def avaliar_lenta(*, id_ied: str, valor: float) -> bool:
            iniciou_lenta.set()
            if not liberar_lenta.wait(2):
                raise TimeoutError("teste não liberou condição lenta")
            return original_lenta(id_ied=id_ied, valor=valor)

        def avaliar_rapida(*, id_ied: str, valor: float) -> bool:
            resultado = original_rapida(id_ied=id_ied, valor=valor)
            terminou_rapida.set()
            return resultado

        regra_lenta.contador.processar = avaliar_lenta  # type: ignore[method-assign]
        regra_rapida.contador.processar = avaliar_rapida  # type: ignore[method-assign]
        processador.cadastrar_regra(regra_lenta)
        processador.cadastrar_regra(regra_rapida)
        try:
            resultado = processador.processar_datagrama(self.datagrama(seq=1))
            self.assertEqual(set(resultado.condicoes_enfileiradas), {"R040", "R041"})
            self.assertTrue(iniciou_lenta.wait(1))
            self.assertTrue(terminou_rapida.wait(1))
            self.assertEqual(regra_lenta.contador.snapshot()[0], 0)
            self.assertEqual(regra_rapida.contador.snapshot()[0], 1)
        finally:
            liberar_lenta.set()
        processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(processador.erros_por_condicao(), {})

    def test_fila_cheia_e_reportada_pelo_processador(self) -> None:
        processador = ProcessadorM4(capacidade_fila_por_condicao=1)
        self.addCleanup(processador.encerrar)
        iniciou = Event()
        liberar = Event()
        regra = RegraNumericaM1(
            condicao=Condicao("R030", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processar_original = regra.contador.processar

        def processar_lento(*, id_ied: str, valor: float) -> bool:
            iniciou.set()
            if not liberar.wait(2):
                raise TimeoutError("teste não liberou a condição")
            return processar_original(id_ied=id_ied, valor=valor)

        regra.contador.processar = processar_lento  # type: ignore[method-assign]
        processador.cadastrar_regra(regra)
        try:
            primeira = processador.processar_datagrama(self.datagrama(seq=1))
            self.assertTrue(iniciou.wait(1))
            segunda = processador.processar_datagrama(self.datagrama(seq=2))
            terceira = processador.processar_datagrama(self.datagrama(seq=3))
            self.assertIn("R030", primeira.condicoes_enfileiradas)
            self.assertIn("R030", segunda.condicoes_enfileiradas)
            self.assertEqual(terceira.filas_cheias, ("R030",))
            self.assertEqual(processador.descartes_por_condicao(), {"R030": 1})
        finally:
            liberar.set()
        processador.aguardar_processamento(timeout_s=1)
        self.assertEqual(regra.contador.snapshot()[0], 2)

    def test_m1_vencido_na_fila_nao_incrementa_contador(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R060", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processador.cadastrar_regra(regra)
        with patch(
            "prototipo.processador.monotonic_ns",
            side_effect=(100, 500_000_101),
        ):
            processador.processar_datagrama(self.datagrama(seq=1))
            processador.aguardar_processamento(timeout_s=1)
        snapshot = processador.snapshots(agora_ns=500_000_101)["R060"]
        self.assertEqual(snapshot.total, 0)  # type: ignore[union-attr]
        self.assertEqual(snapshot.estado_por_ied, {"MU-7": None})  # type: ignore[union-attr]
        self.assertEqual(snapshot.amostras_vencidas, 1)  # type: ignore[union-attr]

    def test_snapshot_expira_condicao_m1_sem_novo_pacote(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R061", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processador.cadastrar_regra(regra)
        with patch(
            "prototipo.processador.monotonic_ns",
            side_effect=(100, 200),
        ):
            processador.processar_datagrama(self.datagrama(seq=1))
            processador.aguardar_processamento(timeout_s=1)

        atual = processador.snapshots(agora_ns=100 + 500_000_000)["R061"]
        self.assertEqual(atual.total, 1)  # type: ignore[union-attr]
        self.assertTrue(atual.estado_por_ied["MU-7"])  # type: ignore[union-attr]

        vencido = processador.snapshots(agora_ns=100 + 500_000_001)["R061"]
        self.assertEqual(vencido.total, 1)  # type: ignore[union-attr]
        self.assertEqual(vencido.estado_por_ied, {"MU-7": None})  # type: ignore[union-attr]
        self.assertEqual(vencido.amostras_vencidas, 1)  # type: ignore[union-attr]

    def test_processador_encerrado_rejeita_novas_entradas(self) -> None:
        self.processador.aguardar_processamento(timeout_s=1)
        self.processador.encerrar()
        with self.assertRaises(RuntimeError):
            self.processador.processar_datagrama(self.datagrama(seq=1))

    def test_processador_compoe_m1_e_m2_no_mesmo_alvo(self) -> None:
        condicao = CondicaoComposta(
            "R020",
            "Corrente elevada e proteção atuada",
            (
                PredicadoM4(1, 7, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),
            ),
        )
        self.processador.cadastrar_condicao(condicao)
        pacote_m1 = self.processador.processar_datagrama(bytes_json(pacote_padrao()))
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIsNone(condicao.snapshot().situacao)
        resultado_m2 = self.processador.processar_datagrama(bytes_json(pacote_m2()))
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIn("R020", pacote_m1.condicoes_enfileiradas)
        self.assertIn("R020", resultado_m2.condicoes_enfileiradas)
        self.assertTrue(condicao.snapshot().situacao)
        self.assertEqual(condicao.snapshot().total, 1)

    def test_pacotes_reais_m1_m2_contam_trip_uma_vez_e_fim_restaura_estado(self) -> None:
        condicao = CondicaoComposta(
            "R099",
            "Corrente alta e proteção 50 atuada",
            (
                PredicadoM4(1, 7, "corrente", ">", 30, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),
            ),
        )
        self.processador.cadastrar_condicao(condicao)
        entrada_m1 = self.processador.processar_datagrama(bytes_json(pacote_m1_referencia()))
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIsNone(condicao.snapshot().situacao)

        resultados = [
            self.processador.processar_datagrama(
                pacote
            )
            for pacote in montar_trip_referencia(
                id_mu=7, id_evento=42, funcao="50", corrente=41.237, ajuste=30
            )
        ]
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIn("R099", entrada_m1.condicoes_enfileiradas)
        self.assertEqual(resultados[0].sequencia, ResultadoSequencia.NOVA)
        self.assertEqual(
            [resultado.sequencia for resultado in resultados[1:]],
            [ResultadoSequencia.DUPLICADA, ResultadoSequencia.DUPLICADA],
        )
        self.assertEqual((condicao.snapshot().situacao, condicao.snapshot().total), (True, 1))

        fim = self.processador.processar_datagrama(
            bytes_json(pacote_evento_m2_referencia(evento="FIM_EVENTO", seq=4))
        )
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIn("R099", fim.condicoes_enfileiradas)
        self.assertEqual((condicao.snapshot().situacao, condicao.snapshot().total), (False, 1))

    def test_processador_composto_usa_m3_e_deduplica_estado(self) -> None:
        condicao = CondicaoComposta(
            "R021",
            "Corrente elevada com supervisão ativa",
            (
                PredicadoM4(1, 7, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(3, 7, "monitorada", "=", True),
            ),
        )
        self.processador.cadastrar_condicao(condicao)
        self.processador.processar_datagrama(bytes_json(pacote_padrao()))
        self.processador.aguardar_processamento(timeout_s=1)
        self.assertIsNone(condicao.snapshot().situacao)
        m3 = bytes_json(pacote_m3())
        primeiro = self.processador.processar_datagrama(m3)
        self.processador.aguardar_processamento(timeout_s=1)
        duplicado = self.processador.processar_datagrama(m3)
        self.assertIn("R021", primeiro.condicoes_enfileiradas)
        self.assertEqual(duplicado.sequencia, ResultadoSequencia.DUPLICADA)
        self.assertEqual(duplicado.condicoes_enfileiradas, ())
        self.assertEqual(condicao.snapshot().total, 1)

    def test_snapshot_do_processador_atualiza_estado_vencido(self) -> None:
        condicao = CondicaoComposta(
            "R050",
            "Proteção em trip",
            (PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),),
        )
        self.processador.cadastrar_condicao(condicao)
        self.processador.processar_datagrama(bytes_json(pacote_m2()))
        self.processador.aguardar_processamento(timeout_s=1)
        atual = self.processador.snapshots()["R050"]
        self.assertTrue(atual.situacao)  # type: ignore[union-attr]

        vencido = self.processador.snapshots(agora_ns=monotonic_ns() + 1_000_000_001)["R050"]
        self.assertIsNone(vencido.situacao)  # type: ignore[union-attr]
        self.assertEqual(vencido.total, 1)  # type: ignore[union-attr]

    def test_rejeita_id_de_regra_repetido(self) -> None:
        duplicada = RegraNumericaM1(
            condicao=Condicao("R001", "<", 10),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        with self.assertRaises(ValueError):
            self.processador.cadastrar_regra(duplicada)

    def test_regra_validada_ao_cadastrar(self) -> None:
        for campos in (
            {"campo": " "},
            {"fase": "X"},
            {"modalidade": "média"},
            {"unidade": " "},
            {"id_ied": True},
        ):
            argumentos: dict[str, object] = {
                "condicao": Condicao("R999", ">", 1),
                "campo": "corrente",
                "fase": "A",
                "modalidade": "RMS",
                "unidade": "A",
            }
            argumentos.update(campos)
            with self.subTest(campos=campos), self.assertRaises((TypeError, ValueError)):
                RegraNumericaM1(**argumentos)  # type: ignore[arg-type]


class TestePublicacao(unittest.TestCase):
    def setUp(self) -> None:
        self.processador = ProcessadorM4()
        self.addCleanup(self.processador.encerrar)
        self.publicador = MontadorRelatorioM4(
            self.processador, sessao="m4-teste", periodo_ms=500
        )

    def _enviar_corrente(self, seq: int, corrente: float) -> None:
        pacote = pacote_padrao(numPct=seq)
        medidas = pacote["medidas"]
        assert isinstance(medidas, list)
        medida = medidas[0]
        assert isinstance(medida, dict)
        medida["corrente"] = corrente
        self.processador.processar_datagrama(bytes_json(pacote))
        self.processador.aguardar_processamento(timeout_s=1)

    def test_relatorio_json_publica_total_janela_estado_e_sequencia(self) -> None:
        self.processador.cadastrar_regra(
            RegraNumericaM1(
                condicao=Condicao("R101", ">", 300),
                campo="corrente",
                fase="A",
                modalidade="RMS",
                unidade="A",
            )
        )
        self._enviar_corrente(1, 350)
        instante = datetime(2026, 11, 16, 15, 42, 10, tzinfo=timezone.utc)
        primeiro = json.loads(
            self.publicador.montar(agora_ns=monotonic_ns(), instante_utc=instante)[0]
        )
        self.assertEqual(primeiro["URI"], "101/1")
        self.assertEqual(primeiro["sequencia"], 1)
        self.assertEqual(primeiro["geradoEm"], "2026-11-16T15:42:10.000Z")
        regra = next(
            item for item in primeiro["registros"]
            if item.get("id") == "R101" and item["tipo"] == "regra"
        )
        self.assertEqual((regra["total"], regra["janela"]), (1, 1))
        estado = next(
            item for item in primeiro["registros"]
            if item.get("id") == "R101" and item["tipo"] == "estado"
        )
        self.assertEqual(estado["situacao"], "atendida")
        self.assertEqual(estado["alvos"], [7])
        geral = next(item for item in primeiro["registros"] if item["tipo"] == "geral")
        self.assertEqual((geral["total"], geral["janela"]), (1, 1))

        segundo = json.loads(self.publicador.montar(agora_ns=monotonic_ns())[0])
        regra_seguinte = next(
            item for item in segundo["registros"]
            if item.get("id") == "R101" and item["tipo"] == "regra"
        )
        self.assertEqual(segundo["sequencia"], 2)
        self.assertEqual((regra_seguinte["total"], regra_seguinte["janela"]), (1, 0))

    def test_relatorio_inclui_estado_de_condicao_composta(self) -> None:
        condicao = CondicaoComposta(
            "R102",
            "Proteção em trip",
            (PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),),
        )
        self.processador.cadastrar_condicao(condicao)
        self.processador.processar_datagrama(bytes_json(pacote_m2()))
        self.processador.aguardar_processamento(timeout_s=1)

        pacote = json.loads(self.publicador.montar(agora_ns=monotonic_ns())[0])
        regra = next(
            item for item in pacote["registros"]
            if item.get("id") == "R102" and item["tipo"] == "regra"
        )
        estado = next(
            item for item in pacote["registros"]
            if item.get("id") == "R102" and item["tipo"] == "estado"
        )
        self.assertEqual(regra["expressao"], "Proteção em trip")
        self.assertEqual(estado["alvos"], [7])
        self.assertEqual(estado["situacao"], "atendida")
        self.assertEqual((regra["total"], regra["janela"]), (1, 1))

    def test_rejeita_parametros_invalidos_sem_cortar_a_janela(self) -> None:
        with self.assertRaises(ValueError):
            MontadorRelatorioM4(self.processador, periodo_ms=0)

        self.processador.cadastrar_regra(
            RegraNumericaM1(
                condicao=Condicao("R103", ">", 300),
                campo="corrente",
                fase="A",
                modalidade="RMS",
                unidade="A",
            )
        )
        self._enviar_corrente(1, 350)
        with self.assertRaises(ValueError):
            self.publicador.montar(instante_utc=datetime(2026, 11, 16))
        self.assertEqual(self.publicador.sequencia, 0)
        snapshot = self.processador.snapshots()["R103"]
        self.assertEqual(snapshot.janela, 1)  # type: ignore[union-attr]

    def test_relatorio_divide_em_partes_sem_ultrapassar_limite(self) -> None:
        for numero in range(12):
            self.processador.cadastrar_regra(
                RegraNumericaM1(
                    condicao=Condicao(f"R{200 + numero}", ">", 300),
                    campo="corrente",
                    fase="A",
                    modalidade="RMS",
                    unidade="A",
                )
            )
        publicador = MontadorRelatorioM4(
            self.processador,
            sessao="m4-partes",
            periodo_ms=500,
            max_bytes=500,
        )

        partes = publicador.montar(agora_ns=monotonic_ns())
        pacotes = [json.loads(parte) for parte in partes]
        self.assertGreater(len(partes), 1)
        self.assertTrue(all(len(parte) <= 500 for parte in partes))
        self.assertEqual([pacote["parte"] for pacote in pacotes], list(range(1, len(partes) + 1)))
        self.assertTrue(all(pacote["partes"] == len(partes) for pacote in pacotes))
        self.assertTrue(all(pacote["sequencia"] == 1 for pacote in pacotes))
        regras = [
            registro
            for pacote in pacotes
            for registro in pacote["registros"]
            if registro["tipo"] == "regra"
        ]
        self.assertEqual(len(regras), 12)

    def test_falha_ao_montar_retorna_a_janela_cortada(self) -> None:
        self.processador.cadastrar_regra(
            RegraNumericaM1(
                condicao=Condicao("R104", ">", 300),
                campo="corrente",
                fase="A",
                modalidade="RMS",
                unidade="A",
            )
        )
        self._enviar_corrente(1, 350)
        publicador_muito_pequeno = MontadorRelatorioM4(
            self.processador, max_bytes=40
        )
        with self.assertRaises(ValueError):
            publicador_muito_pequeno.montar(agora_ns=monotonic_ns())
        snapshot = self.processador.snapshots()["R104"]
        self.assertEqual(snapshot.janela, 1)  # type: ignore[union-attr]
        self.assertEqual(publicador_muito_pequeno.sequencia, 0)

    def test_publicador_agenda_envios_sem_bloquear_a_thread_chamadora(self) -> None:
        recebidos: list[int] = []
        dois_envios = Event()

        def transportar(partes: tuple[bytes, ...]) -> None:
            pacote = json.loads(partes[0])
            recebidos.append(pacote["sequencia"])
            if len(recebidos) >= 2:
                dois_envios.set()

        montador = MontadorRelatorioM4(
            self.processador, sessao="m4-periodico", periodo_ms=20
        )
        publicador = PublicadorPeriodico(montador, transportar)
        self.addCleanup(publicador.encerrar)
        publicador.iniciar()
        self.assertTrue(dois_envios.wait(2))
        publicador.encerrar(timeout_s=1)
        self.assertGreaterEqual(publicador.publicacoes, 2)
        self.assertEqual(recebidos, list(range(1, len(recebidos) + 1)))
        self.assertEqual(publicador.falhas, 0)

    def test_falha_de_envio_preserva_a_janela_para_tentativa_seguinte(self) -> None:
        self.processador.cadastrar_regra(
            RegraNumericaM1(
                condicao=Condicao("R105", ">", 300),
                campo="corrente",
                fase="A",
                modalidade="RMS",
                unidade="A",
            )
        )
        self._enviar_corrente(1, 350)
        chamadas = 0
        pacotes_recebidos: list[tuple[bytes, ...]] = []

        def transporte_intermitente(partes: tuple[bytes, ...]) -> None:
            nonlocal chamadas
            chamadas += 1
            if chamadas == 1:
                raise OSError("falha simulada do transporte")
            pacotes_recebidos.append(partes)

        publicador = PublicadorPeriodico(self.publicador, transporte_intermitente)
        with self.assertRaises(OSError):
            publicador.publicar_uma_vez()
        snapshot_apos_falha = self.processador.snapshots()["R105"]
        self.assertEqual(snapshot_apos_falha.janela, 1)  # type: ignore[union-attr]
        self.assertEqual(publicador.falhas, 1)
        self.assertIn("OSError", publicador.erro or "")

        publicador.publicar_uma_vez()
        self.assertEqual(publicador.publicacoes, 1)
        pacote_reenviado = json.loads(pacotes_recebidos[0][0])
        regra = next(
            item for item in pacote_reenviado["registros"]
            if item.get("id") == "R105" and item["tipo"] == "regra"
        )
        self.assertEqual(regra["janela"], 1)
        self.assertEqual(pacote_reenviado["sequencia"], 2)


class TesteTransporteUdp(unittest.TestCase):
    def test_envia_partes_em_ordem_para_destino_local(self) -> None:
        receptor = socket(AF_INET, SOCK_DGRAM)
        receptor.bind(("127.0.0.1", 0))
        receptor.settimeout(1)
        self.addCleanup(receptor.close)
        host, porta = receptor.getsockname()

        with TransporteUdp(host, porta) as transporte:
            transporte((b"parte-1", b"parte-2"))

        recebidos = [receptor.recvfrom(1024)[0], receptor.recvfrom(1024)[0]]
        self.assertEqual(recebidos, [b"parte-1", b"parte-2"])

    def test_publicacao_json_chega_ao_receptor_udp_local(self) -> None:
        receptor = socket(AF_INET, SOCK_DGRAM)
        receptor.bind(("127.0.0.1", 0))
        receptor.settimeout(1)
        self.addCleanup(receptor.close)
        host, porta = receptor.getsockname()
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        montador = MontadorRelatorioM4(processador, sessao="m4-udp-teste")

        with TransporteUdp(host, porta) as transporte:
            publicador = PublicadorPeriodico(montador, transporte)
            enviados = publicador.publicar_uma_vez()

        recebido = receptor.recvfrom(1500)[0]
        pacote = json.loads(recebido)
        self.assertEqual(len(enviados), 1)
        self.assertEqual(pacote["URI"], "101/1")
        self.assertEqual(pacote["sessao"], "m4-udp-teste")

    def test_rejeita_destino_dados_e_uso_de_socket_fechado(self) -> None:
        for host, porta in (("", 1234), ("127.0.0.1", 0), ("127.0.0.1", True)):
            with self.subTest(host=host, porta=porta), self.assertRaises(ValueError):
                TransporteUdp(host, porta)

        transporte = TransporteUdp("127.0.0.1", 9)
        transporte.fechar()
        transporte.fechar()
        with self.assertRaises(RuntimeError):
            transporte((b"pacote",))
        with TransporteUdp("127.0.0.1", 9) as valida:
            with self.assertRaises(ValueError):
                valida(())


class TesteSimuladorPacotes(unittest.TestCase):
    def test_pacotes_m1_m2_m3_do_simulador_sao_aceitos(self) -> None:
        pacotes = montar_pacotes_simulados(
            id_mu=7,
            sequencia=3,
            intervalo_ms=100,
            corrente_a=350.0,
            estado_m2="trip",
            monitorada=True,
            sessao_execucao="teste-local",
        )

        m1 = decodificar_pacote_m4(pacotes["m1"])
        m2 = decodificar_pacote_m4(pacotes["m2"])
        m3 = decodificar_pacote_m4(pacotes["m3"])
        corrente = next(observacao for observacao in m1 if observacao.campo == "corrente")
        self.assertEqual((corrente.id_ied, corrente.sequencia, corrente.valor), (7, 3, 350.0))
        self.assertEqual((m2[0].campo, m2[0].valor, m2[0].funcao), ("estado", "trip", "50"))
        self.assertEqual((m3[0].campo, m3[0].valor), ("monitorada", True))

    def test_simulador_rejeita_parametros_invalidos(self) -> None:
        parametros: dict[str, object] = {
            "id_mu": 7,
            "sequencia": 1,
            "intervalo_ms": 100,
            "corrente_a": 350.0,
            "estado_m2": "trip",
            "monitorada": True,
            "sessao_execucao": "teste-local",
        }
        for alteracao in (
            {"id_mu": True},
            {"sequencia": 0},
            {"intervalo_ms": 0},
            {"corrente_a": float("nan")},
            {"estado_m2": "atuada"},
            {"monitorada": 1},
            {"sessao_execucao": "x" * 30},
        ):
            with self.subTest(alteracao=alteracao), self.assertRaises(ValueError):
                montar_pacotes_simulados(**(parametros | alteracao))  # type: ignore[arg-type]

    def test_sufixos_de_sessao_respeitam_limite_de_32_caracteres(self) -> None:
        pacotes = montar_pacotes_simulados(
            id_mu=7,
            sequencia=1,
            intervalo_ms=100,
            corrente_a=350.0,
            estado_m2="trip",
            monitorada=True,
            sessao_execucao="x" * 29,
        )
        for pacote in pacotes.values():
            observacoes = decodificar_pacote_m4(pacote)
            self.assertLessEqual(len(observacoes[0].sessao_origem), 32)


class TesteMonitorRelatorios(unittest.TestCase):
    def test_resume_uri_sequencia_contagens_e_estado(self) -> None:
        pacote = {
            "URI": "101/1",
            "sequencia": 12,
            "parte": 1,
            "partes": 1,
            "registros": [
                {"tipo": "geral", "total": 10, "janela": 2},
                {"tipo": "regra", "id": "R001", "total": 10, "janela": 2},
                {"tipo": "estado", "id": "R001", "situacao": "atendida"},
            ],
        }
        resumo = resumir_datagrama(bytes_json(pacote))
        self.assertIn("101/1 seq=12 parte=1/1", resumo)
        self.assertIn("total=10 janela=2", resumo)
        self.assertIn("R001 estado=atendida", resumo)

    def test_informa_datagrama_invalido_sem_encerrar_monitor(self) -> None:
        self.assertIn("Datagrama inválido", resumir_datagrama(b"json-invalido"))


class TesteRepositorioCondicoes(unittest.TestCase):
    def setUp(self) -> None:
        self.caminho = (
            Path(__file__).resolve().parent.parent
            / "tmp"
            / f"condicoes_test_{uuid4().hex}.json"
        )
        self.addCleanup(self.caminho.unlink, missing_ok=True)
        self.repositorio = RepositorioCondicoes(self.caminho)

    def test_roundtrip_simples_composta_e_qualquer_ied_sem_contadores(self) -> None:
        simples = RegraNumericaM1(
            Condicao("R601", ">", 300), "corrente", "A", "RMS", "A",
            id_ied=7, nome="Corrente alta",
        )
        simples.contador.processar("MU-7", 350)
        qualquer_ied = RegraNumericaM1(
            Condicao("R602", "<", 100), "tensao", "B", "RMS", "V",
            id_ied=None, nome="Tensão baixa",
        )
        composta = CondicaoComposta(
            "R603",
            "Corrente e proteção",
            (
                PredicadoM4(1, 7, "corrente", ">", 300, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),
            ),
        )

        self.repositorio.salvar((simples, qualquer_ied, composta))
        restauradas = self.repositorio.carregar()
        por_id = {condicao.identificador: condicao for condicao in restauradas}

        self.assertEqual(set(por_id), {"R601", "R602", "R603"})
        self.assertIsInstance(por_id["R601"], RegraNumericaM1)
        self.assertEqual(por_id["R601"].contador.snapshot(), (0, {}, {}))  # type: ignore[union-attr]
        self.assertIsInstance(por_id["R602"], RegraNumericaM1)
        self.assertIsNone(por_id["R602"].id_ied)  # type: ignore[union-attr]
        self.assertIsInstance(por_id["R603"], CondicaoComposta)
        self.assertEqual(len(por_id["R603"].predicados), 2)  # type: ignore[union-attr]

    def test_arquivo_ausente_retorna_lista_vazia(self) -> None:
        self.assertEqual(self.repositorio.carregar(), ())

    def test_arquivo_corrompido_e_preservado_e_gera_erro_claro(self) -> None:
        self.caminho.parent.mkdir(parents=True, exist_ok=True)
        self.caminho.write_text("{json-invalido", encoding="utf-8")
        conteudo_original = self.caminho.read_text(encoding="utf-8")

        with self.assertRaises(ErroArquivoCondicoes):
            self.repositorio.carregar()

        self.assertEqual(self.caminho.read_text(encoding="utf-8"), conteudo_original)

    def test_rejeita_identificadores_duplicados_ao_salvar(self) -> None:
        a = RegraNumericaM1(Condicao("R604", ">", 1), "corrente", "A", "RMS", "A")
        b = RegraNumericaM1(Condicao("R604", "<", 1), "corrente", "A", "RMS", "A")
        with self.assertRaises(ValueError):
            self.repositorio.salvar((a, b))


class TesteReceptorUdp(unittest.TestCase):
    def test_recebe_pacote_m1_processa_e_continua_apos_json_invalido(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R201", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processador.cadastrar_regra(regra)
        pacote_valido = bytes_json(pacote_padrao())
        processado = Event()

        def ao_receber(datagrama: bytes) -> object:
            resultado = processador.processar_datagrama(datagrama)
            processado.set()
            return resultado

        receptor = ReceptorUdp("127.0.0.1", 0, ao_receber)
        self.addCleanup(receptor.encerrar)
        receptor.iniciar()
        endereco = receptor.endereco
        assert endereco is not None
        remetente = socket(AF_INET, SOCK_DGRAM)
        self.addCleanup(remetente.close)
        remetente.sendto(b"json-invalido", endereco)
        remetente.sendto(pacote_valido, endereco)

        self.assertTrue(processado.wait(1))
        processador.aguardar_processamento(timeout_s=1)
        receptor.encerrar(timeout_s=1)
        self.assertEqual(receptor.recebidos, 2)
        self.assertEqual(receptor.processados, 1)
        self.assertEqual(receptor.falhas, 1)
        self.assertEqual(regra.contador.snapshot()[0], 1)

    def test_receptor_rejeita_configuracao_invalida(self) -> None:
        for host, porta, callback in (
            ("", 5000, lambda _: None),
            ("127.0.0.1", -1, lambda _: None),
            ("127.0.0.1", 5000, None),
        ):
            with self.subTest(host=host, porta=porta), self.assertRaises((TypeError, ValueError)):
                ReceptorUdp(host, porta, callback)  # type: ignore[arg-type]

    def test_fluxo_udp_m2_e_m3_alimenta_condicoes(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        condicao_m2 = CondicaoComposta(
            "R402",
            "Proteção atuada",
            (PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),),
        )
        condicao_m3 = CondicaoComposta(
            "R403",
            "Unidade monitorada",
            (PredicadoM4(3, 7, "monitorada", "=", True),),
        )
        processador.cadastrar_condicao(condicao_m2)
        processador.cadastrar_condicao(condicao_m3)
        dois_pacotes_processados = Event()
        quantidade = [0]

        def processar(datagrama: bytes) -> object:
            resultado = processador.processar_datagrama(datagrama)
            quantidade[0] += 1
            if quantidade[0] == 2:
                dois_pacotes_processados.set()
            return resultado

        receptor = ReceptorUdp("127.0.0.1", 0, processar)
        self.addCleanup(receptor.encerrar)
        receptor.iniciar()
        endereco = receptor.endereco
        assert endereco is not None
        pacotes = montar_pacotes_simulados(
            id_mu=7,
            sequencia=1,
            intervalo_ms=100,
            corrente_a=350.0,
            estado_m2="trip",
            monitorada=True,
            sessao_execucao="teste-integracao",
        )
        remetente = socket(AF_INET, SOCK_DGRAM)
        self.addCleanup(remetente.close)
        remetente.sendto(pacotes["m2"], endereco)
        remetente.sendto(pacotes["m3"], endereco)

        self.assertTrue(dois_pacotes_processados.wait(1))
        processador.aguardar_processamento(timeout_s=1)
        receptor.encerrar(timeout_s=1)

        self.assertEqual(receptor.recebidos, 2)
        self.assertEqual(receptor.processados, 2)
        self.assertEqual(receptor.falhas, 0)
        self.assertEqual((condicao_m2.snapshot().total, condicao_m2.snapshot().situacao), (1, True))
        self.assertEqual((condicao_m3.snapshot().total, condicao_m3.snapshot().situacao), (1, True))

    def test_fluxo_referencia_m1_m2_mais_m3_gera_relatorio_lido_pelo_monitor(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        condicao_trip = CondicaoComposta(
            "R098",
            "Corrente alta e trip 50",
            (
                PredicadoM4(1, 7, "corrente", ">", 30, fase="A", modalidade="RMS", unidade="A"),
                PredicadoM4(2, 7, "estado", "=", "trip", funcao="50"),
            ),
        )
        condicao_supervisao = CondicaoComposta(
            "R099",
            "MU supervisionada",
            (PredicadoM4(3, 7, "monitorada", "=", True),),
        )
        processador.cadastrar_condicao(condicao_trip)
        processador.cadastrar_condicao(condicao_supervisao)
        pacotes_recebidos: list[bytes] = []
        cinco_pacotes = Event()

        def processar(datagrama: bytes) -> object:
            resultado = processador.processar_datagrama(datagrama)
            pacotes_recebidos.append(datagrama)
            if len(pacotes_recebidos) == 5:
                cinco_pacotes.set()
            return resultado

        receptor_m4 = ReceptorUdp("127.0.0.1", 0, processar)
        self.addCleanup(receptor_m4.encerrar)
        receptor_m4.iniciar()
        entrada = receptor_m4.endereco
        assert entrada is not None

        pacote_m3 = montar_pacotes_simulados(
            id_mu=7, sequencia=1, intervalo_ms=100, corrente_a=350,
            estado_m2="trip", monitorada=True, sessao_execucao="integracao-m4",
        )["m3"]
        receptor_relatorio = socket(AF_INET, SOCK_DGRAM)
        receptor_relatorio.bind(("127.0.0.1", 0))
        receptor_relatorio.settimeout(1)
        self.addCleanup(receptor_relatorio.close)

        with socket(AF_INET, SOCK_DGRAM) as transmissor:
            transmissor.sendto(bytes_json(pacote_m1_referencia()), entrada)
            for trip in montar_trip_referencia(
                id_mu=7, id_evento=42, funcao="50", corrente=41.237, ajuste=30
            ):
                transmissor.sendto(trip, entrada)
            transmissor.sendto(pacote_m3, entrada)

        self.assertTrue(cinco_pacotes.wait(1))
        processador.aguardar_processamento(timeout_s=1)
        receptor_m4.encerrar(timeout_s=1)
        self.assertEqual(receptor_m4.recebidos, 5)
        self.assertEqual(receptor_m4.processados, 5)
        self.assertEqual(receptor_m4.falhas, 0)
        self.assertEqual((condicao_trip.snapshot().total, condicao_trip.snapshot().situacao), (1, True))
        self.assertEqual((condicao_supervisao.snapshot().total, condicao_supervisao.snapshot().situacao), (1, True))

        montador = MontadorRelatorioM4(processador, sessao="m4-integracao")
        with TransporteUdp(*receptor_relatorio.getsockname()) as transporte:
            PublicadorPeriodico(montador, transporte).publicar_uma_vez()
        relatorio, _ = receptor_relatorio.recvfrom(2048)
        json_relatorio = json.loads(relatorio)
        estado_trip = next(
            registro for registro in json_relatorio["registros"]
            if registro.get("tipo") == "estado" and registro.get("id") == "R098"
        )
        self.assertEqual(json_relatorio["URI"], "101/1")
        self.assertTrue(estado_trip["situacao"])
        resumo = resumir_datagrama(relatorio)
        self.assertIn("101/1", resumo)
        self.assertIn("R098 estado=atendida", resumo)
        self.assertIn("R099 estado=atendida", resumo)

    def test_fluxo_completo_m1_udp_para_relatorio_udp_do_m4(self) -> None:
        processador = ProcessadorM4()
        self.addCleanup(processador.encerrar)
        regra = RegraNumericaM1(
            condicao=Condicao("R401", ">", 300),
            campo="corrente",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        processador.cadastrar_regra(regra)
        pacote_recebido = Event()

        def processar(datagrama: bytes) -> object:
            resultado = processador.processar_datagrama(datagrama)
            pacote_recebido.set()
            return resultado

        receptor_m4 = ReceptorUdp("127.0.0.1", 0, processar)
        self.addCleanup(receptor_m4.encerrar)
        receptor_m4.iniciar()
        entrada = receptor_m4.endereco
        assert entrada is not None

        receptor_m3 = socket(AF_INET, SOCK_DGRAM)
        receptor_m3.bind(("127.0.0.1", 0))
        receptor_m3.settimeout(1)
        self.addCleanup(receptor_m3.close)
        saida = receptor_m3.getsockname()
        transmissor_m1 = socket(AF_INET, SOCK_DGRAM)
        self.addCleanup(transmissor_m1.close)
        transmissor_m1.sendto(bytes_json(pacote_padrao()), entrada)
        self.assertTrue(pacote_recebido.wait(1))
        processador.aguardar_processamento(timeout_s=1)

        montador = MontadorRelatorioM4(processador, sessao="m4-e2e")
        with TransporteUdp(saida[0], saida[1]) as transporte_m3:
            publicador = PublicadorPeriodico(montador, transporte_m3)
            publicador.publicar_uma_vez()

        pacote_relatorio = json.loads(receptor_m3.recvfrom(1500)[0])
        regra_publicada = next(
            item for item in pacote_relatorio["registros"]
            if item.get("id") == "R401" and item["tipo"] == "regra"
        )
        self.assertEqual(pacote_relatorio["URI"], "101/1")
        self.assertEqual((regra_publicada["total"], regra_publicada["janela"]), (1, 1))


class TesteConstrucaoDeCondicoesDaInterface(unittest.TestCase):
    def test_construi_regra_m1_simples_e_alvo_qualquer_ied(self) -> None:
        predicado = construir_predicado(
            modulo="M1",
            id_ied="8",
            campo="corrente",
            operador=">",
            valor="12,5",
            fase="B",
            modalidade="RMS",
            unidade="A",
        )
        condicao = construir_condicao(
            "R301", "Corrente alta", [predicado], qualquer_ied=True
        )
        self.assertIsInstance(condicao, RegraNumericaM1)
        self.assertIsNone(condicao.id_ied)
        self.assertEqual(condicao.nome, "Corrente alta")
        self.assertEqual(condicao.condicao.limite, 12.5)

    def test_construi_condicao_composta_m1_m2_e_rejeita_qualquer_ied(self) -> None:
        corrente = construir_predicado(
            modulo="M1",
            id_ied="7",
            campo="corrente",
            operador=">",
            valor="300",
            fase="A",
            modalidade="RMS",
            unidade="A",
        )
        protecao = construir_predicado(
            modulo="M2",
            id_ied="7",
            campo="estado",
            operador="=",
            valor="trip",
            funcao="50",
        )
        condicao = construir_condicao(
            "R302", "Corrente e proteção", [corrente, protecao]
        )
        self.assertIsInstance(condicao, CondicaoComposta)
        self.assertEqual(len(condicao.predicados), 2)
        with self.assertRaises(ValueError):
            construir_condicao(
                "R303", "Alvo genérico", [corrente, protecao], qualquer_ied=True
            )

    def test_rejeita_dados_de_formulario_invalidos(self) -> None:
        with self.assertRaises(ValueError):
            construir_predicado(
                modulo="M3",
                id_ied="7",
                campo="monitorada",
                operador="=",
                valor="sim",
            )
        with self.assertRaises(ValueError):
            construir_condicao("", "Nome", [])


if __name__ == "__main__":
    unittest.main()
