"""Adaptadores iniciais de pacotes dos Módulos 1, 2 e 3 para o Módulo 4.

O formato externo ainda é provisório até a integração com o grupo. Este
módulo converte medições e estados em observações internas e codifica objetos
JSON em UTF-8. A lógica de regras fica no avaliador e no processador.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
import json
import math
import re
from threading import Lock
from typing import Any


URI_MEDICAO_PERIODICA = "99/1"
URI_MEDICAO_URGENTE = "99/2"
URI_ESTADO_PROTECAO = "protecao/estado"
URI_ESTADO_SUPERVISAO = "supervisor/estado"
URI_RELATORIO_MODULO4 = "101/1"
URI_TRIP_M2 = "101/1"
URI_FIM_EVENTO_M2 = "101/2"

_FASES_VALIDAS = {"A", "B", "C", "N"}
_MODALIDADES = {"rms": "RMS", "instantanea": "instantanea", "instantânea": "instantanea"}
_UNIDADES_CANONICAS = {"corrente": "A", "tensao": "V"}


class ErroDeProtocolo(ValueError):
    """Mensagem recebida incompatível com o contrato provisório."""


@dataclass(frozen=True)
class Observacao:
    """Um valor recebido, normalizado para a lógica do avaliador."""

    uri: str
    origem_modulo: int
    id_ied: int
    sessao_origem: str
    sequencia: int
    timestamp_utc: str
    frequencia_envio_ms: int | None
    campo: str
    fase: str | None
    modalidade: str | None
    valor: float | str | bool
    unidade: str | None
    funcao: str | None = None
    variaveis_descrepantes: tuple[str, ...] = ()
    fases_descrepantes: tuple[str, ...] = ()
    id_evento_protecao: int | None = None
    tipo_evento: str | None = None


class ResultadoSequencia(str, Enum):
    """Resultado da admissão do pacote no controle por origem e IED."""

    NOVA = "nova"
    NOVA_SESSAO = "nova_sessao"
    LACUNA = "lacuna"
    DUPLICADA = "duplicada"
    ATRASADA = "atrasada"
    SESSAO_ENCERRADA = "sessao_encerrada"

    @property
    def admitida(self) -> bool:
        """Indica se as observações do pacote podem seguir para avaliação."""
        return self in {
            ResultadoSequencia.NOVA,
            ResultadoSequencia.NOVA_SESSAO,
            ResultadoSequencia.LACUNA,
        }


@dataclass
class _EstadoSequencia:
    sessao_atual: str
    ultima_sequencia: int
    sessoes_encerradas: set[str]


class ControleSequencia:
    """Admite pacotes novos e identifica duplicatas ou mensagens atrasadas.

    O estado é independente por combinação de módulo de origem e IED. Uma
    lacuna é admitida (para não bloquear o fluxo), mas informada ao chamador.
    Ao começar uma sessão nova, a anterior é encerrada e não pode reabrir.
    """

    def __init__(self) -> None:
        self._estados: dict[tuple[int, int], _EstadoSequencia] = {}
        self._lock = Lock()

    def admitir(self, observacao: Observacao) -> ResultadoSequencia:
        """Classifica uma observação representativa do pacote recebido.

        Chame uma única vez por pacote, usando por exemplo a primeira
        observação devolvida por ``decodificar_medicao_m1``. Se admitida,
        encaminhe todas as observações daquele mesmo pacote ao avaliador.
        """
        chave = (observacao.origem_modulo, observacao.id_ied)

        with self._lock:
            estado = self._estados.get(chave)
            if estado is None:
                self._estados[chave] = _EstadoSequencia(
                    sessao_atual=observacao.sessao_origem,
                    ultima_sequencia=observacao.sequencia,
                    sessoes_encerradas=set(),
                )
                return ResultadoSequencia.NOVA

            if observacao.sessao_origem == estado.sessao_atual:
                if observacao.sequencia == estado.ultima_sequencia:
                    return ResultadoSequencia.DUPLICADA
                if observacao.sequencia < estado.ultima_sequencia:
                    return ResultadoSequencia.ATRASADA

                anterior = estado.ultima_sequencia
                estado.ultima_sequencia = observacao.sequencia
                if observacao.sequencia > anterior + 1:
                    return ResultadoSequencia.LACUNA
                return ResultadoSequencia.NOVA

            if observacao.sessao_origem in estado.sessoes_encerradas:
                return ResultadoSequencia.SESSAO_ENCERRADA

            estado.sessoes_encerradas.add(estado.sessao_atual)
            estado.sessao_atual = observacao.sessao_origem
            estado.ultima_sequencia = observacao.sequencia
            return ResultadoSequencia.NOVA_SESSAO


def _objeto_sem_chaves_duplicadas(pares: list[tuple[str, Any]]) -> dict[str, Any]:
    objeto: dict[str, Any] = {}
    for chave, valor in pares:
        if chave in objeto:
            raise ErroDeProtocolo(f"Chave JSON repetida: {chave}")
        objeto[chave] = valor
    return objeto


def _numero_json_invalido(valor: str) -> None:
    raise ErroDeProtocolo(f"JSON contém número não permitido: {valor}")


def _decodificar_objeto_json(datagrama: bytes) -> dict[str, Any]:
    if not isinstance(datagrama, bytes):
        raise TypeError("O datagrama precisa ser bytes")
    try:
        texto = datagrama.decode("utf-8", errors="strict")
        pacote = json.loads(
            texto,
            object_pairs_hook=_objeto_sem_chaves_duplicadas,
            parse_constant=_numero_json_invalido,
        )
    except ErroDeProtocolo:
        raise
    except (UnicodeDecodeError, ValueError, RecursionError) as erro:
        raise ErroDeProtocolo("Datagrama não contém JSON UTF-8 válido") from erro

    if not isinstance(pacote, dict):
        raise ErroDeProtocolo("A mensagem JSON precisa ser um objeto")
    return pacote


def _exigir_texto(objeto: dict[str, Any], campo: str, maximo: int | None = None) -> str:
    valor = objeto.get(campo)
    if not isinstance(valor, str) or not valor.strip():
        raise ErroDeProtocolo(f"'{campo}' precisa ser texto não vazio")
    valor = valor.strip()
    if maximo is not None and len(valor) > maximo:
        raise ErroDeProtocolo(f"'{campo}' excede {maximo} caracteres")
    return valor


def _exigir_lista_textos(objeto: dict[str, Any], campo: str) -> tuple[str, ...]:
    valores = objeto.get(campo)
    if not isinstance(valores, list) or not valores:
        raise ErroDeProtocolo(f"'{campo}' precisa ser uma lista não vazia de textos")

    textos: list[str] = []
    for indice, valor in enumerate(valores):
        if not isinstance(valor, str) or not valor.strip():
            raise ErroDeProtocolo(f"'{campo}[{indice}]' precisa ser texto não vazio")
        texto = valor.strip()
        if texto in textos:
            raise ErroDeProtocolo(f"'{campo}' não pode repetir valores")
        textos.append(texto)
    return tuple(textos)


def _exigir_inteiro(
    objeto: dict[str, Any], campo: str, minimo: int = 0, maximo: int | None = None
) -> int:
    valor = objeto.get(campo)
    if (
        isinstance(valor, bool)
        or not isinstance(valor, int)
        or valor < minimo
        or (maximo is not None and valor > maximo)
    ):
        raise ErroDeProtocolo(f"'{campo}' precisa ser inteiro >= {minimo}")
    return valor


def _converter_numero_finito(campo: str, valor: object) -> float:
    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        raise ErroDeProtocolo(f"'{campo}' precisa ser numérico")
    try:
        numero = float(valor)
    except (OverflowError, ValueError) as erro:
        raise ErroDeProtocolo(f"'{campo}' está fora do intervalo numérico aceito") from erro
    if not math.isfinite(numero):
        raise ErroDeProtocolo(f"'{campo}' precisa ser finito")
    return numero


def _ler_timestamp(objeto: dict[str, Any]) -> str:
    canonico = objeto.get("timestampUtc")
    alias_professor = objeto.get("timpeStamping")
    alias_modulo1 = objeto.get("timeStamping")
    presentes = [v for v in (canonico, alias_professor, alias_modulo1) if v is not None]
    if presentes and any(valor != presentes[0] for valor in presentes[1:]):
        raise ErroDeProtocolo("Os campos de timestamp estão divergentes")

    valor = presentes[0] if presentes else None
    if not isinstance(valor, str) or not valor.endswith("Z"):
        raise ErroDeProtocolo("Informe timestamp UTC ISO 8601 terminando em 'Z'")
    try:
        datetime.fromisoformat(valor[:-1] + "+00:00")
    except ValueError as erro:
        raise ErroDeProtocolo("Timestamp UTC inválido") from erro
    return valor


def _validar_cabecalho(pacote: dict[str, Any], origem_esperada: int) -> tuple[int, str, int, str]:
    if _exigir_inteiro(pacote, "versao", minimo=1) != 1:
        raise ErroDeProtocolo("Versão do pacote não suportada")
    origem = _exigir_inteiro(pacote, "origemModulo", minimo=1)
    if origem != origem_esperada:
        raise ErroDeProtocolo(f"O pacote deve identificar origemModulo {origem_esperada}")
    id_ied = _exigir_inteiro(pacote, "idMU")
    sessao = _exigir_texto(pacote, "sessaoOrigem", maximo=32)
    sequencia = _exigir_inteiro(pacote, "numPct")
    timestamp = _ler_timestamp(pacote)
    return id_ied, sessao, sequencia, timestamp


def decodificar_medicao_m1(datagrama: bytes) -> tuple[Observacao, ...]:
    """Valida um JSON M1 99/1 ou 99/2 e normaliza seus valores.

    Cada observação devolvida representa um campo de uma fase. O chamador
    consulta ControleSequencia uma vez com uma observação representativa e,
    se o resultado for admitido, encaminha todas as observações do pacote.
    """
    return _decodificar_medicao_m1_objeto(_decodificar_objeto_json(datagrama))


def _decodificar_medicao_m1_objeto(pacote: dict[str, Any]) -> tuple[Observacao, ...]:
    if "URI" not in pacote and "uri" in pacote:
        return _decodificar_medicao_m1_modulo2(pacote)

    uri = pacote.get("URI")
    if not isinstance(uri, str) or uri not in {URI_MEDICAO_PERIODICA, URI_MEDICAO_URGENTE}:
        raise ErroDeProtocolo("'URI' não identifica um pacote de medição M1 aceito")
    id_ied, sessao, sequencia, timestamp = _validar_cabecalho(pacote, 1)
    frequencia = _exigir_inteiro(pacote, "freqEnvioMS", minimo=1)

    variaveis_descrepantes: tuple[str, ...] = ()
    fases_descrepantes: tuple[str, ...] = ()
    if uri == URI_MEDICAO_URGENTE:
        variaveis_descrepantes = _exigir_lista_textos(pacote, "variavelDescrepante")
        fases_descrepantes = _exigir_lista_textos(pacote, "faseDescrepante")
        if any(fase not in _FASES_VALIDAS for fase in fases_descrepantes):
            raise ErroDeProtocolo("'faseDescrepante' contém uma fase inválida")

    medidas = pacote.get("medidas")
    if not isinstance(medidas, list) or not 1 <= len(medidas) <= 4:
        raise ErroDeProtocolo("'medidas' precisa conter de 1 a 4 registros")

    observacoes: list[Observacao] = []
    vistos: set[tuple[str, str, str]] = set()
    for indice, medida in enumerate(medidas):
        if not isinstance(medida, dict):
            raise ErroDeProtocolo(f"'medidas[{indice}]' precisa ser um objeto")

        fase = _exigir_texto(medida, "fase")
        if fase not in _FASES_VALIDAS:
            raise ErroDeProtocolo(f"Fase inválida em 'medidas[{indice}]'")

        modalidade_recebida = _exigir_texto(medida, "tipoMedida").casefold()
        modalidade = _MODALIDADES.get(modalidade_recebida)
        if modalidade is None:
            raise ErroDeProtocolo("'tipoMedida' precisa ser RMS ou instantanea")
        modalidade_esperada = "RMS" if uri == URI_MEDICAO_PERIODICA else "instantanea"
        if modalidade != modalidade_esperada:
            raise ErroDeProtocolo(f"{uri} exige modalidade {modalidade_esperada}")

        campos_metadados = {"fase", "tipoMedida"}
        campos_valor = [
            campo
            for campo in medida
            if campo not in campos_metadados and not campo.startswith("unidade")
        ]
        quantidade_campos = 0
        for campo in campos_valor:
            if not campo.strip():
                raise ErroDeProtocolo(f"'medidas[{indice}]' contém nome de campo vazio")
            campo_unidade = f"unidade{campo[0].upper()}{campo[1:]}"
            if campo_unidade not in medida:
                raise ErroDeProtocolo(f"'{campo}' precisa declarar '{campo_unidade}'")

            quantidade_campos += 1
            unidade = _exigir_texto(medida, campo_unidade)
            unidade_canonica = _UNIDADES_CANONICAS.get(campo)
            if unidade_canonica is not None and unidade != unidade_canonica:
                raise ErroDeProtocolo(
                    f"'{campo}' precisa usar a unidade {unidade_canonica} neste contrato"
                )
            chave = (campo, fase, modalidade)
            if chave in vistos:
                raise ErroDeProtocolo("A mesma fase/campo/modalidade aparece mais de uma vez")
            vistos.add(chave)
            observacoes.append(
                Observacao(
                    uri=uri,
                    origem_modulo=1,
                    id_ied=id_ied,
                    sessao_origem=sessao,
                    sequencia=sequencia,
                    timestamp_utc=timestamp,
                    frequencia_envio_ms=frequencia,
                    campo=campo,
                    fase=fase,
                    modalidade=modalidade,
                    valor=_converter_numero_finito(campo, medida[campo]),
                    unidade=unidade,
                    variaveis_descrepantes=variaveis_descrepantes,
                    fases_descrepantes=fases_descrepantes,
                )
            )

        campos_valor_set = set(campos_valor)
        for campo in medida:
            if campo.startswith("unidade"):
                campo_medida = campo[len("unidade"):]
                if not campo_medida:
                    raise ErroDeProtocolo(f"'medidas[{indice}]' contém unidade sem campo associado")
                campo_medida = campo_medida[0].lower() + campo_medida[1:]
                if campo_medida not in campos_valor_set:
                    raise ErroDeProtocolo(f"'{campo}' não corresponde a uma medida presente")

        if quantidade_campos == 0:
            raise ErroDeProtocolo(f"'medidas[{indice}]' não contém grandeza numérica")

    if uri == URI_MEDICAO_URGENTE:
        campos_presentes = {observacao.campo for observacao in observacoes}
        fases_presentes = {observacao.fase for observacao in observacoes}
        if not set(variaveis_descrepantes).issubset(campos_presentes):
            raise ErroDeProtocolo("'variavelDescrepante' deve aparecer em 'medidas'")
        if not set(fases_descrepantes).issubset(fases_presentes):
            raise ErroDeProtocolo("'faseDescrepante' deve aparecer em 'medidas'")

    return tuple(observacoes)


def _decodificar_medicao_m1_modulo2(pacote: dict[str, Any]) -> tuple[Observacao, ...]:
    """Adapta 99/1 e 99/2 do formato usado pelo Módulo 2 do colega.

    Esse produtor usa ``uri``, ``versaoSchema``, ``timeStamping`` e não
    transmite ``sessaoOrigem`` ou ``freqEnvioMS``. Para o M4, ``svID`` serve
    como identidade estável da fonte e a modalidade vem da URI.
    """
    uri = pacote.get("uri")
    if uri not in {URI_MEDICAO_PERIODICA, URI_MEDICAO_URGENTE}:
        raise ErroDeProtocolo("'uri' não identifica uma medição M1 aceita")
    versao = pacote.get("versaoSchema")
    if not isinstance(versao, str) or re.fullmatch(r"1\.\d+", versao) is None:
        raise ErroDeProtocolo("'versaoSchema' do Módulo 1 precisa ser 1.x")
    id_ied = _exigir_inteiro(pacote, "idMU", minimo=1, maximo=254)
    sessao = pacote.get("svID", f"MU{id_ied}")
    if not isinstance(sessao, str) or not sessao.strip() or len(sessao) > 32:
        raise ErroDeProtocolo("'svID' precisa ser texto não vazio de até 32 caracteres")
    sequencia = _exigir_inteiro(pacote, "numPct")
    _exigir_inteiro(pacote, "smpCnt", minimo=0, maximo=9599)
    timestamp = _ler_timestamp(pacote)

    medidas = pacote.get("medidas")
    if not isinstance(medidas, list) or not 1 <= len(medidas) <= 3:
        raise ErroDeProtocolo("'medidas' do Módulo 1 precisa conter de 1 a 3 fases")

    modalidade = "RMS" if uri == URI_MEDICAO_PERIODICA else "instantanea"
    observacoes: list[Observacao] = []
    fases_vistas: set[str] = set()
    for indice, medida in enumerate(medidas):
        if not isinstance(medida, dict):
            raise ErroDeProtocolo(f"'medidas[{indice}]' precisa ser um objeto")
        fase = _exigir_texto(medida, "fase")
        if fase not in {"A", "B", "C"} or fase in fases_vistas:
            raise ErroDeProtocolo("As fases de 'medidas' precisam ser únicas e A, B ou C")
        fases_vistas.add(fase)
        campo_corrente = "correnteMeioCiclo" if uri == URI_MEDICAO_URGENTE else "corrente"
        if campo_corrente not in medida and campo_corrente == "correnteMeioCiclo":
            campo_corrente = "corrente"
        valor = _converter_numero_finito(campo_corrente, medida.get(campo_corrente))
        if valor < 0:
            raise ErroDeProtocolo(f"'{campo_corrente}' não pode ser negativo")
        qualidade = medida.get("qualidade", "BOA")
        if not isinstance(qualidade, str) or not qualidade.strip():
            raise ErroDeProtocolo("'qualidade' precisa ser texto")
        if qualidade.upper() == "INVALIDA":
            continue
        observacoes.append(
            Observacao(
                uri=uri,
                origem_modulo=1,
                id_ied=id_ied,
                sessao_origem=sessao.strip(),
                sequencia=sequencia,
                timestamp_utc=timestamp,
                frequencia_envio_ms=None,
                campo="corrente",
                fase=fase,
                modalidade=modalidade,
                valor=valor,
                unidade="A",
            )
        )
    if not observacoes:
        raise ErroDeProtocolo("O pacote não contém medições M1 válidas")
    return tuple(observacoes)


def decodificar_estado_m2(datagrama: bytes) -> tuple[Observacao, ...]:
    """Valida o estado de proteção proposto e o normaliza como observação."""
    return _decodificar_estado_m2_objeto(_decodificar_objeto_json(datagrama))


def _decodificar_estado_m2_objeto(pacote: dict[str, Any]) -> tuple[Observacao, ...]:
    if pacote.get("URI") != URI_ESTADO_PROTECAO:
        raise ErroDeProtocolo("'URI' não identifica um estado do Módulo 2")
    id_ied, sessao, sequencia, timestamp = _validar_cabecalho(pacote, 2)
    funcao = _exigir_texto(pacote, "funcao", maximo=32)
    estado = _exigir_texto(pacote, "estado", maximo=32)
    if estado not in {"normal", "trip", "indisponivel"}:
        raise ErroDeProtocolo("'estado' de proteção não é reconhecido")

    return (
        Observacao(
            uri=URI_ESTADO_PROTECAO,
            origem_modulo=2,
            id_ied=id_ied,
            sessao_origem=sessao,
            sequencia=sequencia,
            timestamp_utc=timestamp,
            frequencia_envio_ms=None,
            campo="estado",
            fase=None,
            modalidade=None,
            valor=estado,
            unidade=None,
            funcao=funcao,
        ),
    )


def decodificar_estado_m3(datagrama: bytes) -> tuple[Observacao, ...]:
    """Valida o estado de supervisão proposto e normaliza a resposta."""
    return _decodificar_estado_m3_objeto(_decodificar_objeto_json(datagrama))


def _decodificar_estado_m3_objeto(pacote: dict[str, Any]) -> tuple[Observacao, ...]:
    if pacote.get("URI") != URI_ESTADO_SUPERVISAO:
        raise ErroDeProtocolo("'URI' não identifica um estado do Módulo 3")
    id_ied, sessao, sequencia, timestamp = _validar_cabecalho(pacote, 3)
    monitorada = pacote.get("monitorada")
    if not isinstance(monitorada, bool):
        raise ErroDeProtocolo("'monitorada' precisa ser booleano")

    return (
        Observacao(
            uri=URI_ESTADO_SUPERVISAO,
            origem_modulo=3,
            id_ied=id_ied,
            sessao_origem=sessao,
            sequencia=sequencia,
            timestamp_utc=timestamp,
            frequencia_envio_ms=None,
            campo="monitorada",
            fase=None,
            modalidade=None,
            valor=monitorada,
            unidade=None,
        ),
    )


def decodificar_evento_m2(datagrama: bytes) -> tuple[Observacao, ...]:
    """Decodifica eventos 101/1 e 101/2 reais do Módulo 2 de referência.

    As três cópias de TRIP têm ``numPct`` diferentes, mas compartilham
    ``idEventoProtecao``. Esse identificador é guardado para a deduplicação
    no processador, evitando contar o mesmo disparo três vezes.
    """
    pacote = _decodificar_objeto_json(datagrama)
    uri = pacote.get("uri")
    evento = pacote.get("evento")
    if uri == URI_TRIP_M2 and evento == "TRIP":
        timestamp = pacote.get("timeStampingTrip")
        esperado = "trip"
    elif uri == URI_FIM_EVENTO_M2 and evento == "FIM_EVENTO":
        timestamp = pacote.get("timeStampingFim")
        esperado = "normal"
    else:
        raise ErroDeProtocolo("Evento M2 deve ser 101/1 TRIP ou 101/2 FIM_EVENTO")

    versao = pacote.get("versaoSchema")
    if not isinstance(versao, str) or re.fullmatch(r"1\.\d+", versao) is None:
        raise ErroDeProtocolo("'versaoSchema' do Módulo 2 precisa ser 1.x")
    origem = pacote.get("idOrigem")
    if not isinstance(origem, str) or not origem.strip():
        raise ErroDeProtocolo("'idOrigem' do Módulo 2 precisa ser texto não vazio")
    id_ied = _exigir_inteiro(pacote, "idMU", minimo=1, maximo=254)
    sequencia = _exigir_inteiro(pacote, "numPct")
    id_evento = _exigir_inteiro(pacote, "idEventoProtecao")
    if not isinstance(timestamp, str) or not timestamp.endswith("Z"):
        raise ErroDeProtocolo("Timestamp do evento M2 precisa ser ISO 8601 UTC terminado em Z")
    try:
        datetime.fromisoformat(timestamp[:-1] + "+00:00")
    except ValueError as erro:
        raise ErroDeProtocolo("Timestamp do evento M2 inválido") from erro
    funcao = _exigir_texto(pacote, "funcao")
    if funcao not in {"50", "51"}:
        raise ErroDeProtocolo("'funcao' do evento M2 deve ser 50 ou 51")
    if esperado == "trip":
        copia = _exigir_inteiro(pacote, "copia", minimo=1, maximo=3)
        _exigir_texto(pacote, "fase")
        _converter_numero_finito("corrente", pacote.get("corrente"))
    return (
        Observacao(
            uri=uri,
            origem_modulo=2,
            id_ied=id_ied,
            sessao_origem=origem.strip(),
            sequencia=sequencia,
            timestamp_utc=timestamp,
            frequencia_envio_ms=None,
            campo="estado",
            fase=None,
            modalidade=None,
            valor=esperado,
            unidade=None,
            funcao=funcao,
            id_evento_protecao=id_evento,
            tipo_evento=evento,
        ),
    )


def decodificar_pacote_m4(datagrama: bytes) -> tuple[Observacao, ...]:
    """Seleciona o decodificador conforme URI entre entradas M1, M2 e M3."""
    pacote = _decodificar_objeto_json(datagrama)
    uri = pacote.get("URI", pacote.get("uri"))
    if not isinstance(uri, str):
        raise ErroDeProtocolo("'URI' precisa ser texto")
    if uri in {URI_MEDICAO_PERIODICA, URI_MEDICAO_URGENTE}:
        return _decodificar_medicao_m1_objeto(pacote)
    if uri in {URI_TRIP_M2, URI_FIM_EVENTO_M2}:
        return decodificar_evento_m2(datagrama)
    if uri == URI_ESTADO_PROTECAO:
        return _decodificar_estado_m2_objeto(pacote)
    if uri == URI_ESTADO_SUPERVISAO:
        return _decodificar_estado_m3_objeto(pacote)
    raise ErroDeProtocolo("'URI' não identifica uma entrada aceita pelo Módulo 4")


def codificar_json_utf8(pacote: dict[str, Any]) -> bytes:
    """Codifica um objeto de pacote em JSON UTF-8 compacto, sem NaN/Infinity."""
    if not isinstance(pacote, dict):
        raise TypeError("O pacote precisa ser um dicionário")
    try:
        texto = json.dumps(
            pacote,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError) as erro:
        raise ErroDeProtocolo("Pacote não pode ser representado em JSON válido") from erro
    return texto.encode("utf-8")
