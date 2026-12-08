"""Avaliação de condições E com dados recentes dos módulos 1, 2 e 3."""

from __future__ import annotations

from dataclasses import dataclass
import math
from threading import Lock
from typing import Literal

from .protocolo import Observacao


Operador = Literal["<", "=", ">"]
_OPERADORES = {"<", "=", ">"}
_FASES = {"A", "B", "C", "N"}
_MODALIDADES = {"rms": "RMS", "instantanea": "instantanea", "instantânea": "instantanea"}
_ESTADOS_M2 = {"normal", "trip", "indisponivel"}
_VALIDADE_NS = {
    1: 500_000_000,
    2: 1_000_000_000,
    3: 2_000_000_000,
}


@dataclass(frozen=True)
class PredicadoM4:
    """Seletor e comparação de uma fonte numérica, M2 ou M3.

    O IED é explícito em cada predicado nesta versão. Isso permite combinar,
    por exemplo, corrente da MU 3 com estado de proteção da MU 3 ou da MU 8.
    """

    origem_modulo: int
    id_ied: int
    campo: str
    operador: Operador
    valor_esperado: int | float | str | bool
    fase: str | None = None
    modalidade: str | None = None
    unidade: str | None = None
    funcao: str | None = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.origem_modulo, bool)
            or not isinstance(self.origem_modulo, int)
            or self.origem_modulo not in {1, 2, 3}
        ):
            raise ValueError("origem_modulo precisa ser 1, 2 ou 3")
        if isinstance(self.id_ied, bool) or not isinstance(self.id_ied, int) or self.id_ied < 0:
            raise ValueError("id_ied precisa ser um inteiro não negativo")
        if not isinstance(self.campo, str) or not self.campo.strip():
            raise ValueError("O predicado precisa identificar um campo")
        object.__setattr__(self, "campo", self.campo.strip())
        if not isinstance(self.operador, str) or self.operador not in _OPERADORES:
            raise ValueError("O operador precisa ser '<', '=' ou '>'")

        if self.origem_modulo == 1:
            if not isinstance(self.fase, str) or self.fase not in _FASES:
                raise ValueError("Predicado M1 precisa de fase A, B, C ou N")
            if not isinstance(self.modalidade, str):
                raise ValueError("Predicado M1 precisa declarar a modalidade")
            modalidade = _MODALIDADES.get(self.modalidade.strip().casefold())
            if modalidade is None:
                raise ValueError("Modalidade M1 precisa ser RMS ou instantânea")
            object.__setattr__(self, "modalidade", modalidade)
            if not isinstance(self.unidade, str) or not self.unidade.strip():
                raise ValueError("Predicado M1 precisa declarar a unidade")
            object.__setattr__(self, "unidade", self.unidade.strip())
            if self.funcao is not None:
                raise ValueError("funcao só é aplicável a predicados M2")
            if isinstance(self.valor_esperado, bool) or not isinstance(
                self.valor_esperado, (int, float)
            ):
                raise ValueError("Predicado M1 precisa comparar um número")
            try:
                valor = float(self.valor_esperado)
            except (OverflowError, ValueError) as erro:
                raise ValueError("O limite numérico está fora do intervalo aceito") from erro
            if not math.isfinite(valor):
                raise ValueError("O limite numérico precisa ser finito")
            object.__setattr__(self, "valor_esperado", valor)
        elif self.origem_modulo == 2:
            if self.campo != "estado" or self.operador != "=":
                raise ValueError("Predicado M2 compara o campo estado usando '='")
            if self.fase is not None or self.modalidade is not None or self.unidade is not None:
                raise ValueError("Predicado M2 não usa fase, modalidade ou unidade")
            if not isinstance(self.funcao, str) or not self.funcao.strip():
                raise ValueError("Predicado M2 precisa identificar a função de proteção")
            object.__setattr__(self, "funcao", self.funcao.strip())
            if not isinstance(self.valor_esperado, str) or self.valor_esperado not in _ESTADOS_M2:
                raise ValueError("Estado esperado de M2 não é reconhecido")
        else:
            if self.campo != "monitorada" or self.operador != "=":
                raise ValueError("Predicado M3 compara monitorada usando '='")
            if self.fase is not None or self.modalidade is not None or self.unidade is not None:
                raise ValueError("Predicado M3 não usa fase, modalidade ou unidade")
            if self.funcao is not None or not isinstance(self.valor_esperado, bool):
                raise ValueError("Predicado M3 precisa comparar monitorada com booleano")

    @property
    def chave_dado(self) -> tuple[int, int, str, str | None, str | None, str | None, str | None]:
        return (
            self.origem_modulo,
            self.id_ied,
            self.campo,
            self.fase,
            self.modalidade,
            self.unidade,
            self.funcao,
        )

    def corresponde(self, observacao: Observacao) -> bool:
        return self.chave_dado == (
            observacao.origem_modulo,
            observacao.id_ied,
            observacao.campo,
            observacao.fase,
            observacao.modalidade,
            observacao.unidade,
            observacao.funcao,
        )

    def avaliar(self, valor_recebido: object) -> bool:
        if self.origem_modulo == 1:
            if isinstance(valor_recebido, bool) or not isinstance(
                valor_recebido, (int, float)
            ):
                return False
            try:
                valor = float(valor_recebido)
            except (OverflowError, ValueError):
                return False
            if not math.isfinite(valor):
                return False
            limite = float(self.valor_esperado)
            if self.operador == ">":
                return valor > limite
            if self.operador == "<":
                return valor < limite
            return valor == limite
        return type(valor_recebido) is type(self.valor_esperado) and (
            valor_recebido == self.valor_esperado
        )


@dataclass(frozen=True)
class SnapshotCondicao:
    identificador: str
    nome: str
    situacao: bool | None
    total: int
    janela: int
    por_ied_total: dict[int, int]
    por_ied_janela: dict[int, int]


@dataclass(frozen=True)
class _ValorAtual:
    valor: object
    recebido_ns: int


class CondicaoComposta:
    """Condição de até quatro predicados E com cache e validade temporal.

    ``atualizar_lote`` recebe juntas todas as observações de um pacote. Assim,
    dois campos transportados no mesmo pacote geram no máximo uma avaliação
    da condição para esse evento de entrada.
    """

    def __init__(
        self,
        identificador: str,
        nome: str,
        predicados: tuple[PredicadoM4, ...] | list[PredicadoM4],
        combinacao: str = "E",
    ) -> None:
        if not isinstance(identificador, str) or not identificador.strip():
            raise ValueError("A condição precisa de um identificador")
        self.identificador = identificador.strip()
        if len(self.identificador) > 32:
            raise ValueError("O identificador da condição pode ter até 32 caracteres")
        if not isinstance(nome, str) or not nome.strip():
            raise ValueError("A condição precisa de um nome")
        self.nome = nome.strip()
        if len(self.nome) > 64:
            raise ValueError("O nome da condição pode ter até 64 caracteres")
        if combinacao != "E":
            raise ValueError("A combinação aceita nesta versão é E")
        if not isinstance(predicados, (tuple, list)) or not 1 <= len(predicados) <= 4:
            raise ValueError("A condição precisa ter de 1 a 4 predicados")
        if any(not isinstance(predicado, PredicadoM4) for predicado in predicados):
            raise TypeError("Todos os predicados precisam ser instâncias de PredicadoM4")

        self.predicados = tuple(predicados)
        self._cache: dict[tuple[int, int, str, str | None, str | None, str | None, str | None], _ValorAtual] = {}
        self._lock = Lock()
        self._situacao: bool | None = None
        self._total = 0
        self._janela = 0
        self._por_ied_total = {ied: 0 for ied in self._ieds}
        self._por_ied_janela = {ied: 0 for ied in self._ieds}

    @property
    def _ieds(self) -> tuple[int, ...]:
        return tuple(dict.fromkeys(predicado.id_ied for predicado in self.predicados))

    def depende_de(self, observacoes: tuple[Observacao, ...]) -> bool:
        """Indica se ao menos uma observação do lote alimenta esta condição."""
        return any(
            predicado.corresponde(observacao)
            for predicado in self.predicados
            for observacao in observacoes
        )

    def atualizar_lote(
        self,
        observacoes: tuple[Observacao, ...] | list[Observacao],
        recebido_ns: int,
        agora_ns: int | None = None,
    ) -> SnapshotCondicao | None:
        """Atualiza dependências e avalia uma vez se algum dado for relevante."""
        if isinstance(recebido_ns, bool) or not isinstance(recebido_ns, int) or recebido_ns < 0:
            raise ValueError("recebido_ns precisa ser inteiro não negativo")
        if agora_ns is None:
            agora_ns = recebido_ns
        if isinstance(agora_ns, bool) or not isinstance(agora_ns, int) or agora_ns < 0:
            raise ValueError("agora_ns precisa ser inteiro não negativo")
        if not isinstance(observacoes, (tuple, list)) or any(
            not isinstance(observacao, Observacao) for observacao in observacoes
        ):
            raise TypeError("observacoes precisa ser uma lista ou tupla de Observacao")

        with self._lock:
            relevante = False
            for observacao in observacoes:
                for predicado in self.predicados:
                    if predicado.corresponde(observacao):
                        self._cache[predicado.chave_dado] = _ValorAtual(
                            observacao.valor, recebido_ns
                        )
                        relevante = True

            if not relevante:
                return None

            situacao = self._avaliar_com_cache(agora_ns)
            self._situacao = situacao
            if situacao is True:
                self._total += 1
                self._janela += 1
                for id_ied in self._ieds:
                    self._por_ied_total[id_ied] += 1
                    self._por_ied_janela[id_ied] += 1
            return self._snapshot_sem_lock()

    def consultar(self, agora_ns: int) -> bool | None:
        """Calcula estado atual sem registrar nova ocorrência."""
        if isinstance(agora_ns, bool) or not isinstance(agora_ns, int) or agora_ns < 0:
            raise ValueError("agora_ns precisa ser inteiro não negativo")
        with self._lock:
            self._situacao = self._avaliar_com_cache(agora_ns)
            return self._situacao

    def cortar_janela(self) -> SnapshotCondicao:
        """Obtém e zera apenas as contagens da janela, preservando acumulados."""
        with self._lock:
            snapshot = self._snapshot_sem_lock()
            self._janela = 0
            self._por_ied_janela = {ied: 0 for ied in self._ieds}
            return snapshot

    def restaurar_janela(self, snapshot: SnapshotCondicao) -> None:
        """Reincorpora as ocorrências cortadas quando uma publicação falha."""
        if not isinstance(snapshot, SnapshotCondicao) or snapshot.identificador != self.identificador:
            raise ValueError("O snapshot precisa pertencer a esta condição")
        if snapshot.janela < 0 or any(valor < 0 for valor in snapshot.por_ied_janela.values()):
            raise ValueError("As contagens da janela não podem ser negativas")
        with self._lock:
            self._janela += snapshot.janela
            for id_ied, valor in snapshot.por_ied_janela.items():
                self._por_ied_janela[id_ied] = self._por_ied_janela.get(id_ied, 0) + valor

    def snapshot(self) -> SnapshotCondicao:
        with self._lock:
            return self._snapshot_sem_lock()

    def _avaliar_com_cache(self, agora_ns: int) -> bool | None:
        for predicado in self.predicados:
            atual = self._cache.get(predicado.chave_dado)
            if atual is None:
                return None
            limite_ns = _VALIDADE_NS[predicado.origem_modulo]
            idade_ns = agora_ns - atual.recebido_ns
            if idade_ns < 0 or idade_ns > limite_ns:
                return None

        for predicado in self.predicados:
            atual = self._cache[predicado.chave_dado]
            if not predicado.avaliar(atual.valor):
                return False
        return True

    def _snapshot_sem_lock(self) -> SnapshotCondicao:
        return SnapshotCondicao(
            identificador=self.identificador,
            nome=self.nome,
            situacao=self._situacao,
            total=self._total,
            janela=self._janela,
            por_ied_total=self._por_ied_total.copy(),
            por_ied_janela=self._por_ied_janela.copy(),
        )
