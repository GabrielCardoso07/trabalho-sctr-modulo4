"""Fila limitada e thread dedicada para avaliação de uma condição."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from queue import Full, Queue
from threading import Condition, Thread
from time import monotonic

from .protocolo import Observacao


class ErroTrabalhador(RuntimeError):
    """Erro levantado por uma falha dentro da thread de uma condição."""


@dataclass(frozen=True)
class _Tarefa:
    observacoes: tuple[Observacao, ...]
    recebido_ns: int


_PARAR = object()


class TrabalhadorCondicao:
    """Executa uma função de avaliação em uma thread e fila próprias.

    A fila limita a quantidade de trabalho pendente. Se atingir a capacidade,
    a nova solicitação é descartada e contabilizada; a recepção não fica
    bloqueada esperando que a condição termine de avaliar.
    """

    def __init__(
        self,
        identificador: str,
        avaliar: Callable[[tuple[Observacao, ...], int], object],
        capacidade_fila: int = 256,
    ) -> None:
        if not isinstance(identificador, str) or not identificador.strip():
            raise ValueError("O trabalhador precisa de um identificador")
        if (
            isinstance(capacidade_fila, bool)
            or not isinstance(capacidade_fila, int)
            or capacidade_fila < 1
        ):
            raise ValueError("capacidade_fila precisa ser inteiro positivo")
        if not callable(avaliar):
            raise TypeError("avaliar precisa ser chamável")

        self.identificador = identificador.strip()
        self._avaliar = avaliar
        self._fila: Queue[_Tarefa | object] = Queue(maxsize=capacidade_fila)
        self._condicao = Condition()
        self._pendentes = 0
        self._descartes = 0
        self._processadas = 0
        self._ultimo_resultado: object | None = None
        self._erro: Exception | None = None
        self._parando = False
        self._parada_enfileirada = False
        self._thread = Thread(
            target=self._executar,
            name=f"condicao-{self.identificador}",
            daemon=True,
        )
        self._thread.start()

    def enfileirar(
        self,
        observacoes: tuple[Observacao, ...],
        recebido_ns: int,
    ) -> bool:
        """Enfileira um lote; retorna False e conta descarte se a fila lotou."""
        if not isinstance(observacoes, tuple) or not observacoes:
            raise ValueError("observacoes precisa ser tupla não vazia")
        if any(not isinstance(obs, Observacao) for obs in observacoes):
            raise TypeError("observacoes precisa conter somente Observacao")
        if isinstance(recebido_ns, bool) or not isinstance(recebido_ns, int) or recebido_ns < 0:
            raise ValueError("recebido_ns precisa ser inteiro não negativo")

        tarefa = _Tarefa(observacoes, recebido_ns)
        with self._condicao:
            if self._parando:
                raise RuntimeError("O trabalhador já está sendo encerrado")
            self._pendentes += 1
            try:
                self._fila.put_nowait(tarefa)
            except Full:
                self._pendentes -= 1
                self._descartes += 1
                self._condicao.notify_all()
                return False
            return True

    def aguardar(self, timeout_s: float | None = None) -> None:
        """Espera os lotes já enfileirados terminarem ou lança timeout/erro."""
        if timeout_s is not None and timeout_s < 0:
            raise ValueError("timeout_s não pode ser negativo")
        limite = None if timeout_s is None else monotonic() + timeout_s
        with self._condicao:
            while self._pendentes:
                restante = None if limite is None else limite - monotonic()
                if restante is not None and restante <= 0:
                    raise TimeoutError(f"A condição {self.identificador} não ficou ociosa a tempo")
                self._condicao.wait(restante)
            if self._erro is not None:
                raise ErroTrabalhador(
                    f"A thread da condição {self.identificador} falhou"
                ) from self._erro

    def encerrar(self, timeout_s: float = 2.0) -> None:
        """Drena as tarefas e encerra a thread dentro do prazo indicado."""
        if timeout_s < 0:
            raise ValueError("timeout_s não pode ser negativo")
        limite = monotonic() + timeout_s
        with self._condicao:
            self._parando = True

        while True:
            with self._condicao:
                if self._parada_enfileirada:
                    break
                try:
                    self._fila.put_nowait(_PARAR)
                except Full:
                    restante = limite - monotonic()
                    if restante <= 0:
                        raise TimeoutError(f"Não foi possível encerrar {self.identificador}")
                    self._condicao.wait(min(restante, 0.05))
                else:
                    self._parada_enfileirada = True

        restante = max(0.0, limite - monotonic())
        self._thread.join(restante)
        if self._thread.is_alive():
            raise TimeoutError(f"A thread da condição {self.identificador} não encerrou a tempo")

    @property
    def descartes(self) -> int:
        with self._condicao:
            return self._descartes

    @property
    def processadas(self) -> int:
        with self._condicao:
            return self._processadas

    @property
    def pendentes(self) -> int:
        with self._condicao:
            return self._pendentes

    @property
    def ultimo_resultado(self) -> object | None:
        with self._condicao:
            return self._ultimo_resultado

    @property
    def erro(self) -> str | None:
        with self._condicao:
            if self._erro is None:
                return None
            return f"{type(self._erro).__name__}: {self._erro}"

    def _executar(self) -> None:
        while True:
            tarefa = self._fila.get()
            if tarefa is _PARAR:
                self._fila.task_done()
                return

            try:
                assert isinstance(tarefa, _Tarefa)
                resultado = self._avaliar(tarefa.observacoes, tarefa.recebido_ns)
                with self._condicao:
                    self._ultimo_resultado = resultado
                    self._processadas += 1
            except Exception as erro:
                with self._condicao:
                    if self._erro is None:
                        self._erro = erro
            finally:
                self._fila.task_done()
                with self._condicao:
                    self._pendentes -= 1
                    self._condicao.notify_all()
