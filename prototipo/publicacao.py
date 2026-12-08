"""Monta relatórios periódicos JSON do Módulo 4 para o Módulo 3."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from threading import Event, Lock, Thread
from time import monotonic, monotonic_ns
from uuid import uuid4

from .condicao_composta import SnapshotCondicao
from .processador import ProcessadorM4, SnapshotRegraNumerica
from .protocolo import URI_RELATORIO_MODULO4, codificar_json_utf8


class MontadorRelatorioM4:
    """Serializa totais, estados e contagens da última janela em JSON UTF-8.

    O montador corta a janela de cada condição no momento da captura, mantendo
    intactas as contagens acumuladas. O envio pela rede fica a cargo de uma
    etapa posterior e usa os bytes retornados por ``montar``.
    """

    def __init__(
        self,
        processador: ProcessadorM4,
        *,
        sessao: str | None = None,
        periodo_ms: int = 500,
        max_bytes: int = 1200,
        max_partes: int = 64,
    ) -> None:
        if not isinstance(processador, ProcessadorM4):
            raise TypeError("processador precisa ser uma instância de ProcessadorM4")
        if (
            isinstance(periodo_ms, bool)
            or not isinstance(periodo_ms, int)
            or periodo_ms < 1
        ):
            raise ValueError("periodo_ms precisa ser um inteiro positivo")
        if sessao is None:
            sessao = str(uuid4())
        if not isinstance(sessao, str) or not sessao.strip():
            raise ValueError("sessao precisa ser um identificador não vazio")
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes precisa ser um inteiro positivo")
        if isinstance(max_partes, bool) or not isinstance(max_partes, int) or max_partes < 1:
            raise ValueError("max_partes precisa ser um inteiro positivo")

        self._processador = processador
        self.sessao = sessao.strip()
        self.periodo_ms = periodo_ms
        self.max_bytes = max_bytes
        self.max_partes = max_partes
        self._sequencia = 0
        self._lock = Lock()

    @property
    def sequencia(self) -> int:
        with self._lock:
            return self._sequencia

    def montar(
        self,
        *,
        agora_ns: int | None = None,
        instante_utc: datetime | None = None,
    ) -> tuple[bytes, ...]:
        """Corta a janela atual e devolve uma ou mais partes JSON UTF-8."""
        datagramas, _ = self.preparar(agora_ns=agora_ns, instante_utc=instante_utc)
        return datagramas

    def preparar(
        self,
        *,
        agora_ns: int | None = None,
        instante_utc: datetime | None = None,
    ) -> tuple[tuple[bytes, ...], dict[str, SnapshotCondicao | SnapshotRegraNumerica]]:
        """Monta as partes e devolve o retrato necessário para recuperar a janela."""
        if agora_ns is None:
            agora_ns = monotonic_ns()
        if isinstance(agora_ns, bool) or not isinstance(agora_ns, int) or agora_ns < 0:
            raise ValueError("agora_ns precisa ser inteiro não negativo")
        gerado_em = self._formatar_instante(instante_utc)

        with self._lock:
            snapshots = self._processador.cortar_janelas(agora_ns)
            try:
                descartes = self._processador.descartes_por_condicao()
                proxima_sequencia = self._sequencia + 1
                pacote = self._construir_pacote(snapshots, descartes, gerado_em)
                pacote["sequencia"] = proxima_sequencia
                partes = self._serializar_partes(pacote)
            except Exception:
                self._processador.restaurar_janelas(snapshots)
                raise
            self._sequencia = proxima_sequencia
            return partes, snapshots

    def restaurar_janelas(
        self, snapshots: dict[str, SnapshotCondicao | SnapshotRegraNumerica]
    ) -> None:
        """Recupera as ocorrências de uma publicação que o transporte rejeitou."""
        with self._lock:
            self._processador.restaurar_janelas(snapshots)


    def _serializar_partes(self, pacote: dict[str, object]) -> tuple[bytes, ...]:
        registros = pacote.get("registros")
        if not isinstance(registros, list):
            raise ValueError("O relatório precisa conter uma lista de registros")
        cabecalho = {chave: valor for chave, valor in pacote.items() if chave != "registros"}
        chunks: list[list[dict[str, object]]] = []
        atual: list[dict[str, object]] = []

        for registro in registros:
            if not isinstance(registro, dict):
                raise ValueError("Cada registro do relatório precisa ser um objeto")
            tentativa = atual + [registro]
            amostra = self._pacote_de_parte(cabecalho, tentativa, self.max_partes, self.max_partes)
            if len(codificar_json_utf8(amostra)) <= self.max_bytes:
                atual = tentativa
                continue
            if not atual:
                raise ValueError("Um registro excede o tamanho máximo de uma parte")
            chunks.append(atual)
            atual = [registro]
            amostra = self._pacote_de_parte(cabecalho, atual, self.max_partes, self.max_partes)
            if len(codificar_json_utf8(amostra)) > self.max_bytes:
                raise ValueError("Um registro excede o tamanho máximo de uma parte")

        if atual:
            chunks.append(atual)
        if not chunks:
            chunks.append([])
        if len(chunks) > self.max_partes:
            raise ValueError("O relatório excede a quantidade máxima de partes")

        quantidade = len(chunks)
        serializadas = tuple(
            codificar_json_utf8(
                self._pacote_de_parte(cabecalho, chunk, indice, quantidade)
            )
            for indice, chunk in enumerate(chunks, start=1)
        )
        if any(len(parte) > self.max_bytes for parte in serializadas):
            raise ValueError("Uma parte serializada excede max_bytes")
        return serializadas

    @staticmethod
    def _pacote_de_parte(
        cabecalho: dict[str, object],
        registros: list[dict[str, object]],
        indice: int,
        quantidade: int,
    ) -> dict[str, object]:
        return {
            **cabecalho,
            "parte": indice,
            "partes": quantidade,
            "registros": registros,
        }

    def _construir_pacote(
        self,
        snapshots: dict[str, SnapshotCondicao | SnapshotRegraNumerica],
        descartes: dict[str, int],
        gerado_em: str,
    ) -> dict[str, object]:
        total_geral = sum(snapshot.total for snapshot in snapshots.values())
        janela_geral = sum(snapshot.janela for snapshot in snapshots.values())
        total_por_ied: dict[int, int] = {}
        janela_por_ied: dict[int, int] = {}

        for snapshot in snapshots.values():
            if isinstance(snapshot, SnapshotRegraNumerica):
                totais = {
                    self._id_mu(id_ied): total
                    for id_ied, total in snapshot.por_ied.items()
                }
                janelas = {
                    self._id_mu(id_ied): total
                    for id_ied, total in snapshot.por_ied_janela.items()
                }
            else:
                totais = snapshot.por_ied_total
                janelas = snapshot.por_ied_janela
            for id_ied, total in totais.items():
                total_por_ied[id_ied] = total_por_ied.get(id_ied, 0) + total
            for id_ied, total in janelas.items():
                janela_por_ied[id_ied] = janela_por_ied.get(id_ied, 0) + total

        registros: list[dict[str, object]] = [
            {"tipo": "geral", "total": total_geral, "janela": janela_geral}
        ]
        for id_ied in sorted(total_por_ied.keys() | janela_por_ied.keys()):
            registros.append(
                {
                    "tipo": "ied",
                    "idMU": id_ied,
                    "total": total_por_ied.get(id_ied, 0),
                    "janela": janela_por_ied.get(id_ied, 0),
                }
            )

        for identificador, snapshot in snapshots.items():
            if isinstance(snapshot, SnapshotRegraNumerica):
                expressao = snapshot.expressao
            else:
                expressao = snapshot.nome
            registro_regra: dict[str, object] = {
                "tipo": "regra",
                "id": identificador,
                "versao": 1,
                "total": snapshot.total,
                "janela": snapshot.janela,
                "descartes": descartes.get(identificador, 0),
                "expressao": expressao,
            }
            if isinstance(snapshot, SnapshotRegraNumerica):
                if snapshot.nome:
                    registro_regra["nome"] = snapshot.nome
                registro_regra["amostrasVencidas"] = snapshot.amostras_vencidas
            registros.append(registro_regra)

            if isinstance(snapshot, SnapshotRegraNumerica):
                for id_ied, situacao in sorted(snapshot.estado_por_ied.items()):
                    registros.append(
                        {
                            "tipo": "estado",
                            "id": identificador,
                            "alvos": [self._id_mu(id_ied)],
                            "situacao": self._situacao(situacao),
                        }
                    )
            else:
                alvos = sorted(snapshot.por_ied_total)
                registros.append(
                    {
                        "tipo": "estado",
                        "id": identificador,
                        "alvos": alvos,
                        "situacao": self._situacao(snapshot.situacao),
                    }
                )

        return {
            "URI": URI_RELATORIO_MODULO4,
            "versao": 1,
            "tipo": "relatorio_modulo4",
            "sessao": self.sessao,
            "geradoEm": gerado_em,
            "periodoMs": self.periodo_ms,
            "janelaMs": self.periodo_ms,
            "registros": registros,
        }

    @staticmethod
    def _formatar_instante(instante_utc: datetime | None) -> str:
        if instante_utc is None:
            instante_utc = datetime.now(timezone.utc)
        if (
            not isinstance(instante_utc, datetime)
            or instante_utc.tzinfo is None
            or instante_utc.utcoffset() is None
        ):
            raise ValueError("instante_utc precisa incluir fuso horário")
        return (
            instante_utc.astimezone(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )

    @staticmethod
    def _situacao(situacao: bool | None) -> str:
        if situacao is True:
            return "atendida"
        if situacao is False:
            return "nao_atendida"
        return "indeterminada"

    @staticmethod
    def _id_mu(id_ied: str) -> int:
        prefixo = "MU-"
        if not isinstance(id_ied, str) or not id_ied.startswith(prefixo):
            raise ValueError(f"Identificador interno de IED inválido: {id_ied!r}")
        try:
            return int(id_ied[len(prefixo) :])
        except ValueError as erro:
            raise ValueError(f"Identificador interno de IED inválido: {id_ied!r}") from erro


class PublicadorPeriodico:
    """Chama um transporte fornecido pelo programa em intervalos regulares.

    ``enviar`` recebe todas as partes do mesmo relatório. A classe não escolhe
    transporte nem endereço de rede, pois isso depende da integração com M3.
    """

    def __init__(
        self,
        montador: MontadorRelatorioM4,
        enviar: Callable[[tuple[bytes, ...]], object],
    ) -> None:
        if not isinstance(montador, MontadorRelatorioM4):
            raise TypeError("montador precisa ser uma instância de MontadorRelatorioM4")
        if not callable(enviar):
            raise TypeError("enviar precisa ser uma função chamável")
        self._montador = montador
        self._enviar = enviar
        self._parar = Event()
        self._lock = Lock()
        self._thread: Thread | None = None
        self._publicacoes = 0
        self._falhas = 0
        self._erro: str | None = None

    def iniciar(self) -> None:
        """Inicia uma única thread de publicação periódica."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                raise RuntimeError("O publicador já está em execução")
            self._parar.clear()
            self._thread = Thread(
                target=self._executar,
                name="publicador-m4",
                daemon=True,
            )
            self._thread.start()

    def publicar_uma_vez(self) -> tuple[bytes, ...]:
        """Envia um relatório agora; em falha devolve as ocorrências à janela."""
        datagramas, snapshots = self._montador.preparar()
        try:
            self._enviar(datagramas)
        except Exception as erro:
            self._montador.restaurar_janelas(snapshots)
            with self._lock:
                self._falhas += 1
                self._erro = f"{type(erro).__name__}: {erro}"
            raise
        with self._lock:
            self._publicacoes += 1
            self._erro = None
        return datagramas

    def encerrar(self, timeout_s: float = 2.0) -> None:
        """Solicita parada e espera a thread terminar no prazo indicado."""
        if timeout_s < 0:
            raise ValueError("timeout_s não pode ser negativo")
        with self._lock:
            thread = self._thread
            self._parar.set()
        if thread is not None:
            thread.join(timeout_s)
            if thread.is_alive():
                raise TimeoutError("O publicador não encerrou a tempo")

    @property
    def publicacoes(self) -> int:
        with self._lock:
            return self._publicacoes

    @property
    def falhas(self) -> int:
        with self._lock:
            return self._falhas

    @property
    def erro(self) -> str | None:
        with self._lock:
            return self._erro

    def _executar(self) -> None:
        periodo_s = self._montador.periodo_ms / 1000
        proximo = monotonic() + periodo_s
        while not self._parar.is_set():
            if self._parar.wait(max(0.0, proximo - monotonic())):
                return
            try:
                self.publicar_uma_vez()
            except Exception:
                pass
            proximo += periodo_s
            agora = monotonic()
            while proximo <= agora:
                proximo += periodo_s
