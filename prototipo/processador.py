"""Distribui pacotes M1/M2/M3 às condições do Módulo 4."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic, monotonic_ns

from .avaliador import Condicao, ContadorCondicao
from .condicao_composta import CondicaoComposta, SnapshotCondicao
from .protocolo import (
    ControleSequencia,
    Observacao,
    ResultadoSequencia,
    decodificar_pacote_m4,
)
from .trabalhador import TrabalhadorCondicao


_FASES = {"A", "B", "C", "N"}
_MODALIDADES = {
    "rms": "RMS",
    "instantanea": "instantanea",
    "instantânea": "instantanea",
}
_VALIDADE_M1_NS = 500_000_000


@dataclass
class RegraNumericaM1:
    """Predicado numérico simples que seleciona dados de pacotes do M1.

    ``id_ied=None`` significa que a regra acompanha qualquer IED que envie
    uma observação correspondente. A comparação e a contagem ficam no
    ``ContadorCondicao`` já existente.
    """

    condicao: Condicao
    campo: str
    fase: str
    modalidade: str
    unidade: str
    id_ied: int | None = None
    nome: str = ""
    contador: ContadorCondicao = field(init=False, repr=False)
    _vencidos: int = field(default=0, init=False, repr=False)
    _ultimo_recebimento_ns: dict[str, int] = field(default_factory=dict, init=False, repr=False)
    _janela_total: int = field(default=0, init=False, repr=False)
    _janela_por_ied: dict[str, int] = field(default_factory=dict, init=False, repr=False)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not isinstance(self.condicao, Condicao):
            raise TypeError("condicao precisa ser uma instância de Condicao")
        if not isinstance(self.campo, str) or not self.campo.strip():
            raise ValueError("A regra precisa identificar o campo da medição")
        self.campo = self.campo.strip()

        if not isinstance(self.fase, str) or self.fase.strip().upper() not in _FASES:
            raise ValueError("A fase precisa ser A, B, C ou N")
        self.fase = self.fase.strip().upper()

        if not isinstance(self.modalidade, str):
            raise ValueError("A modalidade precisa ser RMS ou instantânea")
        modalidade = _MODALIDADES.get(self.modalidade.strip().casefold())
        if modalidade is None:
            raise ValueError("A modalidade precisa ser RMS ou instantânea")
        self.modalidade = modalidade

        if not isinstance(self.unidade, str) or not self.unidade.strip():
            raise ValueError("A regra precisa declarar a unidade da medição")
        self.unidade = self.unidade.strip()

        if self.id_ied is not None and (
            isinstance(self.id_ied, bool)
            or not isinstance(self.id_ied, int)
            or self.id_ied < 0
        ):
            raise ValueError("id_ied precisa ser um inteiro não negativo ou None")

        if not isinstance(self.nome, str):
            raise TypeError("nome precisa ser texto")
        self.nome = self.nome.strip()
        if len(self.nome) > 64:
            raise ValueError("O nome da regra pode ter até 64 caracteres")

        self.contador = ContadorCondicao(self.condicao)

    @property
    def identificador(self) -> str:
        return self.condicao.identificador

    @property
    def expressao(self) -> str:
        return (
            f"{self.campo} fase {self.fase} {self.modalidade} "
            f"{self.condicao.operador} {self.condicao.limite:g} {self.unidade}"
        )

    def corresponde(self, observacao: Observacao) -> bool:
        """Verifica se uma observação pertence ao alvo desta regra."""
        return (
            observacao.origem_modulo == 1
            and (self.id_ied is None or observacao.id_ied == self.id_ied)
            and observacao.campo == self.campo
            and observacao.fase == self.fase
            and observacao.modalidade == self.modalidade
            and observacao.unidade == self.unidade
        )

    def descartar_vencido(self, id_ied: str) -> None:
        with self._lock:
            self.contador.marcar_indeterminada(id_ied)
            self._vencidos += 1

    def processar_observacao(
        self, id_ied: str, valor: float, recebido_ns: int
    ) -> tuple[bool, int, dict[str, int], dict[str, bool | None]]:
        with self._lock:
            satisfeita = self.contador.processar(id_ied=id_ied, valor=valor)
            self._ultimo_recebimento_ns[id_ied] = recebido_ns
            if satisfeita:
                self._janela_total += 1
                self._janela_por_ied[id_ied] = self._janela_por_ied.get(id_ied, 0) + 1
            total, por_ied, estados = self.contador.snapshot()
            return satisfeita, total, por_ied, estados

    def snapshot(
        self, agora_ns: int
    ) -> tuple[int, dict[str, int], dict[str, bool | None], int, int, dict[str, int]]:
        with self._lock:
            return self._snapshot_sem_lock(agora_ns)

    def cortar_janela(
        self, agora_ns: int
    ) -> tuple[int, dict[str, int], dict[str, bool | None], int, int, dict[str, int]]:
        """Copia o resultado e zera só as ocorrências da janela atual."""
        with self._lock:
            snapshot = self._snapshot_sem_lock(agora_ns)
            self._janela_total = 0
            self._janela_por_ied.clear()
            return snapshot

    def restaurar_janela(self, total: int, por_ied: dict[str, int]) -> None:
        """Reincorpora uma janela capturada cujo relatório não foi enviado."""
        if isinstance(total, bool) or not isinstance(total, int) or total < 0:
            raise ValueError("total precisa ser um inteiro não negativo")
        if not isinstance(por_ied, dict) or any(
            not isinstance(id_ied, str)
            or isinstance(valor, bool)
            or not isinstance(valor, int)
            or valor < 0
            for id_ied, valor in por_ied.items()
        ):
            raise ValueError("por_ied precisa mapear IDs a contagens não negativas")
        with self._lock:
            self._janela_total += total
            for id_ied, valor in por_ied.items():
                self._janela_por_ied[id_ied] = self._janela_por_ied.get(id_ied, 0) + valor

    def _snapshot_sem_lock(
        self, agora_ns: int
    ) -> tuple[int, dict[str, int], dict[str, bool | None], int, int, dict[str, int]]:
        _, _, estados_atuais = self.contador.snapshot()
        for id_ied, recebido_ns in self._ultimo_recebimento_ns.items():
            idade_ns = agora_ns - recebido_ns
            if (
                (idade_ns < 0 or idade_ns > _VALIDADE_M1_NS)
                and estados_atuais.get(id_ied) is not None
            ):
                self.contador.marcar_indeterminada(id_ied)
                self._vencidos += 1
        total, por_ied, estados = self.contador.snapshot()
        return (
            total,
            por_ied,
            estados,
            self._vencidos,
            self._janela_total,
            self._janela_por_ied.copy(),
        )

    @property
    def amostras_vencidas(self) -> int:
        with self._lock:
            return self._vencidos


@dataclass(frozen=True)
class ResultadoAvaliacao:
    identificador_regra: str
    id_ied: int
    campo: str
    fase: str
    valor: float
    satisfeita: bool
    total_regra: int
    total_ied: int


@dataclass(frozen=True)
class ResultadoPacote:
    sequencia: ResultadoSequencia
    observacoes_no_pacote: int
    condicoes_enfileiradas: tuple[str, ...]
    filas_cheias: tuple[str, ...]


@dataclass(frozen=True)
class SnapshotRegraNumerica:
    identificador: str
    nome: str
    expressao: str
    total: int
    janela: int
    por_ied: dict[str, int]
    por_ied_janela: dict[str, int]
    estado_por_ied: dict[str, bool | None]
    amostras_vencidas: int
    descartes_fila: int


class ProcessadorM4:
    """Decodifica e encaminha cada condição à sua thread e fila dedicadas."""

    def __init__(self, capacidade_fila_por_condicao: int = 256) -> None:
        if (
            isinstance(capacidade_fila_por_condicao, bool)
            or not isinstance(capacidade_fila_por_condicao, int)
            or capacidade_fila_por_condicao < 1
        ):
            raise ValueError("capacidade_fila_por_condicao precisa ser inteiro positivo")
        self._controle_sequencia = ControleSequencia()
        self._regras: dict[str, RegraNumericaM1] = {}
        self._condicoes_compostas: dict[str, CondicaoComposta] = {}
        self._trabalhadores: dict[str, TrabalhadorCondicao] = {}
        self._eventos_m2_vistos: set[tuple[int, int, str]] = set()
        self._ordem_eventos_m2: deque[tuple[int, int, str]] = deque()
        self._capacidade_fila = capacidade_fila_por_condicao
        self._lock = Lock()
        self._encerrado = False

    def cadastrar_regra(self, regra: RegraNumericaM1) -> None:
        """Registra uma regra, rejeitando IDs já usados nesta execução."""
        if not isinstance(regra, RegraNumericaM1):
            raise TypeError("regra precisa ser uma instância de RegraNumericaM1")
        with self._lock:
            self._garantir_ativo()
            if regra.identificador in self._regras or regra.identificador in self._condicoes_compostas:
                raise ValueError(f"Já existe uma regra com ID {regra.identificador}")

            def avaliar_lote(
                observacoes: tuple[Observacao, ...],
                recebido_ns: int,
                regra_cadastrada: RegraNumericaM1 = regra,
            ) -> tuple[ResultadoAvaliacao, ...]:
                resultados: list[ResultadoAvaliacao] = []
                for observacao in observacoes:
                    if not regra_cadastrada.corresponde(observacao):
                        continue
                    id_ied_contador = f"MU-{observacao.id_ied}"
                    idade_ns = monotonic_ns() - recebido_ns
                    if idade_ns < 0 or idade_ns > _VALIDADE_M1_NS:
                        regra_cadastrada.descartar_vencido(id_ied_contador)
                        continue
                    if isinstance(observacao.valor, bool) or not isinstance(
                        observacao.valor, (int, float)
                    ):
                        continue
                    satisfeita, total, por_ied, _ = regra_cadastrada.processar_observacao(
                        id_ied=id_ied_contador,
                        valor=observacao.valor,
                        recebido_ns=recebido_ns,
                    )
                    resultados.append(
                        ResultadoAvaliacao(
                            identificador_regra=regra_cadastrada.identificador,
                            id_ied=observacao.id_ied,
                            campo=observacao.campo,
                            fase=observacao.fase or "",
                            valor=float(observacao.valor),
                            satisfeita=satisfeita,
                            total_regra=total,
                            total_ied=por_ied.get(id_ied_contador, 0),
                        )
                    )
                return tuple(resultados)

            trabalhador = TrabalhadorCondicao(
                regra.identificador,
                avaliar_lote,
                capacidade_fila=self._capacidade_fila,
            )
            self._regras[regra.identificador] = regra
            self._trabalhadores[regra.identificador] = trabalhador

    def cadastrar_condicao(self, condicao: CondicaoComposta) -> None:
        """Registra condição composta de predicados M1, M2 e/ou M3."""
        if not isinstance(condicao, CondicaoComposta):
            raise TypeError("condicao precisa ser uma instância de CondicaoComposta")
        with self._lock:
            self._garantir_ativo()
            if (
                condicao.identificador in self._regras
                or condicao.identificador in self._condicoes_compostas
            ):
                raise ValueError(f"Já existe uma regra com ID {condicao.identificador}")

            trabalhador = TrabalhadorCondicao(
                condicao.identificador,
                lambda observacoes, recebido_ns: condicao.atualizar_lote(
                    observacoes, recebido_ns, monotonic_ns()
                ),
                capacidade_fila=self._capacidade_fila,
            )
            self._condicoes_compostas[condicao.identificador] = condicao
            self._trabalhadores[condicao.identificador] = trabalhador

    def processar_datagrama(self, datagrama: bytes) -> ResultadoPacote:
        """Valida/admite pacote e enfileira um lote por condição dependente."""
        with self._lock:
            self._garantir_ativo()
            recebido_ns = monotonic_ns()
            observacoes = decodificar_pacote_m4(datagrama)
            observacao_representativa = observacoes[0]
            if observacao_representativa.id_evento_protecao is not None:
                chave_evento = (
                    observacao_representativa.id_ied,
                    observacao_representativa.id_evento_protecao,
                    observacao_representativa.tipo_evento or "",
                )
                if chave_evento in self._eventos_m2_vistos:
                    resultado_seq = ResultadoSequencia.DUPLICADA
                else:
                    self._eventos_m2_vistos.add(chave_evento)
                    self._ordem_eventos_m2.append(chave_evento)
                    while len(self._ordem_eventos_m2) > 4096:
                        expirado = self._ordem_eventos_m2.popleft()
                        self._eventos_m2_vistos.discard(expirado)
                    # No evento M2 101/1, cada cópia tem numPct próprio; a
                    # identidade do evento, não o contador de datagramas, é
                    # usada para eliminar as cópias repetidas.
                    resultado_seq = ResultadoSequencia.NOVA
            else:
                resultado_seq = self._controle_sequencia.admitir(observacao_representativa)
            if not resultado_seq.admitida:
                return ResultadoPacote(
                    sequencia=resultado_seq,
                    observacoes_no_pacote=len(observacoes),
                    condicoes_enfileiradas=(),
                    filas_cheias=(),
                )

            enfileiradas: list[str] = []
            filas_cheias: list[str] = []
            for identificador, regra in self._regras.items():
                if any(regra.corresponde(observacao) for observacao in observacoes):
                    trabalhador = self._trabalhadores[identificador]
                    destino = enfileiradas if trabalhador.enfileirar(observacoes, recebido_ns) else filas_cheias
                    destino.append(identificador)

            for identificador, condicao in self._condicoes_compostas.items():
                if condicao.depende_de(observacoes):
                    trabalhador = self._trabalhadores[identificador]
                    destino = enfileiradas if trabalhador.enfileirar(observacoes, recebido_ns) else filas_cheias
                    destino.append(identificador)

            return ResultadoPacote(
                sequencia=resultado_seq,
                observacoes_no_pacote=len(observacoes),
                condicoes_enfileiradas=tuple(enfileiradas),
                filas_cheias=tuple(filas_cheias),
            )

    def aguardar_processamento(self, timeout_s: float | None = None) -> None:
        """Espera as filas ficarem ociosas; útil para testes e encerramento."""
        if timeout_s is not None and timeout_s < 0:
            raise ValueError("timeout_s não pode ser negativo")
        limite = None if timeout_s is None else monotonic() + timeout_s
        with self._lock:
            trabalhadores = tuple(self._trabalhadores.values())
        for trabalhador in trabalhadores:
            restante = None if limite is None else max(0.0, limite - monotonic())
            trabalhador.aguardar(restante)

    def snapshots(
        self, agora_ns: int | None = None
    ) -> dict[str, SnapshotCondicao | SnapshotRegraNumerica]:
        """Copia resultados e atualiza a validade das condições simples e compostas."""
        if agora_ns is None:
            agora_ns = monotonic_ns()
        if isinstance(agora_ns, bool) or not isinstance(agora_ns, int) or agora_ns < 0:
            raise ValueError("agora_ns precisa ser inteiro não negativo")
        with self._lock:
            regras = tuple(self._regras.items())
            compostas = tuple(self._condicoes_compostas.items())
            trabalhadores = dict(self._trabalhadores)
        resultados: dict[str, SnapshotCondicao | SnapshotRegraNumerica] = {}
        for identificador, regra in regras:
            total, por_ied, estados, vencidos, janela, janela_por_ied = regra.snapshot(agora_ns)
            resultados[identificador] = SnapshotRegraNumerica(
                identificador=identificador,
                nome=regra.nome,
                expressao=regra.expressao,
                total=total,
                janela=janela,
                por_ied=por_ied,
                por_ied_janela=janela_por_ied,
                estado_por_ied=estados,
                amostras_vencidas=vencidos,
                descartes_fila=trabalhadores[identificador].descartes,
            )
        for identificador, condicao in compostas:
            condicao.consultar(agora_ns)
            resultados[identificador] = condicao.snapshot()
        return resultados

    def cortar_janelas(
        self, agora_ns: int | None = None
    ) -> dict[str, SnapshotCondicao | SnapshotRegraNumerica]:
        """Captura cada condição e zera apenas os contadores da janela."""
        if agora_ns is None:
            agora_ns = monotonic_ns()
        if isinstance(agora_ns, bool) or not isinstance(agora_ns, int) or agora_ns < 0:
            raise ValueError("agora_ns precisa ser inteiro não negativo")
        with self._lock:
            regras = tuple(self._regras.items())
            compostas = tuple(self._condicoes_compostas.items())
            trabalhadores = dict(self._trabalhadores)
        resultados: dict[str, SnapshotCondicao | SnapshotRegraNumerica] = {}
        for identificador, regra in regras:
            total, por_ied, estados, vencidos, janela, janela_por_ied = regra.cortar_janela(agora_ns)
            resultados[identificador] = SnapshotRegraNumerica(
                identificador=identificador,
                nome=regra.nome,
                expressao=regra.expressao,
                total=total,
                janela=janela,
                por_ied=por_ied,
                por_ied_janela=janela_por_ied,
                estado_por_ied=estados,
                amostras_vencidas=vencidos,
                descartes_fila=trabalhadores[identificador].descartes,
            )
        for identificador, condicao in compostas:
            condicao.consultar(agora_ns)
            resultados[identificador] = condicao.cortar_janela()
        return resultados

    def restaurar_janelas(
        self, snapshots: dict[str, SnapshotCondicao | SnapshotRegraNumerica]
    ) -> None:
        """Reincorpora janelas capturadas caso a montagem/envio falhe."""
        if not isinstance(snapshots, dict):
            raise TypeError("snapshots precisa ser um dicionário")
        with self._lock:
            regras = self._regras.copy()
            compostas = self._condicoes_compostas.copy()
        for identificador, snapshot in snapshots.items():
            if identificador in regras and isinstance(snapshot, SnapshotRegraNumerica):
                regras[identificador].restaurar_janela(
                    snapshot.janela, snapshot.por_ied_janela
                )
            elif identificador in compostas and isinstance(snapshot, SnapshotCondicao):
                compostas[identificador].restaurar_janela(snapshot)
            else:
                raise ValueError(f"Snapshot incompatível com a condição {identificador}")

    def descartes_por_condicao(self) -> dict[str, int]:
        with self._lock:
            trabalhadores = tuple(self._trabalhadores.items())
        return {identificador: worker.descartes for identificador, worker in trabalhadores}

    def remover_condicao(self, identificador: str, timeout_s: float = 2.0) -> bool:
        """Remove uma regra e encerra sua thread após drenar o trabalho aceito."""
        if not isinstance(identificador, str) or not identificador.strip():
            raise ValueError("identificador precisa ser texto não vazio")
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s < 0:
            raise ValueError("timeout_s precisa ser um número não negativo")
        identificador = identificador.strip()
        with self._lock:
            self._garantir_ativo()
            trabalhador = self._trabalhadores.pop(identificador, None)
            if trabalhador is None:
                return False
            self._regras.pop(identificador, None)
            self._condicoes_compostas.pop(identificador, None)

        try:
            trabalhador.encerrar(float(timeout_s))
        except Exception as erro:
            raise RuntimeError(
                f"A condição {identificador} foi removida, mas sua thread não encerrou normalmente"
            ) from erro
        return True

    def erros_por_condicao(self) -> dict[str, str]:
        """Expõe falhas das threads para a interface e os diagnósticos."""
        with self._lock:
            trabalhadores = tuple(self._trabalhadores.items())
        return {
            identificador: erro
            for identificador, worker in trabalhadores
            if (erro := worker.erro) is not None
        }

    def encerrar(self, timeout_s: float = 2.0) -> None:
        """Para todas as filas, aguardando cada worker drenar os lotes aceitos."""
        if timeout_s < 0:
            raise ValueError("timeout_s não pode ser negativo")
        limite = monotonic() + timeout_s
        with self._lock:
            self._encerrado = True
            trabalhadores = tuple(self._trabalhadores.values())
        falhas: list[Exception] = []
        for trabalhador in trabalhadores:
            restante = max(0.0, limite - monotonic())
            try:
                trabalhador.encerrar(restante)
            except Exception as erro:
                falhas.append(erro)
        if falhas:
            raise RuntimeError("Não foi possível encerrar todas as condições") from falhas[0]

    def __enter__(self) -> ProcessadorM4:
        return self

    def __exit__(self, *_: object) -> None:
        self.encerrar()

    def _garantir_ativo(self) -> None:
        if self._encerrado:
            raise RuntimeError("O ProcessadorM4 já foi encerrado")
