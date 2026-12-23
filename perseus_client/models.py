"""
Data models for the Perseus client, designed for high-fidelity graph representation.
"""

from pydantic import BaseModel, ConfigDict, Field, PrivateAttr
from pydantic.alias_generators import to_camel
from datetime import datetime
from enum import Enum
import logging
import os
from typing import Optional, List, Dict, Any, Literal, Annotated, TYPE_CHECKING

logger = logging.getLogger(__name__)

# Use TYPE_CHECKING to avoid circular dependencies during runtime
if TYPE_CHECKING:
    from rdflib import Graph
    from .services.ttl_service import TTLService
    from .services.cql_service import CQLService
    from .services.neo4j_service import Neo4jService
    from .services.falkordb_service import FalkorDBService
    from .services.spgl_service import SPGLService
    from .services.spanner_graph_service import SpannerGraphService
    from .services.graph_service import GraphService
    from .services.interlink_service import InterlinkService
    from .services.rdflib_service import RDFLibService


class LiteralValue(BaseModel):
    """Represents a literal value with an optional datatype URI."""

    value: Any
    datatype: Optional[str] = None


# Which entities `interlink` may merge: those of all the graphs together, or only
# duplicates inside each graph.
MergeScope = Literal["all", "within_graph"]


class Entity(BaseModel):
    """Represents an entity with full URI and type information."""

    uri: str
    types: List[str] = Field(default_factory=list)
    # Key is the full predicate URI, value is the LiteralValue object
    properties: Dict[str, LiteralValue] = Field(default_factory=dict)


class Relation(BaseModel):
    """Represents a relation between two entities, including properties on the relation itself."""

    source_uri: str
    target_uri: str
    predicate: str  # The full URI of the relation type
    properties: Dict[str, LiteralValue] = Field(default_factory=dict)


class Document(BaseModel):
    """Represents a document from which the graph was extracted."""

    id: str
    content: str
    metadata: dict = {}


class KnowledgeGraph(BaseModel):
    """
    Represents a knowledge graph with high-fidelity RDF data.
    This class acts as a data container and provides convenient methods to export
    or save the graph, which are powered by the injected service classes.
    """

    entities: List[Entity] = Field(default_factory=list)
    relations: List[Relation] = Field(default_factory=list)
    documents: List[Document] = Field(default_factory=list)
    namespaces: Dict[str, str] = Field(default_factory=dict)

    ttl_content: Optional[str] = None
    cql_content: Optional[str] = None

    _ttl_service: Optional["TTLService"] = PrivateAttr(default=None)
    _cql_service: Optional["CQLService"] = PrivateAttr(default=None)
    _neo4j_service: Optional["Neo4jService"] = PrivateAttr(default=None)
    _falkordb_service: Optional["FalkorDBService"] = PrivateAttr(default=None)
    _spgl_service: Optional["SPGLService"] = PrivateAttr(default=None)
    _spanner_graph_service: Optional["SpannerGraphService"] = PrivateAttr(
        default=None
    )
    _graph_service: Optional["GraphService"] = PrivateAttr(default=None)
    _interlink_service: Optional["InterlinkService"] = PrivateAttr(default=None)
    _rdflib_service: Optional["RDFLibService"] = PrivateAttr(default=None)

    def __init__(
        self,
        ttl_service: Optional["TTLService"] = None,
        cql_service: Optional["CQLService"] = None,
        neo4j_service: Optional["Neo4jService"] = None,
        falkordb_service: Optional["FalkorDBService"] = None,
        spgl_service: Optional["SPGLService"] = None,
        spanner_graph_service: Optional["SpannerGraphService"] = None,
        graph_service: Optional["GraphService"] = None,
        interlink_service: Optional["InterlinkService"] = None,
        rdflib_service: Optional["RDFLibService"] = None,
        **data,
    ):
        super().__init__(**data)
        self._ttl_service = ttl_service
        self._cql_service = cql_service
        self._neo4j_service = neo4j_service
        self._falkordb_service = falkordb_service
        self._spgl_service = spgl_service
        self._spanner_graph_service = spanner_graph_service
        self._graph_service = graph_service
        self._interlink_service = interlink_service
        self._rdflib_service = rdflib_service
        logger.debug(
            f"KnowledgeGraph initialized with services: "
            f"ttl={bool(ttl_service)}, cql={bool(cql_service)}, "
            f"neo4j={bool(neo4j_service)}, falkordb={bool(falkordb_service)}, "
            f"spgl={bool(spgl_service)}, spanner_graph={bool(spanner_graph_service)}, "
            f"graph={bool(graph_service)}, interlink={bool(interlink_service)}, "
            f"rdflib={bool(rdflib_service)}"
        )

    def save_ttl(self, file_path: str):
        if not self._ttl_service:
            raise RuntimeError(
                "TTLService not available on this KnowledgeGraph instance."
            )
        self._ttl_service.save_ttl(self, file_path)

    def to_ttl(self) -> str:
        if not self._ttl_service:
            raise RuntimeError(
                "TTLService not available on this KnowledgeGraph instance."
            )
        return self._ttl_service.to_ttl(self)

    def save_cql(self, file_path: str, strip_prefixes: bool = True):
        if not self._cql_service:
            raise RuntimeError(
                "CQLService not available on this KnowledgeGraph instance."
            )
        self._cql_service.save_cql(self, file_path, strip_prefixes)

    def to_cql(self, strip_prefixes: bool = True) -> str:
        if not self._cql_service:
            raise RuntimeError(
                "CQLService not available on this KnowledgeGraph instance."
            )
        return self._cql_service.to_cql(self, strip_prefixes)

    def save_spgl(self, file_path: str, strip_prefixes: bool = True):
        if not self._spgl_service:
            raise RuntimeError(
                "SPGLService not available on this KnowledgeGraph instance."
            )
        self._spgl_service.save_spgl(self, file_path, strip_prefixes)

    def to_spgl(self, strip_prefixes: bool = True) -> str:
        if not self._spgl_service:
            raise RuntimeError(
                "SPGLService not available on this KnowledgeGraph instance."
            )
        return self._spgl_service.to_spgl(self, strip_prefixes)

    def to_cypher_statements(self) -> List[str]:
        """
        Parses the CQL content and returns a list of individual Cypher statements.
        """
        if not self.cql_content:
            return []

        from .services.cql_service import split_cypher_statements
        return split_cypher_statements(self.cql_content)

    def to_rdflib(self) -> "Graph":
        if not self._rdflib_service:
            raise RuntimeError(
                "RDFLibService not available on this KnowledgeGraph instance."
            )
        return self._rdflib_service.to_rdflib(self)

    def save_to_neo4j(self, strip_prefixes: bool = True):
        if not self._neo4j_service:
            raise RuntimeError(
                "Neo4jService not available on this KnowledgeGraph instance."
            )
        self._neo4j_service.save_to_neo4j(self, strip_prefixes)

    async def save_to_neo4j_async(self, strip_prefixes: bool = True):
        if not self._neo4j_service:
            raise RuntimeError(
                "Neo4jService not available on this KnowledgeGraph instance."
            )
        await self._neo4j_service.save_to_neo4j_async(self, strip_prefixes)

    def save_to_falkordb(self, strip_prefixes: bool = True):
        if not self._falkordb_service:
            raise RuntimeError(
                "FalkorDBService not available on this KnowledgeGraph instance."
            )
        self._falkordb_service.save_to_falkordb(self, strip_prefixes)

    async def save_to_falkordb_async(self, strip_prefixes: bool = True):
        if not self._falkordb_service:
            raise RuntimeError(
                "FalkorDBService not available on this KnowledgeGraph instance."
            )
        await self._falkordb_service.save_to_falkordb_async(self, strip_prefixes)

    def save_to_spanner_graph(self, strip_prefixes: bool = True):
        if not self._spanner_graph_service:
            raise RuntimeError(
                "SpannerGraphService not available on this KnowledgeGraph instance."
            )
        self._spanner_graph_service.save_to_spanner_graph(self, strip_prefixes)

    async def save_to_spanner_graph_async(self, strip_prefixes: bool = True):
        if not self._spanner_graph_service:
            raise RuntimeError(
                "SpannerGraphService not available on this KnowledgeGraph instance."
            )
        await self._spanner_graph_service.save_to_spanner_graph_async(
            self, strip_prefixes
        )

    @staticmethod
    def interlink(
        kbs: List["KnowledgeGraph"],
        interlinking_key_uris: List[str] = [
            "http://www.w3.org/2000/01/rdf-schema#label"
        ],
        immutable_properties: Optional[List[str]] = None,
        merge_properties_on_conflict: bool = False,
        merge_scope: MergeScope = "all",
    ) -> "KnowledgeGraph":
        if not kbs:
            return KnowledgeGraph()

        first_kg = kbs[0]
        if not first_kg._interlink_service:
            raise RuntimeError(
                "InterlinkService not available on the provided KnowledgeGraph instances."
            )

        # Call the graph service's interlink method
        merged_kg = first_kg._interlink_service.interlink(
            kbs,
            interlinking_key_uris,
            immutable_properties,
            merge_properties_on_conflict,
            merge_scope=merge_scope,
        )

        # Inject services into the newly created graph
        merged_kg._ttl_service = first_kg._ttl_service
        merged_kg._cql_service = first_kg._cql_service
        merged_kg._neo4j_service = first_kg._neo4j_service
        merged_kg._falkordb_service = first_kg._falkordb_service
        merged_kg._spgl_service = first_kg._spgl_service
        merged_kg._spanner_graph_service = first_kg._spanner_graph_service
        merged_kg._graph_service = first_kg._graph_service
        merged_kg._interlink_service = first_kg._interlink_service
        merged_kg.ttl_content = merged_kg.to_ttl()
        merged_kg.cql_content = merged_kg.to_cql()

        return merged_kg

    def to_json(self) -> dict:
        """Converts the knowledge graph to a JSON serializable dictionary."""
        return self.model_dump(
            exclude={
                "_ttl_service",
                "_cql_service",
                "_neo4j_service",
                "_falkordb_service",
                "_spgl_service",
                "_spanner_graph_service",
                "_graph_service",
                "_interlink_service",
            }
        )

class InterlinkResult(BaseModel):
    """A merged graph, and where its entities and relations come from."""

    graph: KnowledgeGraph
    # redirects[i]: for input graph i, each entity's URI -> its URI in `graph`
    # (the same one when the entity was not merged into another).
    redirects: List[Dict[str, str]] = Field(default_factory=list)
    # relation_graphs[j]: the input graphs (their indexes) that state graph.relations[j].
    relation_graphs: List[List[int]] = Field(default_factory=list)


class FileStatus(str, Enum):
    """Enumeration for file statuses."""

    PENDING = "pending"
    UPLOADED = "uploaded"
    FAILED = "failed"


class File(BaseModel):
    """Represents a file object returned by the API."""

    id: str
    name: str
    status: FileStatus
    created_at: datetime


class OntologyStatus(str, Enum):
    """Enumeration for file statuses."""

    PENDING = "pending"
    UPLOADED = "uploaded"
    FAILED = "failed"


class Ontology(BaseModel):
    """Represents a file object returned by the API."""

    id: str
    name: str
    status: OntologyStatus
    created_at: datetime
    generation_job_id: Optional[str] = None


class GeneratedOntology(BaseModel):
    """An ontology generated by Perseus from a set of documents."""

    id: str
    name: str
    job_id: str
    ttl_content: str

    def to_ttl(self) -> str:
        return self.ttl_content

    def save_ttl(self, file_path: str) -> None:
        output_dir = os.path.dirname(file_path)
        if output_dir:
            os.makedirs(output_dir, exist_ok=True)
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(self.ttl_content)


class JobType(str, Enum):
    """Enumeration for the job types the client submits."""

    GRAPH_BUILDING = "t2g"
    ONTOLOGY_GENERATION = "ot"


class JobStatus(str, Enum):
    """Enumeration for job statuses."""

    PENDING = "PENDING"
    RUNNABLE = "RUNNABLE"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    FAILED = "FAILED"
    SUCCEEDED = "SUCCEEDED"


class Job(BaseModel):
    """Represents a job object returned by the API."""

    id: str
    status: JobStatus
    stopped: bool = False


class OntologyGenerationJob(BaseModel):
    """An ontology generation job and the ontology it will produce."""

    job: Job
    ontology_id: str


_BRAIN_MODEL_CONFIG = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class BrainSize(str, Enum):
    """Enumeration for brain sizes."""

    XS = "XS"
    S = "S"
    M = "M"
    L = "L"
    XL = "XL"


class BrainStatus(str, Enum):
    """Enumeration for brain statuses."""

    CREATING = "CREATING"
    READY = "READY"
    UPDATING = "UPDATING"
    REBUILDING = "REBUILDING"
    DELETING = "DELETING"
    FAILED = "FAILED"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"
    STARTING = "STARTING"


class BrainJobStatus(str, Enum):
    """Enumeration for brain job statuses."""

    PENDING = "PENDING"
    INDEXING = "INDEXING"
    INDEXED = "INDEXED"
    REMOVING = "REMOVING"
    FAILED = "FAILED"


class BrainProfileEntity(BaseModel):
    """An entity mentioned in a brain profile topic."""

    model_config = _BRAIN_MODEL_CONFIG

    type: str
    name: str


class BrainProfileTopic(BaseModel):
    """A topic extracted in a brain profile."""

    model_config = _BRAIN_MODEL_CONFIG

    size: int
    entities: List[BrainProfileEntity]
    summary: Optional[str] = None


class BrainProfile(BaseModel):
    """Profile generated from the documents of a brain."""

    model_config = _BRAIN_MODEL_CONFIG

    sync_id: Optional[str] = None
    generated_at: datetime
    documents: List[Any]
    document_count: int
    topics: List[BrainProfileTopic]
    overview: Optional[str] = None


class Brain(BaseModel):
    """Represents a brain object returned by the API."""

    model_config = _BRAIN_MODEL_CONFIG

    id: str
    name: str
    size: BrainSize
    status: BrainStatus
    status_message: Optional[str] = None
    description: Optional[str] = None
    instructions: Optional[str] = None
    profile: Optional[BrainProfile] = None
    retrieval_config: Optional[Dict[str, Any]] = None
    workspace_id: str
    template_version: str
    data_engine_version: Optional[str] = None
    embedding_model: str
    embedding_dimensions: int
    created_at: datetime
    updated_at: datetime


class BrainSummary(Brain):
    """A brain as listed by find, with job counts and update information."""

    job_counts: Dict[str, int]
    followed_project_ids: List[str]
    update_available: Optional[str] = None


class BrainJobStatusEntry(BaseModel):
    """Status of a job attached to a brain."""

    model_config = _BRAIN_MODEL_CONFIG

    job_id: str
    status: BrainJobStatus
    status_message: Optional[str] = None


class BrainStatusResponse(BaseModel):
    """Brain with its stack status and attached job statuses."""

    model_config = _BRAIN_MODEL_CONFIG

    brain: Brain
    stack_status: Optional[str] = None
    jobs: List[BrainJobStatusEntry]


class BrainJobSource(str, Enum):
    """How a job was attached to a brain."""

    USER = "USER"
    PROJECT = "PROJECT"


class BrainJob(BaseModel):
    """A job attached to a brain."""

    model_config = _BRAIN_MODEL_CONFIG

    id: str
    brain_id: str
    job_id: str
    status: BrainJobStatus
    status_message: Optional[str] = None
    source: BrainJobSource
    created_at: datetime
    updated_at: datetime


class BrainJobsResponse(BaseModel):
    """Jobs attached to a brain, in attach order, and the followed projects."""

    model_config = _BRAIN_MODEL_CONFIG

    brain_jobs: List[BrainJob]
    followed_project_ids: List[str]
    batch_job_id: Optional[str] = None


class BrainFindResult(BaseModel):
    """Result of a brain search."""

    model_config = _BRAIN_MODEL_CONFIG

    brains: List[BrainSummary]
    count: int
    can_use_brains: bool


class BrainMetricsRange(str, Enum):
    """Time range for brain metrics."""

    HOUR = "1h"
    SIX_HOURS = "6h"
    DAY = "24h"
    WEEK = "7d"


class BrainContainer(str, Enum):
    """Container of a brain stack."""

    NEO4J = "neo4j"
    QDRANT = "qdrant"
    RETRIEVAL = "retrieval"


class BrainUpgradeOutcome(str, Enum):
    """Outcome of a brain upgrade request."""

    STARTED = "started"
    REBUILDING = "rebuilding"
    UNCHANGED = "unchanged"


class BrainUpgradeResponse(BaseModel):
    """Response of a brain upgrade request."""

    model_config = _BRAIN_MODEL_CONFIG

    outcome: BrainUpgradeOutcome


class BrainMetricPoint(BaseModel):
    """A metric sample. time is a ms epoch."""

    model_config = _BRAIN_MODEL_CONFIG

    time: int
    value: float


class BrainContainerSeries(BaseModel):
    """Metric series of a container. CPU in units (1024 = 1 vCPU), memory in MiB.
    running_tasks holds one point (1 up, 0 down) and may be empty."""

    model_config = _BRAIN_MODEL_CONFIG

    cpu_used: List[BrainMetricPoint]
    cpu_reserved: List[BrainMetricPoint]
    memory_used: List[BrainMetricPoint]
    memory_reserved: List[BrainMetricPoint]
    running_tasks: List[BrainMetricPoint]


class BrainContainerMetrics(BaseModel):
    """Metrics of one container of a brain."""

    model_config = _BRAIN_MODEL_CONFIG

    container: BrainContainer
    series: BrainContainerSeries


class BrainMetrics(BaseModel):
    """Usage metrics of a brain. from_ and to are ms epochs."""

    model_config = _BRAIN_MODEL_CONFIG

    range: BrainMetricsRange
    period_seconds: int
    from_: int = Field(alias="from")
    to: int
    containers: List[BrainContainerMetrics]


class Nl2CypherConfig(BaseModel):
    """NL-to-Cypher settings. None = server default. snake_case on the wire."""

    top_k_schema: Optional[int] = Field(None, ge=1, le=1000, description="Default 10.")
    max_queries: Optional[int] = Field(None, ge=1, le=5, description="Default 3.")
    result_limit: Optional[int] = Field(None, ge=1, le=200, description="Default 50.")


class RetrievalConfig(BaseModel):
    """Retrieval settings of a brain. None = server default. snake_case on the wire.
    Bounds are checked client-side (pydantic.ValidationError)."""

    use_communities: Optional[bool] = None
    use_nodes: Optional[bool] = None
    max_communities: Optional[int] = Field(None, ge=1, le=20, description="Default 3.")
    max_seed_nodes: Optional[int] = Field(None, ge=1, le=100, description="Default 10.")
    max_hops: Optional[int] = Field(None, ge=0, le=3, description="Default 1.")
    community_score_threshold: Optional[float] = Field(
        None, ge=0, le=1, description="Default 0.4."
    )
    node_score_threshold: Optional[float] = Field(
        None, ge=0, le=1, description="Default 0.4."
    )
    community_score_drop_off_pct: Optional[float] = Field(
        None, ge=0, le=1, description="Default 0.07."
    )
    node_score_drop_off_pct: Optional[float] = Field(
        None, ge=0, le=1, description="Default 0.2."
    )
    community_expansion_limit: Optional[int] = Field(
        None, ge=1, le=200, description="Default 25."
    )
    allowed_rel_types: Optional[List[Annotated[str, Field(max_length=100)]]] = Field(
        None, max_length=100
    )
    denied_rel_types: Optional[List[Annotated[str, Field(max_length=100)]]] = Field(
        None, max_length=100
    )
    include_scores: Optional[bool] = Field(None, description="Default False.")
    use_nl2cypher: Optional[bool] = Field(None, description="Default True.")
    nl2cypher_mode: Optional[Literal["seed_nodes", "freeform"]] = Field(
        None, description='Default "seed_nodes".'
    )
    nl2cypher_config: Optional[Nl2CypherConfig] = None
    target_types: Optional[List[Annotated[str, Field(max_length=200)]]] = Field(
        None, max_length=20
    )
    max_targets: Optional[int] = Field(None, ge=1, le=50, description="Default 10.")
    target_max_hops: Optional[int] = Field(None, ge=0, le=5, description="Default 3.")
    target_min_seed_score: Optional[float] = Field(
        None, ge=0, le=1, description="Default 0."
    )
    target_distance_decay: Optional[float] = Field(
        None, ge=0.05, le=1, description="Default 0.5."
    )
    target_penalize_shared: Optional[bool] = Field(None, description="Default True.")


class RetrievalConfigResponse(BaseModel):
    """Saved retrieval config of a brain (only overridden fields set) and the server defaults."""

    model_config = _BRAIN_MODEL_CONFIG

    saved: RetrievalConfig
    defaults: RetrievalConfig


_RETRIEVAL_EXTRA_CONFIG = ConfigDict(populate_by_name=True, extra="allow")


class SearchNode(BaseModel):
    """Graph node returned by search. Unknown node properties are kept (extra="allow")."""

    model_config = _RETRIEVAL_EXTRA_CONFIG

    element_id: Optional[str] = None
    uuid: Optional[str] = None
    label: Optional[str] = None
    labels: List[str] = []
    community_id: Optional[Any] = None
    source_files: Optional[List[Any]] = Field(None, alias="sourceFiles")


class SearchRelationship(BaseModel):
    """Graph relationship returned by search."""

    model_config = _RETRIEVAL_EXTRA_CONFIG

    element_id: Optional[str] = None
    start_node_element_id: Optional[str] = None
    end_node_element_id: Optional[str] = None
    type: Optional[str] = None
    source_files: Optional[List[Any]] = Field(None, alias="sourceFiles")


class SearchTarget(BaseModel):
    """Target node ranked by search (shape loosely typed)."""

    model_config = _RETRIEVAL_EXTRA_CONFIG

    node: Optional[Dict[str, Any]] = None
    relevance: Optional[float] = None
    matches: List[Dict[str, Any]] = []


class SearchResult(BaseModel):
    """Result of BrainService.search."""

    nodes: List[SearchNode] = []
    relationships: List[SearchRelationship] = []
    generated_cypher: List[Any] = []
    cypher_results: List[Any] = []
    targets: List[SearchTarget] = []


class AskResult(BaseModel):
    """Result of BrainService.ask: generated Cypher queries and one result list per query."""

    cypher: List[str] = []
    results: List[List[Dict[str, Any]]] = []


class CypherGraph(BaseModel):
    nodes: List[Dict[str, Any]] = []
    relationships: List[Dict[str, Any]] = []


class CypherResult(BaseModel):
    """Result of BrainService.cypher."""

    columns: List[str] = []
    rows: List[Dict[str, Any]] = []
    truncated: bool = False
    graph: CypherGraph = Field(default_factory=CypherGraph)


class SearchStep(BaseModel):
    """Progress event of BrainService.search_stream. key is a free string (step names are not fixed)."""

    key: str
    title: str = ""
    output: str = ""
    sub_events: List[Dict[str, Any]] = []
    data: Optional[Dict[str, Any]] = None


class SearchDone(BaseModel):
    """Last event of BrainService.search_stream: the full search result."""

    result: SearchResult
    output: str = ""


class MergeSettings(BaseModel):
    """Entity merge settings of a brain graph. None = not set. camelCase on the wire.
    Bounds are checked client-side (pydantic.ValidationError)."""

    model_config = _BRAIN_MODEL_CONFIG

    enabled: Optional[bool] = Field(None, description="Default True.")
    scope: Optional[Literal["all", "within_graph"]] = Field(
        None, description='Default "all".'
    )
    key_properties: Optional[
        List[Annotated[str, Field(min_length=1, max_length=500)]]
    ] = Field(
        None,
        min_length=1,
        max_length=20,
        description='Default ["http://www.w3.org/2000/01/rdf-schema#label"].',
    )
    immutable_properties: Optional[
        List[Annotated[str, Field(min_length=1, max_length=500)]]
    ] = Field(
        None, max_length=20, description='Default ["name", "hasName", "hasFullName"].'
    )
    merge_properties_on_conflict: Optional[bool] = Field(
        None, description="Default False."
    )
    merge_different_types: Optional[bool] = Field(None, description="Default False.")


class GraphSettings(BaseModel):
    """Graph settings of a brain. None = not set. camelCase on the wire.
    Bounds are checked client-side (pydantic.ValidationError)."""

    model_config = _BRAIN_MODEL_CONFIG

    merge: Optional[MergeSettings] = None
    source_job_ids: Optional[bool] = Field(None, description="Default False.")
    source_files: Optional[bool] = Field(None, description="Default True.")


class GraphSettingsResponse(BaseModel):
    """Graph settings of a brain (every setting with its value), the server defaults, and
    whether the brain is (or will be) rebuilt with them."""

    model_config = _BRAIN_MODEL_CONFIG

    settings: GraphSettings
    defaults: GraphSettings
    rebuilding: bool
