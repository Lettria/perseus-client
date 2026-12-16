"""
Data models for the Perseus client, designed for high-fidelity graph representation.
"""

from pydantic import BaseModel, Field, PrivateAttr
from datetime import datetime
from enum import Enum
import logging
import os
from typing import Optional, List, Dict, Any, Literal, TYPE_CHECKING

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
    ONTOLOGY_ENRICHMENT = "ot-enrichment"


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
