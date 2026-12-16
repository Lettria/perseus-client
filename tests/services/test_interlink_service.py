import pytest
from perseus_client.services.interlink_service import InterlinkService
from perseus_client.models import KnowledgeGraph, Entity, Relation, LiteralValue

@pytest.fixture
def interlink_service():
    return InterlinkService()

@pytest.fixture
def sample_kbs():
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe"), "ex:age": LiteralValue(value=30)},
            ),
            Entity(
                uri="ex:City1",
                types=["ex:City"],
                properties={"rdfs:label": LiteralValue(value="New York")},
            ),
        ],
        relations=[
            Relation(
                source_uri="ex:Person1",
                target_uri="ex:City1",
                predicate="ex:livesIn",
            )
        ],
        namespaces={"ex": "http://example.org/", "foaf": "http://xmlns.com/foaf/0.1/", "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe"), "ex:major": LiteralValue(value="Computer Science")},
            )
        ],
        relations=[
             Relation(
                source_uri="ex:Person2",
                target_uri="ex:City1",
                predicate="ex:bornIn",
            )
        ],
        namespaces={"ex": "http://example.org/", "foaf": "http://xmlns.com/foaf/0.1/", "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
    )
    return [kg1, kg2]

def test_interlink_simple_merge(interlink_service, sample_kbs):
    merged_kg = interlink_service.interlink(sample_kbs, interlinking_key_uris=["rdfs:label"])
    assert len(merged_kg.entities) == 2  # John Doe and New York
    assert len(merged_kg.relations) == 2
    
    # Assert properties of the merged John Doe entity
    john_doe_entity = next(e for e in merged_kg.entities if e.properties.get("rdfs:label") and e.properties["rdfs:label"].value == "John Doe")
    assert john_doe_entity.uri == "ex:Person1"  # Expecting ex:Person1 to be the canonical URI
    assert "ex:age" in john_doe_entity.properties
    assert john_doe_entity.properties["ex:age"].value == 30
    assert "ex:major" in john_doe_entity.properties
    assert john_doe_entity.properties["ex:major"].value == "Computer Science"
    assert "foaf:Person" in john_doe_entity.types
    
    # Assert relation source URI is updated to the merged entity's URI
    lives_in_relation = next(r for r in merged_kg.relations if r.predicate == "ex:livesIn")
    assert lives_in_relation.source_uri == "ex:Person1"
    
    born_in_relation = next(r for r in merged_kg.relations if r.predicate == "ex:bornIn")
    assert born_in_relation.source_uri == "ex:Person1" # Should also be redirected to ex:Person1

def test_interlink_empty_list(interlink_service):
    merged_kg = interlink_service.interlink([])
    assert len(merged_kg.entities) == 0
    assert len(merged_kg.relations) == 0

def test_interlink_merge_properties_on_conflict(interlink_service):
    kg1 = KnowledgeGraph(entities=[Entity(uri="ex:1", properties={"ex:prop": LiteralValue(value="A")})])
    kg2 = KnowledgeGraph(entities=[Entity(uri="ex:2", properties={"ex:prop": LiteralValue(value="B"), "rdfs:label": LiteralValue(value="Same")})])
    kg3 = KnowledgeGraph(entities=[Entity(uri="ex:3", properties={"ex:prop": LiteralValue(value="C"), "rdfs:label": LiteralValue(value="Same")})])
    
    merged_kg = interlink_service.interlink([kg1, kg2, kg3], interlinking_key_uris=["rdfs:label"], merge_properties_on_conflict=True)
    assert len(merged_kg.entities) == 2
    merged_entity = next(e for e in merged_kg.entities if "rdfs:label" in e.properties)
    assert sorted(merged_entity.properties["ex:prop"].value) == ["B", "C"]

def test_interlink_immutable_property_conflict(interlink_service):
    kg1 = KnowledgeGraph(entities=[Entity(uri="ex:1", properties={"rdfs:label": LiteralValue(value="Same"), "ex:name": LiteralValue(value="John")})])
    kg2 = KnowledgeGraph(entities=[Entity(uri="ex:2", properties={"rdfs:label": LiteralValue(value="Same"), "ex:name": LiteralValue(value="Jon")})])
    
    merged_kg = interlink_service.interlink([kg1, kg2], immutable_properties=["ex:name"])
    assert len(merged_kg.entities) == 2

def test_interlink_property_merge_single_to_list(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:1",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:attribute": LiteralValue(value="valueA"),
                },
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:2",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:attribute": LiteralValue(value="valueB"),
                },
            )
        ]
    )

    merged_kg = interlink_service.interlink(
        [kg1, kg2],
        interlinking_key_uris=["rdfs:label"],
        merge_properties_on_conflict=True,
    )
    assert len(merged_kg.entities) == 1
    merged_entity = merged_kg.entities[0]
    assert merged_entity.properties["ex:attribute"].value == ["valueA", "valueB"]

def test_interlink_property_merge_list_deduplication(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:1",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:tags": LiteralValue(value=["tagA", "tagB"]),
                },
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:2",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:tags": LiteralValue(value=["tagB", "tagC"]),
                },
            )
        ]
    )

    merged_kg = interlink_service.interlink(
        [kg1, kg2],
        interlinking_key_uris=["rdfs:label"],
        merge_properties_on_conflict=True,
    )
    assert len(merged_kg.entities) == 1
    merged_entity = merged_kg.entities[0]
    assert sorted(merged_entity.properties["ex:tags"].value) == ["tagA", "tagB", "tagC"]

def test_interlink_property_no_overwrite(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:1",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:attribute1": LiteralValue(value="valueA"),
                    "ex:attribute2": LiteralValue(value="valueB"),
                },
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:2",
                properties={
                    "rdfs:label": LiteralValue(value="Person"),
                    "ex:attribute1": LiteralValue(value="newValue"), # This should NOT overwrite
                    "ex:attribute3": LiteralValue(value="valueC"),
                },
            )
        ]
    )

    merged_kg = interlink_service.interlink(
        [kg1, kg2],
        interlinking_key_uris=["rdfs:label"],
        merge_properties_on_conflict=False,
    )
    assert len(merged_kg.entities) == 1
    merged_entity = merged_kg.entities[0]
    assert merged_entity.properties["ex:attribute1"].value == "valueA"  # Should remain original
    assert merged_entity.properties["ex:attribute2"].value == "valueB"
    assert merged_entity.properties["ex:attribute3"].value == "valueC" # New property should be added

def test_interlink_resolve_property_name_various_formats(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:1",
                properties={
                    "rdfs:label": LiteralValue(value="Test Entity"),
                    "http://example.org/fullName": LiteralValue(value="Full Name"),
                    "ex:shortName": LiteralValue(value="Short Name"),
                    "http://example.org/#hashName": LiteralValue(value="Hash Name"),
                    "ex:uriSlashName/": LiteralValue(value="Slash Name"),
                },
            )
        ],
        namespaces={"ex": "http://example.org/", "rdfs": "http://www.w3.org/2000/01/rdf-schema#"},
    )

    # Test with full URI
    merged_kg_1 = interlink_service.interlink(
        [kg1, KnowledgeGraph()],
        immutable_properties=["http://example.org/fullName"],
    )
    assert len(merged_kg_1.entities) == 1  # Should merge, no conflict

    # Test with prefixed name
    merged_kg_2 = interlink_service.interlink(
        [kg1, KnowledgeGraph()],
        immutable_properties=["ex:shortName"],
    )
    assert len(merged_kg_2.entities) == 1  # Should merge, no conflict

    # Test with short name (hash)
    merged_kg_3 = interlink_service.interlink(
        [kg1, KnowledgeGraph()],
        immutable_properties=["hashName"],
    )
    assert len(merged_kg_3.entities) == 1  # Should merge, no conflict

    # Test with short name (slash)
    merged_kg_4 = interlink_service.interlink(
        [kg1, KnowledgeGraph()],
        immutable_properties=["uriSlashName"],
    )
    assert len(merged_kg_4.entities) == 1  # Should merge, no conflict

    # Test with a non-existent property (should not resolve)
    merged_kg_5 = interlink_service.interlink(
        [kg1, KnowledgeGraph()],
        immutable_properties=["nonExistentProperty"],
    )
    assert len(merged_kg_5.entities) == 1  # Should merge, no conflict

def test_interlink_no_merge_different_types_default(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=["ex:Agent"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    merged_kg = interlink_service.interlink([kg1, kg2])
    assert len(merged_kg.entities) == 2

def test_interlink_merge_different_types_explicitly(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=["ex:Agent"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    merged_kg = interlink_service.interlink([kg1, kg2], interlinking_key_uris=["rdfs:label"], merge_different_entity_types=True)
    assert len(merged_kg.entities) == 1
    merged_entity = merged_kg.entities[0]
    assert "foaf:Person" in merged_entity.types
    assert "ex:Agent" in merged_entity.types
def test_interlink_merge_same_types(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    merged_kg = interlink_service.interlink([kg1, kg2], interlinking_key_uris=["rdfs:label"])
    assert len(merged_kg.entities) == 1

def test_interlink_no_merge_one_entity_has_no_type(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=["foaf:Person"],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=[],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    merged_kg = interlink_service.interlink([kg1, kg2])
    assert len(merged_kg.entities) == 2

def test_interlink_merge_both_entities_have_no_types(interlink_service):
    kg1 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person1",
                types=[],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    kg2 = KnowledgeGraph(
        entities=[
            Entity(
                uri="ex:Person2",
                types=[],
                properties={"rdfs:label": LiteralValue(value="John Doe")},
            )
        ]
    )
    merged_kg = interlink_service.interlink([kg1, kg2], interlinking_key_uris=["rdfs:label"])
    assert len(merged_kg.entities) == 1


def test_interlink_does_not_mutate_input_graphs(interlink_service):
    """Test that interlink() does not mutate the input KnowledgeGraph objects.

    Reproduces the issue from #14 where interlink() modified the input graphs
    when merge_properties_on_conflict=True.
    """
    def person(uri, job):
        entity = Entity(uri=uri, types=["http://example.org#Person"])
        entity.properties = {
            "http://www.w3.org/2000/01/rdf-schema#label": LiteralValue(value="Alice"),
            "http://example.org#jobTitle": LiteralValue(value=job),
        }
        return entity

    kg_a = KnowledgeGraph(entities=[person("http://example.org#alice-1", "Engineer")])
    kg_b = KnowledgeGraph(entities=[person("http://example.org#alice-2", "Manager")])

    # Store original value
    original_job_a = kg_a.entities[0].properties["http://example.org#jobTitle"].value

    # Call interlink with merge_properties_on_conflict=True
    merged_graph = interlink_service.interlink(
        kbs=[kg_a, kg_b],
        merge_properties_on_conflict=True
    )

    # Check that kg_a was NOT mutated
    assert kg_a.entities[0].properties["http://example.org#jobTitle"].value == original_job_a
    assert kg_a.entities[0].properties["http://example.org#jobTitle"].value == "Engineer"

    # Check that kg_b was NOT mutated
    assert kg_b.entities[0].properties["http://example.org#jobTitle"].value == "Manager"

    # Check that the merged graph has the combined values
    assert len(merged_graph.entities) == 1
    merged_job_value = merged_graph.entities[0].properties["http://example.org#jobTitle"].value
    assert isinstance(merged_job_value, list)
    assert "Engineer" in merged_job_value
    assert "Manager" in merged_job_value


def test_interlink_does_not_mutate_on_type_mismatch(interlink_service):
    """Test that interlink() does not mutate input graphs when types don't match."""
    kg_a = KnowledgeGraph(
        entities=[
            Entity(
                uri="http://example.org#entity-1",
                types=["http://example.org#Person"],
                properties={"http://www.w3.org/2000/01/rdf-schema#label": LiteralValue(value="Alice")},
            )
        ]
    )
    kg_b = KnowledgeGraph(
        entities=[
            Entity(
                uri="http://example.org#entity-2",
                types=["http://example.org#Company"],
                properties={"http://www.w3.org/2000/01/rdf-schema#label": LiteralValue(value="Alice")},
            )
        ]
    )

    # Store original values
    original_type_a = kg_a.entities[0].types[:]
    original_type_b = kg_b.entities[0].types[:]

    # Call interlink (should not merge due to type mismatch)
    merged_graph = interlink_service.interlink(
        kbs=[kg_a, kg_b],
        merge_different_entity_types=False
    )

    # Check that input graphs were NOT mutated
    assert kg_a.entities[0].types == original_type_a
    assert kg_b.entities[0].types == original_type_b

    # Both entities should be in the merged graph separately
    assert len(merged_graph.entities) == 2


def test_interlink_does_not_mutate_on_conflict(interlink_service):
    """Test that interlink() does not mutate input graphs when there's an immutable property conflict."""
    kg_a = KnowledgeGraph(
        entities=[
            Entity(
                uri="http://example.org#entity-1",
                types=["http://example.org#Person"],
                properties={
                    "http://www.w3.org/2000/01/rdf-schema#label": LiteralValue(value="Alice"),
                    "http://example.org#name": LiteralValue(value="Alice Smith"),
                },
            )
        ]
    )
    kg_b = KnowledgeGraph(
        entities=[
            Entity(
                uri="http://example.org#entity-2",
                types=["http://example.org#Person"],
                properties={
                    "http://www.w3.org/2000/01/rdf-schema#label": LiteralValue(value="Alice"),
                    "http://example.org#name": LiteralValue(value="Alice Jones"),
                },
            )
        ]
    )

    # Store original values
    original_name_a = kg_a.entities[0].properties["http://example.org#name"].value
    original_name_b = kg_b.entities[0].properties["http://example.org#name"].value

    # Call interlink with "name" as immutable property (should not merge due to conflict)
    merged_graph = interlink_service.interlink(
        kbs=[kg_a, kg_b],
        immutable_properties=["name"]
    )

    # Check that input graphs were NOT mutated
    assert kg_a.entities[0].properties["http://example.org#name"].value == original_name_a
    assert kg_b.entities[0].properties["http://example.org#name"].value == original_name_b

    # Both entities should be in the merged graph separately due to conflict
    assert len(merged_graph.entities) == 2


# --- Scope and lineage -------------------------------------------------------

def film_graph(n, woman="woman"):
    """A film with a woman written twice, paid by a brand; the same names in every graph."""
    def entity(name, type_, label):
        return Entity(uri=f"ex:{name}{n}", types=[type_], properties={"rdfs:label": LiteralValue(value=label)})

    return KnowledgeGraph(
        entities=[
            entity("film", "ex:Film", f"Film {n}"),
            entity("woman", "ex:Person", woman),
            entity("woman-bis", "ex:Person", woman),
            entity("nike", "ex:Brand", "Nike"),
        ],
        relations=[
            Relation(source_uri=f"ex:woman{n}", target_uri=f"ex:film{n}", predicate="ex:in"),
            Relation(source_uri=f"ex:woman-bis{n}", target_uri=f"ex:film{n}", predicate="ex:in"),
            Relation(source_uri=f"ex:nike{n}", target_uri=f"ex:film{n}", predicate="ex:pays"),
        ],
    )


def relations_of(graph):
    return [(r.source_uri, r.predicate, r.target_uri) for r in graph.relations]


def test_lineage_tells_where_each_entity_went(interlink_service):
    result = interlink_service.interlink_with_lineage(
        [film_graph(1), film_graph(2)], interlinking_key_uris=["rdfs:label"]
    )
    assert result.redirects == [
        {"ex:film1": "ex:film1", "ex:woman1": "ex:woman1", "ex:woman-bis1": "ex:woman1", "ex:nike1": "ex:nike1"},
        {"ex:film2": "ex:film2", "ex:woman2": "ex:woman1", "ex:woman-bis2": "ex:woman1", "ex:nike2": "ex:nike1"},
    ]


def test_lineage_of_relations(interlink_service):
    second = film_graph(2)
    # Stated by both graphs: the first one's film has the same name.
    second.entities[0].properties["rdfs:label"] = LiteralValue(value="Film 1")
    result = interlink_service.interlink_with_lineage(
        [film_graph(1), second, film_graph(3)], interlinking_key_uris=["rdfs:label"]
    )
    assert dict(zip(relations_of(result.graph), result.relation_graphs)) == {
        ("ex:woman1", "ex:in", "ex:film1"): [0, 1],
        ("ex:nike1", "ex:pays", "ex:film1"): [0, 1],
        ("ex:woman1", "ex:in", "ex:film3"): [2],
        ("ex:nike1", "ex:pays", "ex:film3"): [2],
    }


def test_within_graph_merges_the_duplicates_of_each_graph_only(interlink_service):
    result = interlink_service.interlink_with_lineage(
        [film_graph(1), film_graph(2)],
        interlinking_key_uris=["rdfs:label"],
        merge_scope="within_graph",
    )
    assert [e.uri for e in result.graph.entities] == [
        "ex:film1", "ex:woman1", "ex:nike1", "ex:film2", "ex:woman2", "ex:nike2",
    ]
    assert relations_of(result.graph) == [
        ("ex:woman1", "ex:in", "ex:film1"), ("ex:nike1", "ex:pays", "ex:film1"),
        ("ex:woman2", "ex:in", "ex:film2"), ("ex:nike2", "ex:pays", "ex:film2"),
    ]
    assert result.redirects[1]["ex:woman-bis2"] == "ex:woman2"


def test_without_a_key_only_the_same_uri_merges(interlink_service):
    result = interlink_service.interlink_with_lineage(
        [film_graph(1), film_graph(2), film_graph(1)], interlinking_key_uris=[]
    )
    assert len(result.graph.entities) == 8
    assert all(uri == target for r in result.redirects for uri, target in r.items())


def test_an_entity_kept_apart_is_its_own_in_the_lineage(interlink_service):
    other = film_graph(2)
    other.entities[1].properties["ex:hasName"] = LiteralValue(value="Ann")
    first = film_graph(1)
    first.entities[1].properties["ex:hasName"] = LiteralValue(value="Eve")
    result = interlink_service.interlink_with_lineage(
        [first, other], interlinking_key_uris=["rdfs:label"], immutable_properties=["ex:hasName"]
    )
    assert result.redirects[1]["ex:woman2"] == "ex:woman2"
    assert ("ex:woman2", "ex:in", "ex:film2") in relations_of(result.graph)


def test_unknown_scope_is_refused(interlink_service):
    with pytest.raises(ValueError, match="merge_scope"):
        interlink_service.interlink([film_graph(1)], merge_scope="graph")


def test_lineage_of_nothing(interlink_service):
    result = interlink_service.interlink_with_lineage([])
    assert (result.graph.entities, result.redirects) == ([], [])
