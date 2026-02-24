from elasticsearch import Elasticsearch, NotFoundError
from elasticsearch.helpers import bulk

# --- CATEGORY 1: Connection & Index Setup ---
es = Elasticsearch('http://localhost:9200')
print(f"Connected: {es.ping()}")

# Mappings (Combined from all categories)
map_agents = {"mappings": {"properties": {"agent_id": {"type": "keyword"}, "full_name": {"type": "text"}, "rank": {"type": "keyword"}, "age": {"type": "integer"}, "active": {"type": "boolean"}, "recruited_on": {"type": "date"}, "alias": {"type": "keyword"}, "nationality": {"type": "keyword"}, "threat_level": {"type": "keyword"}}}}
map_reports = {"mappings": {"properties": {"report_id": {"type": "keyword"}, "title": {"type": "text"}, "body": {"type": "text"}, "analyst": {"type": "keyword"}}}}

# Recreate indices (Exercise 8 - Cat 1)
for idx, m in [("agents", map_agents), ("field_reports", map_reports)]:
    if es.indices.exists(index=idx): es.indices.delete(index=idx)
    es.indices.create(index=idx, body=m)
print("Indices created and ready")

# --- DATA INSERTION (Bulk) ---
agents = [
    {"_index": "agents", "_id": "AG-001", "agent_id": "AG-001", "full_name": "David Cohen", "rank": "Major", "age": 34, "active": True, "recruited_on": "2015-06-01", "alias": "Phantom", "nationality": "Israeli", "threat_level": "LOW"},
    {"_index": "agents", "_id": "AG-004", "agent_id": "AG-004", "full_name": "Ora Ben", "rank": "Captain", "age": 29, "active": False, "recruited_on": "2020-01-15", "alias": "Sky", "nationality": "Israeli", "threat_level": "HIGH"},
    {"_index": "agents", "_id": "AG-006", "agent_id": "AG-006", "full_name": "Gideon Katz", "rank": "Colonel", "active": True, "threat_level": "MEDIUM"}
]
reports = [
    {"_index": "field_reports", "report_id": "RPT-001", "title": "Convoy Movement", "body": "Enemy convoy spotted moving north along the supply route", "analyst": "Cohen, D."},
    {"_index": "field_reports", "report_id": "RPT-006", "title": "Agent Extraction Plan", "body": "Convoy route confirmed safe for extraction", "analyst": "Shapira, B."},
    {"_index": "field_reports", "report_id": "RPT-007", "title": "Mountain Pass Activity", "body": "New base found in the mountain. Radio intercept detected nearby.", "analyst": "Levi, Y."}
]

bulk(es, agents + reports)
es.indices.refresh(index="*")
print("Bulk data inserted and Refresh performed\n")

# --- CATEGORY 1: CRUD Operations ---
print("--- CRUD Operations ---")

# es.index() - Single document insert (Exercise 3 - Cat 1)
es.index(index="agents", id="AG-TMP", document={"agent_id": "AG-TMP", "full_name": "Temp Agent", "rank": "Sergeant", "age": 28, "active": True, "recruited_on": "2022-01-01"})
es.indices.refresh(index="agents")
print("Single doc inserted via es.index()")

res_get = es.get(index="agents", id="AG-001")
print(f"Get Agent: {res_get['_source']['full_name']}")

es.update(index="agents", id="AG-004", body={"doc": {"active": True}})
es.indices.refresh(index="agents")
print("Agent AG-004 updated and refreshed.")

try:
    es.delete(index="agents", id="AG-006")
    es.indices.refresh(index="agents")
    print("Agent AG-006 deleted.")
    es.get(index="agents", id="AG-006")
except NotFoundError: print("Agent AG-006: Not found as expected.\n")

# --- CATEGORY 2: Full-Text Queries (One-Liners) ---
print("--- Category 2: Full-Text Queries ---")

# Match
res = es.search(index="field_reports", body={"query": {"match": {"title": "convoy"}}})
print(f"Match 'convoy': {len(res['hits']['hits'])} hits")

# Match with operator AND (Exercise 4 - Cat 2)
res = es.search(index="field_reports", body={"query": {"match": {"body": {"query": "convoy route", "operator": "and"}}}})
print(f"Match AND 'convoy route': {len(res['hits']['hits'])} hits")

# Match Phrase
res = es.search(index="agents", body={"query": {"match_phrase": {"full_name": "Ora Ben"}}})
print(f"Match Phrase 'Ora Ben': {len(res['hits']['hits'])} hits")

# Match Phrase Prefix (Exercise 6 - Cat 2)
res = es.search(index="field_reports", body={"query": {"match_phrase_prefix": {"body": "radio inter"}}})
print(f"Match Phrase Prefix 'radio inter': {len(res['hits']['hits'])} hits")

# Multi-Match & Boosting
res = es.search(index="field_reports", body={"query": {"multi_match": {"query": "mountain", "fields": ["title^3", "body"]}}})
print(f"Multi-Match (Boosted): Max score {res['hits']['max_score']}\n")

# --- CATEGORY 3: Keyword & Term-Level Queries (One-Liners) ---
print("--- Category 3: Term-Level Queries ---")

# Term & Terms
res_term = es.search(index="agents", body={"query": {"term": {"rank": "Major"}}})
res_terms = es.search(index="agents", body={"query": {"terms": {"rank": ["Major", "Captain"]}}})
print(f"Term (Major): {len(res_term['hits']['hits'])}, Terms (Major/Captain): {len(res_terms['hits']['hits'])}")

# Exists & Prefix
res_exists = es.search(index="agents", body={"query": {"exists": {"field": "nationality"}}})
res_prefix = es.search(index="agents", body={"query": {"prefix": {"agent_id": "AG-"}}})
print(f"Exists (nationality): {len(res_exists['hits']['hits'])}, Prefix (AG-): {len(res_prefix['hits']['hits'])}")

# Wildcard & Fuzzy
res_wild = es.search(index="agents", body={"query": {"wildcard": {"rank": "C*n"}}})
res_fuzzy = es.search(index="agents", body={"query": {"fuzzy": {"alias": {"value": "Phantm", "fuzziness": "AUTO"}}}})
print(f"Wildcard (C*n): {len(res_wild['hits']['hits'])}, Fuzzy (Phantm): {len(res_fuzzy['hits']['hits'])}")

# IDs Query
res_ids = es.search(index="agents", body={"query": {"ids": {"values": ["AG-001", "AG-004"]}}})
print(f"IDs Query: {len(res_ids['hits']['hits'])} hits")

# Size & Source Filtering
res_limit = es.search(index="agents", body={"size": 2, "_source": ["alias", "nationality"], "query": {"term": {"threat_level": "HIGH"}}})
print(f"Limit/Source Search: {res_limit['hits']['hits'][0]['_source'] if res_limit['hits']['hits'] else 'No results'}")