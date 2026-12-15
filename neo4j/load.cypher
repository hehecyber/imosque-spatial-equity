// Load the Spatial Catchment Graph exported by src/03_graph_access.py into
// Neo4j 5 (Community Edition, Docker). Copy data/neo4j/*.csv into the Neo4j
// import folder first. Mosque ids are already hashed.
CREATE CONSTRAINT cell_h3 IF NOT EXISTS FOR (c:DemandCell) REQUIRE c.h3 IS UNIQUE;
CREATE CONSTRAINT mosque_id IF NOT EXISTS FOR (m:Mosque) REQUIRE m.mosque_id IS UNIQUE;

LOAD CSV WITH HEADERS FROM 'file:///demand_cells.csv' AS r
CALL { WITH r
  MERGE (c:DemandCell {h3: r.id})
  SET c.population = toFloat(r.population), c.muslim_pop = toFloat(r.muslim_pop),
      c.daytime_pop = toFloat(r.daytime_pop), c.demand = toFloat(r.demand)
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM 'file:///mosques.csv' AS r
CALL { WITH r
  MERGE (m:Mosque {mosque_id: r.id}) SET m.capacity_effective = toFloat(r.cap)
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM 'file:///reaches.csv' AS r
CALL { WITH r
  MATCH (c:DemandCell {h3: r.src}), (m:Mosque {mosque_id: r.dst})
  MERGE (c)-[e:REACHES]->(m)
  SET e.distance_m = toFloat(r.distance_m), e.walk_min = toFloat(r.walk_min), e.g = toFloat(r.g)
} IN TRANSACTIONS OF 10000 ROWS;

LOAD CSV WITH HEADERS FROM 'file:///adjacent.csv' AS r
CALL { WITH r
  MATCH (a:DemandCell {h3: r.src}), (b:DemandCell {h3: r.dst})
  MERGE (a)-[:ADJACENT]->(b)
} IN TRANSACTIONS OF 10000 ROWS;

// Example: Muslim residents with no mosque within reach (1 km)
// MATCH (c:DemandCell) WHERE NOT (c)-[:REACHES]->() RETURN sum(c.muslim_pop);
// Example (GDS): Louvain zones on the cell adjacency + reach graph
// CALL gds.graph.project('catch', ['DemandCell','Mosque'], {REACHES:{orientation:'UNDIRECTED'}, ADJACENT:{orientation:'UNDIRECTED'}});
// CALL gds.louvain.write('catch', {writeProperty:'zone'});
