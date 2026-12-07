//! What a query's `GRAPH` clauses say about routing it.
//!
//! Three questions, all answered by walking an already-parsed SPARQL algebra
//! rather than by guessing at the query text. All are about *this endpoint's
//! routes* — there is nothing generic here, which is why this sits beside the
//! scoper and not in the upstream LinkML crates:
//!
//! * [`schema_graphs_read`] decides which schema graphs are worth building for
//!   this request (an instance query pays for none).
//! * [`single_data_graph`] decides which one data graph the query reads, and
//!   refuses a query that reads several.
//! * [`reads_only_the_schema_graph`] decides whether the scoper's "unscoped"
//!   refusal is the right answer or the wrong one.
//!
//! The schema graphs' IRIs are a parameter, never a constant: they are the
//! [`DatasetSpec`]'s, see [`crate::sparql_schema_graph`] for why. A dataset
//! with none means the active datamodel configures no schema graph, in which
//! case no query can be reading one.
//!
//! Queries are parsed with [`crate::sparql_scoper::parse_query`], the parser
//! the endpoint's other entry points use. A bare `SparqlParser::new()` here knew
//! none of the pre-registered vocabularies, so `GRAPH <…> { ?c rdfs:label ?l }`
//! — a datamodel-discovery query, written the only way it can be written —
//! did not parse, and the query came back refused as *unscoped*: a parse
//! failure reported as a question about scope.

use linkml_runtime::schema_rdf::TypeInference;
use linkml_schemaview::schemaview::SchemaView;

use crate::sparql_dataset::DatasetSpec;

/// The schema graphs a query can observe: the ones it names with a `GRAPH`
/// constant, `FROM` or `FROM NAMED`, and every one of them for a `GRAPH ?g`.
///
/// What the executor builds and loads: one store entry per schema graph the
/// query can reach, each under its own inference, so a query that reads one pays
/// for one and an instance query pays for none (a named graph is invisible
/// unless the query says `GRAPH`, `FROM` or `FROM NAMED`).
pub(crate) fn schema_graphs_read(
    parsed: &spargebra::Query,
    dataset: &DatasetSpec,
) -> Vec<(String, TypeInference)> {
    use spargebra::Query;
    use spargebra::algebra::GraphPattern;
    use spargebra::term::NamedNodePattern;

    fn walk(pattern: &GraphPattern, out: &mut Vec<NamedNodePattern>) {
        for block in crate::sparql_scoper::exists_patterns_in_expressions_of(pattern) {
            walk(block, out);
        }
        match pattern {
            GraphPattern::Graph { name, inner } => {
                out.push(name.clone());
                walk(inner, out);
            }
            GraphPattern::Join { left, right }
            | GraphPattern::Union { left, right }
            | GraphPattern::Lateral { left, right }
            | GraphPattern::Minus { left, right } => {
                walk(left, out);
                walk(right, out);
            }
            GraphPattern::LeftJoin { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            GraphPattern::Filter { inner, .. }
            | GraphPattern::Extend { inner, .. }
            | GraphPattern::OrderBy { inner, .. }
            | GraphPattern::Project { inner, .. }
            | GraphPattern::Distinct { inner }
            | GraphPattern::Reduced { inner }
            | GraphPattern::Slice { inner, .. }
            | GraphPattern::Group { inner, .. }
            | GraphPattern::Service { inner, .. } => walk(inner, out),
            GraphPattern::Bgp { .. } | GraphPattern::Path { .. } | GraphPattern::Values { .. } => {}
        }
    }

    let all = || -> Vec<(String, TypeInference)> {
        dataset
            .schema_graphs()
            .map(|(iri, inference)| (iri.to_owned(), inference))
            .collect()
    };
    let pattern = match parsed {
        Query::Select { pattern, .. }
        | Query::Construct { pattern, .. }
        | Query::Describe { pattern, .. }
        | Query::Ask { pattern, .. } => pattern,
    };
    let mut names = Vec::new();
    walk(pattern, &mut names);
    let mut read: std::collections::BTreeMap<String, TypeInference> = Default::default();
    for name in names {
        match name {
            NamedNodePattern::NamedNode(graph) => {
                if let Some(inference) = dataset.schema_inference(graph.as_str()) {
                    read.insert(graph.as_str().to_owned(), inference);
                }
            }
            NamedNodePattern::Variable(_) => return all(),
        }
    }
    if let Some(clause) = crate::sparql_scoper::dataset_of(parsed) {
        for graph in clause.default.iter().chain(clause.named.iter().flatten()) {
            if let Some(inference) = dataset.schema_inference(graph.as_str()) {
                read.insert(graph.as_str().to_owned(), inference);
            }
        }
    }
    read.into_iter().collect()
}

/// A query that reads more than one data graph: what it read, as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CrossDataGraph {
    /// The graphs the query read, each as it would be written in the query
    /// (`<iri>`, `the default graph`, `GRAPH ?g (...)`).
    pub(crate) graphs: Vec<String>,
}

/// Where a query reads its records: **at most one named data graph**, and the
/// inference they are read under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DataRead {
    /// The data graph the query reads, if it reads one by name. `None`: it
    /// reads the default graph only (or no record at all).
    pub(crate) graph: Option<String>,
    /// The inference the records are read under: the graph's if there is one,
    /// else the dataset's default.
    pub(crate) inference: TypeInference,
}

/// **The query's one data graph**, or the refusal that it reads several.
///
/// A query **either** reads the dataset's default graph **or** names its one
/// data graph `G` (through `FROM`, `FROM NAMED` or `GRAPH <G>`), never both,
/// plus any schema graphs. The engine writes the records into `G` (or into its
/// default graph, if the query names none) and oxigraph evaluates `GRAPH`,
/// `FROM` and `FROM NAMED` over them as written; nothing is rewritten.
///
/// Reading the default graph together with a named data graph is refused even
/// when that graph has the default inference: use either the default graph or
/// explicit graph names, not both.
///
/// What the query reads, per SPARQL 1.1 13.2 (the same reads as
/// [`QueryGraphs::default_reads`] and [`QueryGraphs::graph_reads`]):
///
/// * a pattern outside any `GRAPH` reads the default graph: the dataset's, or
///   the `FROM` graphs when the query writes any;
/// * a pattern inside `GRAPH <data graph>` reads that graph, unless the
///   query's `FROM NAMED` leaves it out (then it reads nothing);
/// * a pattern inside `GRAPH ?g` reads every named graph: the `FROM NAMED`
///   list when the query writes a dataset clause (refused when that lists more
///   than one data graph), every served graph otherwise (refused when the
///   dataset serves more than one data graph; with exactly one, the variable
///   ranges over it, and over the schema graphs, which read no record).
pub(crate) fn single_data_graph(
    query: &spargebra::Query,
    dataset: &DatasetSpec,
) -> Result<DataRead, CrossDataGraph> {
    use spargebra::algebra::GraphPattern;
    use spargebra::term::NamedNodePattern;

    /// Which graph the walk is in, as far as the records go.
    #[derive(Clone)]
    enum Reading {
        /// The default graph.
        Default,
        /// A data graph.
        Data(String),
        /// Anything that is no data graph, which reads no record.
        NoData,
    }

    struct Walk<'a> {
        dataset: &'a DatasetSpec,
        clause: Option<&'a spargebra::algebra::QueryDataset>,
        /// Whether a pattern read the dataset's default graph.
        default_read: bool,
        /// The named data graphs read, in the order they were met.
        named: Vec<String>,
        refusal: Option<CrossDataGraph>,
    }

    impl Walk<'_> {
        fn record(&mut self, reading: &Reading) {
            let graphs: Vec<String> = match reading {
                Reading::Default => match self.clause {
                    None => {
                        self.default_read = true;
                        Vec::new()
                    }
                    Some(clause) => clause
                        .default
                        .iter()
                        .map(|graph| graph.as_str().to_owned())
                        .filter(|iri| self.dataset.data_inference(iri).is_some())
                        .collect(),
                },
                Reading::Data(iri) => vec![iri.clone()],
                Reading::NoData => Vec::new(),
            };
            for iri in graphs {
                if !self.named.contains(&iri) {
                    self.named.push(iri);
                }
            }
        }

        /// What `GRAPH ?g` reads.
        fn variable(&mut self, name: &NamedNodePattern) -> Reading {
            let candidates: Vec<String> = match self.clause {
                // A dataset clause names the graphs a `GRAPH` can reach.
                Some(clause) => clause
                    .named
                    .iter()
                    .flatten()
                    .map(|graph| graph.as_str().to_owned())
                    .filter(|iri| self.dataset.data_inference(iri).is_some())
                    .collect(),
                None => self
                    .dataset
                    .data_graphs()
                    .map(|(iri, _)| iri.to_owned())
                    .collect(),
            };
            match candidates.as_slice() {
                [] => Reading::NoData,
                [one] => Reading::Data(one.clone()),
                _ => {
                    if self.refusal.is_none() {
                        let served: Vec<String> =
                            candidates.iter().map(|iri| format!("<{iri}>")).collect();
                        self.refusal = Some(CrossDataGraph {
                            graphs: vec![format!(
                                "GRAPH {name}, which ranges over the data graphs {}",
                                served.join(", ")
                            )],
                        });
                    }
                    Reading::NoData
                }
            }
        }

        fn walk(&mut self, pattern: &GraphPattern, reading: &Reading) {
            for block in crate::sparql_scoper::exists_patterns_in_expressions_of(pattern) {
                self.walk(block, reading);
            }
            match pattern {
                GraphPattern::Bgp { patterns } => {
                    if !patterns.is_empty() {
                        self.record(reading);
                    }
                }
                GraphPattern::Path { .. } => self.record(reading),
                GraphPattern::Graph { name, inner } => {
                    let inside = match name {
                        NamedNodePattern::NamedNode(graph) => {
                            let iri = graph.as_str();
                            // Under `FROM NAMED` a graph outside the list
                            // matches nothing.
                            let visible = self.clause.is_none_or(|clause| {
                                clause
                                    .named
                                    .iter()
                                    .flatten()
                                    .any(|named| named.as_str() == iri)
                            });
                            if visible && self.dataset.data_inference(iri).is_some() {
                                Reading::Data(iri.to_owned())
                            } else {
                                Reading::NoData
                            }
                        }
                        NamedNodePattern::Variable(_) => self.variable(name),
                    };
                    self.walk(inner, &inside);
                }
                GraphPattern::Service { inner, .. } => self.walk(inner, &Reading::NoData),
                GraphPattern::Join { left, right }
                | GraphPattern::Union { left, right }
                | GraphPattern::Lateral { left, right }
                | GraphPattern::Minus { left, right } => {
                    self.walk(left, reading);
                    self.walk(right, reading);
                }
                GraphPattern::LeftJoin { left, right, .. } => {
                    self.walk(left, reading);
                    self.walk(right, reading);
                }
                GraphPattern::Filter { inner, .. }
                | GraphPattern::Extend { inner, .. }
                | GraphPattern::OrderBy { inner, .. }
                | GraphPattern::Project { inner, .. }
                | GraphPattern::Distinct { inner }
                | GraphPattern::Reduced { inner }
                | GraphPattern::Slice { inner, .. }
                | GraphPattern::Group { inner, .. } => self.walk(inner, reading),
                GraphPattern::Values { .. } => {}
            }
        }
    }

    let pattern = match query {
        spargebra::Query::Select { pattern, .. }
        | spargebra::Query::Construct { pattern, .. }
        | spargebra::Query::Describe { pattern, .. }
        | spargebra::Query::Ask { pattern, .. } => pattern,
    };
    let mut walk = Walk {
        dataset,
        clause: crate::sparql_scoper::dataset_of(query),
        default_read: false,
        named: Vec::new(),
        refusal: None,
    };
    walk.walk(pattern, &Reading::Default);
    if let Some(refusal) = walk.refusal {
        return Err(refusal);
    }
    let labels = |walk: &Walk<'_>| -> Vec<String> {
        let default = walk.default_read.then(|| "the default graph".to_owned());
        default
            .into_iter()
            .chain(walk.named.iter().map(|iri| format!("<{iri}>")))
            .collect()
    };
    match walk.named.as_slice() {
        [] => Ok(DataRead {
            graph: None,
            inference: dataset.default_inference(),
        }),
        [graph] => {
            let inference = dataset
                .data_inference(graph)
                .expect("only data graphs are recorded");
            if walk.default_read {
                return Err(CrossDataGraph {
                    graphs: labels(&walk),
                });
            }
            Ok(DataRead {
                graph: Some(graph.clone()),
                inference,
            })
        }
        _ => Err(CrossDataGraph {
            graphs: labels(&walk),
        }),
    }
}

/// Whether every triple pattern in the query reads a schema graph.
///
/// Such a query asks about the datamodel and about no golden record, so the
/// scoper — whose whole job is deciding which records to fetch — correctly
/// refuses it as unscoped. The endpoint answers it from the schema graph with
/// no instances loaded, and this is the predicate that says when that is the
/// right thing to do rather than a query with a genuinely missing scope.
///
/// `dataset` says which graphs are the schema's. With no schema graph
/// configured for this datamodel this is always false: there is none, so no
/// query reads only it, and the unscoped refusal stands.
///
/// A `GRAPH ?g` counts only while it can bind nothing but a schema graph --
/// while the dataset serves no data graph
/// ([`DatasetSpec::graph_variable_is_schema_only`]). Once it does, the
/// variable ranges over records too, and a query that reads only through it
/// is not a question about the datamodel.
///
/// A query that does not parse is not schema-only: the real parse error must
/// surface, not be turned into an empty answer.
pub fn reads_only_the_schema_graph(
    query: &str,
    schema_view: &SchemaView,
    dataset: &DatasetSpec,
) -> bool {
    let Ok(parsed) = crate::sparql_scoper::parse_query(query, Some(schema_view)) else {
        return false;
    };
    reads_only_the_schema_graph_of(&parsed, dataset)
}

/// [`reads_only_the_schema_graph`] over an already-parsed query, for callers
/// that hold the algebra rather than the text (the pretty printout's refusal
/// classification, review N1).
pub fn reads_only_the_schema_graph_of(parsed: &spargebra::Query, dataset: &DatasetSpec) -> bool {
    use crate::sparql_dataset::{GraphReads, QueryGraphs};
    use spargebra::Query;
    use spargebra::algebra::GraphPattern;
    use spargebra::term::NamedNodePattern;

    if !dataset.has_schema_graph() {
        return false;
    }

    /// `(triples seen, triples seen inside the schema graph)`.
    fn walk(
        pattern: &GraphPattern,
        inside: bool,
        total: &mut usize,
        in_graph: &mut usize,
        is_schema_graph: &dyn Fn(&NamedNodePattern) -> bool,
    ) {
        // Counted at this node's own `inside`, which is what a `GRAPH`
        // enclosing the filter already set. Omitting these undercounted
        // `total`, so a query whose only *instance* pattern sat inside a
        // `FILTER EXISTS` looked schema-only, was answered from the schema
        // graph with no instances loaded, and returned nothing.
        for block in crate::sparql_scoper::exists_patterns_in_expressions_of(pattern) {
            walk(block, inside, total, in_graph, is_schema_graph);
        }
        match pattern {
            GraphPattern::Bgp { patterns } => {
                *total += patterns.len();
                if inside {
                    *in_graph += patterns.len();
                }
            }
            // A property path is a triple pattern in every sense that matters
            // here: it reads data, and it reads it from whichever graph it sits
            // in.
            GraphPattern::Path { .. } => {
                *total += 1;
                if inside {
                    *in_graph += 1;
                }
            }
            GraphPattern::Graph { name, inner } => walk(
                inner,
                is_schema_graph(name),
                total,
                in_graph,
                is_schema_graph,
            ),
            GraphPattern::Join { left, right }
            | GraphPattern::Union { left, right }
            | GraphPattern::Lateral { left, right }
            | GraphPattern::Minus { left, right } => {
                walk(left, inside, total, in_graph, is_schema_graph);
                walk(right, inside, total, in_graph, is_schema_graph);
            }
            GraphPattern::LeftJoin { left, right, .. } => {
                walk(left, inside, total, in_graph, is_schema_graph);
                walk(right, inside, total, in_graph, is_schema_graph);
            }
            GraphPattern::Filter { inner, .. }
            | GraphPattern::Extend { inner, .. }
            | GraphPattern::OrderBy { inner, .. }
            | GraphPattern::Project { inner, .. }
            | GraphPattern::Distinct { inner }
            | GraphPattern::Reduced { inner }
            | GraphPattern::Slice { inner, .. }
            | GraphPattern::Group { inner, .. }
            | GraphPattern::Service { inner, .. } => {
                walk(inner, inside, total, in_graph, is_schema_graph)
            }
            GraphPattern::Values { .. } => {}
        }
    }

    let pattern = match parsed {
        Query::Select { pattern, .. }
        | Query::Construct { pattern, .. }
        | Query::Describe { pattern, .. }
        | Query::Ask { pattern, .. } => pattern,
    };
    // The scoper's rule, from the same place: a `GRAPH` constant naming a
    // schema graph (and visible under the query's `FROM NAMED`), or a variable
    // that can bind nothing else. Any other constant graph names something the
    // endpoint does not serve, and a query reading only that has no scope and
    // no answer here -- which is what the unscoped refusal already says.
    // A query that reads several data graphs is refused elsewhere.
    let Ok(graphs) = QueryGraphs::new(dataset, parsed) else {
        return false;
    };
    let reads_the_schema_graph = |name: &NamedNodePattern| match name {
        NamedNodePattern::NamedNode(node) => {
            graphs.graph_reads(node.as_str()) == GraphReads::Schema
        }
        NamedNodePattern::Variable(_) => dataset.graph_variable_is_schema_only(),
    };
    let (mut total, mut in_graph) = (0usize, 0usize);
    // Outside any `GRAPH` a pattern reads the default graph, which a `FROM`
    // can make a schema graph.
    walk(
        pattern,
        graphs.default_reads() == GraphReads::Schema,
        &mut total,
        &mut in_graph,
        &reads_the_schema_graph,
    );
    total > 0 && total == in_graph
}

#[cfg(test)]
mod tests {
    use crate::sparql_scoper::tests::test_schema_view;

    /// The graph the asset360 datamodel configures. A test value: production
    /// reads it from `asset360_model/datamodels/asset360.yaml`.
    const SCHEMA_GRAPH: &str = "https://data.infrabel.be/asset360/schema";

    /// The production function over the shared test schema, so the cases
    /// below read as the questions they ask rather than as plumbing.
    fn reads_only_the_schema_graph(query: &str, schema_graph_iri: Option<&str>) -> bool {
        let dataset = match schema_graph_iri {
            Some(iri) => crate::sparql_dataset::schema_dataset(iri),
            None => crate::sparql_dataset::default_dataset().clone(),
        };
        super::reads_only_the_schema_graph(query, &test_schema_view(), &dataset)
    }

    #[test]
    fn the_datamodels_own_prefix_needs_no_declaration_here_either() {
        // The planner parses with the schema-seeded parser and refuses this
        // as unscoped; the endpoint then asks whether it is schema-only. A
        // bare parser here would fail on `asset360:` and answer "no" — a
        // parse failure reported as a question about scope, again.
        assert!(reads_only_the_schema_graph(
            &format!(
                "SELECT ?l WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ asset360:Signal rdfs:label ?l }} }}"
            ),
            Some(SCHEMA_GRAPH)
        ));
    }

    /// Review finding 3, second manifestation.
    ///
    /// A `GRAPH` inside an expression's `EXISTS` block is a `GRAPH` clause, and
    /// both walkers used to recurse into child patterns only. The first
    /// consequence was that the schema graph was never built, so the query
    /// answered zero rows — and bolting on an *otherwise ineffective*
    /// `OPTIONAL { GRAPH … }` with constant terms that match nothing made the
    /// same query answer correctly, which is how it was found. The second was
    /// that the instance pattern inside a `FILTER EXISTS` was not counted, so
    /// a mixed query looked schema-only and was answered with no instances
    /// loaded at all.
    #[test]
    fn an_exists_block_is_part_of_the_query_for_both_questions() {
        let inside_exists = format!(
            "SELECT ?s WHERE {{ ?s ?p ?o . FILTER EXISTS {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?q ?r }} }} }}"
        );
        // Mixed, not schema-only: one instance pattern, one schema pattern.
        assert!(!reads_only_the_schema_graph(
            &inside_exists,
            Some(SCHEMA_GRAPH)
        ));

        // The other way round — the only *instance* pattern is the one inside
        // the block. Undercounting `total` made this look schema-only.
        let instance_inside_exists = format!(
            "SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} \
             FILTER EXISTS {{ ?s a <https://data.infrabel.be/asset360/Signal> }} }}"
        );
        assert!(!reads_only_the_schema_graph(
            &instance_inside_exists,
            Some(SCHEMA_GRAPH)
        ));

        // And a genuinely schema-only query whose schema pattern happens to sit
        // in a block is still schema-only: the count is per-node `inside`, not
        // a guess.
        let schema_only_inside_exists = format!(
            "SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} \
             FILTER EXISTS {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c a owl:Class }} }} }}"
        );
        assert!(reads_only_the_schema_graph(
            &schema_only_inside_exists,
            Some(SCHEMA_GRAPH)
        ));
    }

    #[test]
    fn a_discovery_query_parses_with_the_endpoint_s_prefixes() {
        // The only way to write a schema-graph query is with the standard
        // vocabularies, and this module used to parse with a bare parser that
        // knew none of them. Both functions then took their "does not parse"
        // branch: the schema graph was built for nothing, and the query was
        // refused as *unscoped* — a parse failure reported as a question about
        // scope, on the one query shape the schema graph exists to serve.
        let query = format!(
            "SELECT ?l WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c a owl:Class ; rdfs:label ?l }} }}"
        );
        assert!(reads_only_the_schema_graph(&query, Some(SCHEMA_GRAPH)));
    }

    #[test]
    fn schema_only_queries_are_told_apart_from_mixed_ones() {
        let schema = format!("SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} }}");
        assert!(reads_only_the_schema_graph(&schema, Some(SCHEMA_GRAPH)));
        // A variable graph might bind to the schema graph.
        assert!(reads_only_the_schema_graph(
            "SELECT ?c WHERE { GRAPH ?g { ?c ?p ?o } }",
            Some(SCHEMA_GRAPH)
        ));
        // Some other named graph: the endpoint has none, and the unscoped
        // refusal already says so.
        assert!(!reads_only_the_schema_graph(
            "SELECT ?c WHERE { GRAPH <urn:g> { ?c ?p ?o } }",
            Some(SCHEMA_GRAPH)
        ));
        let mixed =
            format!("SELECT ?c WHERE {{ ?s ?p ?o . GRAPH <{SCHEMA_GRAPH}> {{ ?c ?q ?r }} }}");
        assert!(!reads_only_the_schema_graph(&mixed, Some(SCHEMA_GRAPH)));
        assert!(!reads_only_the_schema_graph(
            "SELECT ?s WHERE { ?s ?p ?o }",
            Some(SCHEMA_GRAPH)
        ));
        // No triple pattern at all is not a schema query.
        assert!(!reads_only_the_schema_graph(
            "SELECT ?x WHERE { BIND(1 AS ?x) }",
            Some(SCHEMA_GRAPH)
        ));
        assert!(!reads_only_the_schema_graph(
            "SELECT ?s WHERE {",
            Some(SCHEMA_GRAPH)
        ));
    }

    /// The IRI is the caller's, so the same query is schema-only under one
    /// datamodel and not under another. This is the whole point of it not
    /// being a constant.
    #[test]
    fn the_schema_graph_iri_is_the_callers() {
        let rinf = "http://data.europa.eu/949/schema";
        let asset360_query = format!("SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} }}");
        assert!(reads_only_the_schema_graph(
            &asset360_query,
            Some(SCHEMA_GRAPH)
        ));
        assert!(!reads_only_the_schema_graph(&asset360_query, Some(rinf)));

        let rinf_query = format!("SELECT ?c WHERE {{ GRAPH <{rinf}> {{ ?c ?p ?o }} }}");
        assert!(reads_only_the_schema_graph(&rinf_query, Some(rinf)));
        assert!(!reads_only_the_schema_graph(
            &rinf_query,
            Some(SCHEMA_GRAPH)
        ));
    }

    /// `GRAPH ?g` is a question about the datamodel only while it can bind
    /// nothing else. Once the dataset serves a data graph the variable ranges
    /// over records too, so a query that reads only through it is not
    /// schema-only -- and the schema graphs a query can read are the ones it
    /// names, every one of them for the variable.
    #[test]
    fn a_graph_variable_is_schema_only_until_a_data_graph_is_served() {
        use linkml_runtime::schema_rdf::TypeInference;
        let schema_view = test_schema_view();
        let only_schema = crate::sparql_dataset::dataset_with(
            linkml_runtime::schema_rdf::TypeInference::ASSERTED,
            &[],
            &[(SCHEMA_GRAPH, TypeInference::ASSERTED)],
        );
        let with_data = crate::sparql_dataset::dataset_with(
            TypeInference::ASSERTED,
            &[("urn:graph:inferred", TypeInference::IS_A)],
            &[
                (SCHEMA_GRAPH, TypeInference::ASSERTED),
                ("urn:graph:schema-inferred", TypeInference::IS_A),
            ],
        );
        let variable = "SELECT ?c WHERE { GRAPH ?g { ?c ?p ?o } }";
        assert!(super::reads_only_the_schema_graph(
            variable,
            &schema_view,
            &only_schema
        ));
        assert!(!super::reads_only_the_schema_graph(
            variable,
            &schema_view,
            &with_data
        ));
        // A data graph is no schema graph, by name.
        assert!(!super::reads_only_the_schema_graph(
            "SELECT ?c WHERE { GRAPH <urn:graph:inferred> { ?c ?p ?o } }",
            &schema_view,
            &with_data
        ));
        // A `FROM` makes the default graph one.
        assert!(super::reads_only_the_schema_graph(
            &format!("SELECT ?c FROM <{SCHEMA_GRAPH}> WHERE {{ ?c ?p ?o }}"),
            &schema_view,
            &with_data
        ));

        let read = |query: &str| -> Vec<String> {
            super::schema_graphs_read(
                &crate::sparql_scoper::parse_query(query, Some(&schema_view)).unwrap(),
                &with_data,
            )
            .into_iter()
            .map(|(iri, _)| iri)
            .collect()
        };
        assert!(read("SELECT ?s WHERE { ?s ?p ?o }").is_empty());
        assert_eq!(
            read(&format!(
                "SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} }}"
            )),
            vec![SCHEMA_GRAPH.to_owned()]
        );
        assert_eq!(
            read(&format!(
                "SELECT ?c FROM NAMED <{SCHEMA_GRAPH}> WHERE {{ ?c ?p ?o }}"
            )),
            vec![SCHEMA_GRAPH.to_owned()]
        );
        assert_eq!(read(variable).len(), 2, "a variable can bind either");
    }

    /// No schema graph configured: nothing reads only it, not even a query
    /// naming a variable graph.
    #[test]
    fn without_a_configured_schema_graph_nothing_is_schema_only() {
        let schema = format!("SELECT ?c WHERE {{ GRAPH <{SCHEMA_GRAPH}> {{ ?c ?p ?o }} }}");
        assert!(!reads_only_the_schema_graph(&schema, None));
        assert!(!reads_only_the_schema_graph(
            "SELECT ?c WHERE { GRAPH ?g { ?c ?p ?o } }",
            None
        ));
    }
}
