//! **Materialisation**: evaluating a subplan now, and replacing it in the plan
//! with the relation it denotes.
//!
//! # What a pass is
//!
//! A *materialisation pass* is two things and nothing else:
//!
//! * a **criterion** — which subplans this pass can evaluate;
//! * a **dataset** — what it evaluates them against.
//!
//! Everything else is shared and lives here: the precondition every criterion
//! shares ([`is_an_evaluable_region`]), finding the maximal subplan that
//! qualifies, writing it back as a query, running it, and swapping it into the
//! plan as a [`PlanOp::Values`]. A pass supplies the two answers and inherits
//! the rest, which is what makes a second pass an implementation of
//! [`Materialisation`] rather than an edit to the first.
//!
//! [`SchemaGraphMaterialisation`] is the first instance. It is not the only
//! shape there is: a subplan built only from `VALUES` blocks depends on no
//! dataset at all and can be materialised the same way, which is what
//! `a_second_pass_needs_no_edit_to_the_first` runs.
//!
//! # `PlanOp::Values` is the interface
//!
//! What a materialisation produces is an ordinary inline table, and that is
//! deliberate. Nothing downstream knows a materialisation happened: the rules
//! that turn a relation into a narrower fetch — `values_becomes_filter` and
//! `values_narrow_the_joined_scan` — consume a `Values` whether the client
//! wrote it, the schema produced it, or a pass nobody has written yet did.
//!
//! # It is a fixpoint, not a pipeline
//!
//! A pass is an ordinary rule in [`crate::sparql_rules::refine`]'s loop, so a
//! materialisation can **enable another one** — replacing a subplan with a
//! `Values` makes it read nothing, so a larger region around it can become
//! closed and qualify in the next round — and a resolution can enable a
//! materialisation, and the other way round.
//!
//! **Termination.** Each materialisation replaces a subtree of *n* nodes with
//! one, and never fires on a node that is already a `Values`, so it can happen
//! at most once per node in the plan. Resolution adds a node per (relation,
//! join variable) pair and refuses to add one twice
//! (`values_narrow_the_joined_scan`'s `already_constrained`), so it is bounded
//! by the same count. `refine`'s round limit is the backstop, not the argument.
//!
//! **Order does not matter.** Two subplans that qualify independently are
//! disjoint — [`subtree_is_private`] is what says so — and replacing a subplan
//! by the relation it denotes is an equivalence, so doing either first leaves
//! the same plan.
//!
//! **A cascade is permitted, not reachable.** Both criteria that exist today
//! treat a `Values` as reading nothing, so a region containing a materialised
//! one already qualified before it was materialised. A pass that does not look
//! through a relation would cascade, and nothing here would change for it to.
//!
//! # Why the criterion is the pass's and the structure is not
//!
//! [`SchemaGraphMaterialisation`]'s criterion is:
//!
//! > **it reads only the schema graph.**
//!
//! A property computed on the plan, not a list of query shapes: a shape nobody
//! has thought of yet either satisfies it or does not, and no code is written
//! either way. A different pass has a different criterion and the same
//! machinery; what they share is the *shape* of the claim — **this subplan can
//! be evaluated now** — which is what [`Materialisation::qualifies`] names, and
//! the conditions that hold of every pass, which [`is_an_evaluable_region`] and
//! [`materialisable_root`] ask so that no criterion has to.
//!
//! # The case it exists for
//!
//! ```sparql
//! SELECT ?s ?code WHERE {
//!   ?s a asset360:Signal ; asset360:signalType ?t .
//!   GRAPH <…/schema> { ?t skos:notation ?code }
//!   FILTER(CONTAINS(?code, "GS"))
//! }
//! ```
//!
//! The only selective predicate is on the schema side, so the scan has nothing
//! to narrow with and the whole class is fetched — past `MAX_RESULT_ROWS`, so
//! the query is refused. Evaluating the predicate over the enum's permissible
//! values instead gives the scan a condition. See doc 28g for the rest.
//!
//! # Two things follow from replacement
//!
//! **Replacement is context-free.** Substituting a subplan by the relation it
//! denotes is an equivalence under SPARQL's bottom-up semantics, and an
//! equivalence holds wherever the subplan sits: under an `OPTIONAL`, inside a
//! `MINUS`, inside `NOT EXISTS`, in one arm of a `UNION`. None of those is a
//! case anything here handles, because none of them is a case.
//!
//! **A correlated variable is not a dependency.** The subplan above mentions
//! `?t`, which the instance side also binds. Bottom-up, that is not a
//! dependency: the subplan is evaluated on its own and joined afterwards. So
//! evaluating it standalone and replacing it with *all* of its solutions is
//! exactly correct, and the join is what narrows. A *free* variable is a
//! dependency, and that is [`no_free_variables`]'s.
//!
//! # What is genuinely out, and why none of it is a query shape
//!
//! 1. **A blank node among the results.** [`PlanOp::Values`] rows are ground
//!    terms and a blank node is not one. Dropping it would shrink the relation,
//!    so the subplan is left alone.
//! 2. **A positive `EXISTS` inside a filter expression in the subplan.**
//!    [`crate::sparql_refine::Expr::Opaque`] keeps it as its *rendering*, so
//!    the subplan cannot be written back as a query to evaluate.
//!    (`FILTER NOT EXISTS` is fine: it is already `PlanOp::AntiJoin`.)
//! 3. **More rows than [`MAX_MATERIALISED_ROWS`].** A cost policy.
//!
//! All three are about representability or cost. There is no fourth kind.

use std::cell::OnceCell;

use linkml_schemaview::schemaview::SchemaView;
use oxigraph::model::Term as OxTerm;
use oxigraph::sparql::{QueryResults, SparqlEvaluator};
use oxigraph::store::Store;
use spargebra::Query;
use spargebra::algebra::{Expression, GraphPattern, OrderExpression};
use spargebra::term::{GroundTerm, NamedNodePattern, Variable};

use crate::sparql_dataset::DatasetSpec;
use crate::sparql_refine::{NodeId, Plan, PlanOp};

/// A relation, as the pair a [`PlanOp::Values`] holds: its columns, and its
/// rows in that column order.
pub type Relation = (Vec<Variable>, Vec<Vec<Option<GroundTerm>>>);

/// The most rows this will materialise into a plan node.
///
/// An enum is single digits to low hundreds of values, which is the case this
/// exists for. Past this the node stops being a narrowing and starts being a
/// second scan written out longhand, so the subplan keeps the behaviour it has
/// today.
pub const MAX_MATERIALISED_ROWS: usize = 500;

// ---------------------------------------------------------------------------
// What a pass supplies
// ---------------------------------------------------------------------------

/// One materialisation pass: a criterion, and a dataset to evaluate against.
///
/// Implementing this is the whole of adding a pass. The maximal-subplan search,
/// the write-back, the evaluation, the row cap and the replacement are
/// [`materialisable_root`]'s and [`materialise`]'s, and they do not know which
/// pass they are serving.
pub trait Materialisation {
    /// Stable name, for the log a reader checks a plan against.
    fn name(&self) -> &'static str;

    /// **Can this subplan be evaluated now?**
    ///
    /// The pass's whole judgement, and it should be a *property* of the plan
    /// rather than a list of query shapes — see
    /// [`SchemaGraphMaterialisation`]'s, which is "depends on nothing outside
    /// the schema". A criterion stated as a property answers for a shape nobody
    /// has thought of yet; a criterion stated as a list does not.
    ///
    /// It does not need to check that the node emits solutions, that it is not
    /// already a relation, or that its subtree is private to it. Those are
    /// conditions for replacing *any* subplan with a relation, so they are
    /// asked once, in [`materialisable_root`].
    fn qualifies(&self, plan: &Plan, node: NodeId) -> bool;

    /// What to evaluate against, or `None` when the pass cannot answer right
    /// now — a store it failed to build, say. `None` leaves the plan untouched.
    ///
    /// A pass over subplans that read nothing at all would return an empty
    /// store here, not `None`: "nothing to read" is a dataset, and "I cannot
    /// answer" is not.
    fn dataset(&self) -> Option<&Store>;
}

// ---------------------------------------------------------------------------
// The schema graph's criterion
// ---------------------------------------------------------------------------

/// Whether this subplan depends on nothing outside the schema graph.
///
/// `dataset` says which graphs are the schema's -- a parameter and never a
/// constant, see [`crate::sparql_schema_graph`]. Data-graph `GRAPH` nodes are
/// not in a plan at all (the naive plan dissolves them into each `Match`'s
/// inference), so a `Graph` node here is the schema graph, a variable, or a graph
/// the endpoint does not serve.
///
/// The walk carries one bit of context, *which graph a read would read from*,
/// because that is the only thing a `GRAPH` node changes about the nodes below
/// it. Everything that is not a read inherits the answer from its inputs, which
/// is why a node kind added later needs no entry here unless it reads.
pub(crate) fn schema_only(plan: &Plan, node: NodeId, dataset: &DatasetSpec) -> bool {
    fn walk(plan: &Plan, node: NodeId, in_schema_graph: bool, dataset: &DatasetSpec) -> bool {
        match &plan.nodes[node].op {
            // A read: schema-only exactly when it reads the schema graph.
            PlanOp::Match { .. } | PlanOp::Path { .. } => in_schema_graph,
            // A `GRAPH` decides what its whole subtree reads, so it replaces
            // the context rather than inheriting it. A nested one naming
            // something else takes its subtree back out of the schema.
            PlanOp::Graph { input, name } => {
                walk(plan, *input, names_a_schema_graph(name, dataset), dataset)
            }
            // Somebody else's dataset.
            PlanOp::Service { .. } => false,
            // Instance reads by construction: a rule builds one from triple
            // patterns in the default graph.
            PlanOp::Scan { .. } | PlanOp::Unnest { .. } => false,
            // Read nothing, so they depend on nothing.
            PlanOp::Values { .. } | PlanOp::Unit => true,
            other => other
                .inputs()
                .iter()
                .all(|input| walk(plan, *input, in_schema_graph, dataset)),
        }
    }
    walk(plan, node, false, dataset)
}

/// Whether every variable the subplan *uses* is one it also binds.
///
/// **Every pass's, not this one's**, which is why it is asked in
/// [`is_an_evaluable_region`] rather than inside a criterion. A `FILTER` naming
/// a variable nothing below it binds is a dependency on whatever does bind it —
/// evaluating the subplan on its own would evaluate that filter against an
/// unbound variable, which in SPARQL is an error, which excludes the solution.
/// The relation would come back empty and the plan would answer nothing for a
/// query that has an answer. That argument mentions no criterion, so no
/// criterion should have to restate it.
///
/// Checked per node rather than per subplan: a node's expressions may only name
/// what its own inputs bind, which is the same statement one level at a time.
fn no_free_variables(plan: &Plan, node: NodeId) -> bool {
    subtree(plan, node).into_iter().all(|id| {
        // **Definitely bound, not merely in scope**, for the reason
        // `sink_filter_into_an_evaluable_side` needs the same distinction. A
        // variable that is in scope below this node but unbound in some of its
        // solutions -- an `UNDEF` column, an `OPTIONAL`'s right side, a
        // `UNION` arm that does not mention it -- is still a dependency on
        // whatever binds it: the join above the region is what supplies the
        // value, and evaluating the region on its own evaluates the expression
        // against an unbound variable instead. That excludes solutions the
        // query has, which is the same lost-answer shape one level up.
        let bound: Vec<String> = plan.nodes[id]
            .op
            .inputs()
            .iter()
            .flat_map(|input| plan.definitely_bound_of(*input))
            .collect();
        expressions_of(&plan.nodes[id].op)
            .into_iter()
            .flat_map(crate::sparql_refine::variables_used)
            .all(|used| bound.contains(&used))
    })
}

/// Every expression a node carries. One place, so a node kind that grows an
/// expression is a compile error here rather than a silent gap.
fn expressions_of(op: &PlanOp) -> Vec<&crate::sparql_refine::Expr> {
    match op {
        PlanOp::Filter { condition, .. } => vec![condition],
        PlanOp::Bind { expr, .. } => vec![expr],
        PlanOp::LeftJoin { condition, .. } => condition.iter().collect(),
        PlanOp::Group { having, .. } => having.iter().collect(),
        PlanOp::Sort { terms, .. } => terms.iter().map(|term| &term.expr).collect(),
        PlanOp::Unit
        | PlanOp::Match { .. }
        | PlanOp::Path { .. }
        | PlanOp::Values { .. }
        | PlanOp::Join { .. }
        | PlanOp::AntiJoin { .. }
        | PlanOp::Union { .. }
        | PlanOp::Minus { .. }
        | PlanOp::Distinct { .. }
        | PlanOp::Reduced { .. }
        | PlanOp::Slice { .. }
        | PlanOp::Project { .. }
        | PlanOp::SubSelect { .. }
        | PlanOp::Graph { .. }
        | PlanOp::Service { .. }
        | PlanOp::Scan { .. }
        | PlanOp::Unnest { .. }
        | PlanOp::Construct { .. }
        | PlanOp::Describe { .. }
        | PlanOp::Number { .. }
        | PlanOp::Ask { .. } => Vec::new(),
    }
}

/// Replace the subplan rooted at `root` with one node.
///
/// The new node claims every obligation the subplan claimed, which is what it
/// is: those triples and filters are the question its rows answer.
pub fn replace_subtree(plan: &mut Plan, root: NodeId, op: PlanOp) {
    let inside = subtree(plan, root);
    let mut discharges: Vec<crate::sparql_plan::ObligationId> = Vec::new();
    for id in &inside {
        discharges.extend(plan.nodes[*id].discharges.iter().copied());
    }
    discharges.sort_unstable();
    let replacement = crate::sparql_refine::Node::engine(op, discharges);

    let mut nodes = Vec::with_capacity(plan.nodes.len());
    let mut remap: Vec<Option<NodeId>> = vec![None; plan.nodes.len()];
    for (old, node) in plan.nodes.iter().enumerate() {
        if old == root {
            nodes.push(replacement.clone());
        } else if inside.contains(&old) {
            continue;
        } else {
            nodes.push(node.clone());
        }
        remap[old] = Some(nodes.len() - 1);
    }
    for node in &mut nodes {
        node.op
            .map_inputs(|input| remap[input].expect("inputs precede their node"));
    }
    // The nodes inside the subtree are retired to the replacement: it is what
    // took their work over.
    let replaced_at = remap[root];
    for id in &inside {
        if *id != root {
            remap[*id] = replaced_at;
        }
    }
    plan.rebuild(nodes, &remap);
}

/// Whether a `PlanOp::Graph`'s name reads the schema graph.
///
/// The name is `NamedNodePattern::to_string()` — `<iri>` for a constant, `?g`
/// for a variable (see the naive plan's `Graph` arm).
///
/// **A variable counts only while the dataset serves no data graph**, and
/// that rests on a dataset invariant rather than on optimism: with no named
/// graph holding records, the named graphs are the schema graphs and the
/// instances live in the default graph, which `GRAPH` never reaches (see
/// [`crate::sparql_schema_graph`]). So `GRAPH ?g { … }` can only bind `?g` to a
/// schema graph, and the probe's store is shaped the same way. Once a data
/// graph is served, `?g` ranges over it too, a probe over the schema store
/// alone would answer for a fraction of the graphs, and the variable no longer
/// counts ([`DatasetSpec::graph_variable_is_schema_only`]).
fn names_a_schema_graph(name: &str, dataset: &DatasetSpec) -> bool {
    if name.starts_with('?') {
        return dataset.has_schema_graph() && dataset.graph_variable_is_schema_only();
    }
    name.strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|iri| dataset.schema_inference(iri).is_some())
}

/// **Whether this subplan is a region `pass` can evaluate.**
///
/// The pass's [`Materialisation::qualifies`] *and* the precondition every
/// criterion shares: no free variable. Anything asking "can this pass evaluate
/// that subplan" asks this and not `qualifies` directly — the search here, and
/// `sink_filter_into_an_evaluable_side`, which is outside this module.
///
/// This is what makes the "a pass is a criterion and a dataset" claim true
/// outside this file: a criterion written elsewhere states what its pass reads
/// and nothing else, because everything that is true of *every* pass is asked
/// here.
pub fn is_an_evaluable_region(plan: &Plan, node: NodeId, pass: &dyn Materialisation) -> bool {
    pass.qualifies(plan, node)
        && no_free_variables(plan, node)
        && every_expression_evaluates_the_same_out_of_context(plan, node)
}

/// Whether every expression in the subplan would give the same answer when
/// evaluated out of its place in the query.
///
/// **The second half of the eligibility contract, and every pass's.** A
/// criterion says *what a subplan reads*; this says *whether evaluating it
/// early is the same as evaluating it where it stands*. The asset360 review
/// reproduced two wrong answers from asking only the first --
/// `RAND`/`STRUUID` (finding 2) and a fully deterministic `IRI("foo")` under a
/// `BASE` (finding 9) -- and the second is why the property is
/// [`Expr::evaluates_the_same_out_of_context`] rather than determinism.
///
/// **This is a refusal and not a repair.** There are two sound alternatives
/// and neither is available here yet: carry the materialised bindings into
/// execution so the expression is evaluated exactly once, which needs the
/// refined plan to reach the runtime (finding 5); or carry the whole
/// evaluation context -- base IRI, dataset, active graph -- into the
/// reconstructed query, which needs the plan to hold it (finding 4). Until one
/// of those exists, a subplan this cannot vouch for keeps the behaviour it had
/// before any of this.
fn every_expression_evaluates_the_same_out_of_context(plan: &Plan, node: NodeId) -> bool {
    subtree(plan, node).into_iter().all(|id| {
        expressions_of(&plan.nodes[id].op)
            .into_iter()
            .all(crate::sparql_refine::Expr::evaluates_the_same_out_of_context)
            // An aggregate carries an expression of its own, and
            // `expressions_of` does not reach it.
            && match &plan.nodes[id].op {
                PlanOp::Group { measures, .. } => measures
                    .iter()
                    .all(|measure| aggregate_evaluates_the_same_out_of_context(&measure.aggregate)),
                _ => true,
            }
    })
}

/// Whether an aggregate's inner expression may be evaluated out of context.
///
/// `COUNT(*)` has no expression, so it is; everything else is exactly as
/// repeatable as what it aggregates. A variant this does not know declines,
/// which leaves the plan as it was.
fn aggregate_evaluates_the_same_out_of_context(
    aggregate: &spargebra::algebra::AggregateExpression,
) -> bool {
    use spargebra::algebra::AggregateExpression as Agg;
    let inner = match aggregate {
        Agg::CountSolutions { .. } => return true,
        Agg::FunctionCall { expr, .. } => expr,
    };
    crate::sparql_refine::Expr::from(inner).evaluates_the_same_out_of_context()
}

/// The root of a maximal subplan this pass can evaluate, if there is one.
///
/// *Maximal* because a subplan's consumer, if it also qualifies, is a bigger
/// subplan with the same answer and one fewer join to leave behind.
///
/// Three conditions here are **every** pass's, which is why they are not
/// [`Materialisation::qualifies`]'s to repeat:
///
/// * the node is not already a [`PlanOp::Values`] — it is its own answer, and
///   replacing it with itself would never reach a fixpoint;
/// * it emits solutions, since a relation cannot replace a boolean or a graph;
/// * its subtree is private to it, or it is not a subtree to lift out.
pub fn materialisable_root(plan: &Plan, pass: &dyn Materialisation) -> Option<NodeId> {
    (0..plan.nodes.len()).rev().find(|&node| {
        !matches!(plan.nodes[node].op, PlanOp::Values { .. })
            // A region already placed in SQL is a relation the statement
            // joins (a constant table M1 lowered, with its barrier):
            // re-evaluating it would hand the engine back what SQL holds.
            && subtree(plan, node)
                .iter()
                .all(|id| plan.nodes[*id].executor == crate::sparql_refine::Executor::Engine)
            // And a region that is only barriers over a table already *is*
            // the relation it would evaluate to: nothing to evaluate.
            && !is_a_table_already(plan, node)
            && plan.nodes[node].output == crate::sparql_refine::OutputKind::Solutions
            && is_an_evaluable_region(plan, node, pass)
            && is_the_top_of_its_region(plan, node, pass)
            && subtree_is_private(plan, node)
            && nothing_is_still_sinking_into_it(plan, node)
    })
}

/// Whether the subtree at `node` is a `Values` under nothing but
/// `OPTIONAL`-body barriers: already the relation evaluation would produce.
fn is_a_table_already(plan: &Plan, node: NodeId) -> bool {
    match &plan.nodes[node].op {
        PlanOp::Values { .. } => true,
        PlanOp::SubSelect {
            input,
            domain: None,
            ..
        } => is_a_table_already(plan, *input),
        _ => false,
    }
}

/// Whether a filter above this subplan is still on its way *into* it.
///
/// A filter that reads only what the subplan binds belongs inside it — that is
/// what `sink_filter_into_an_evaluable_side` is for — and evaluating the
/// subplan before it arrives gives an answer that is correct and useless: the
/// region without its own predicate is the whole datamodel, which materialises
/// into a relation that narrows nothing.
///
/// Both rules live in the same fixpoint and there is no ordering between them
/// to rely on, so this is asked of the plan rather than of the rule set: wait
/// while a filter that could still land here has not.
///
/// **"Could still" is the load-bearing word.** The gate asks whether the sink
/// rule can still move the filter here, not merely whether such a filter
/// exists — a filter separated from the region by a `LeftJoin`, a `Union` arm
/// or a `Minus` will never sink through it, and waiting for it would block the
/// region for the life of the plan. See
/// `a_filter_that_can_never_sink_does_not_block_the_region`: the worst that
/// costs is a region materialised without its predicate,
/// which is a relation that narrows nothing — a missed optimisation, never a
/// wrong answer and never a hang, since a blocked region simply leaves the plan
/// as it was and the fixpoint is reached regardless.
fn nothing_is_still_sinking_into_it(plan: &Plan, node: NodeId) -> bool {
    // The same predicate the sink rule applies, and it has to be the same one:
    // predicting that rule's route with a *wider* set would wait for a filter
    // the rule will now never move, which leaves the region unmaterialised for
    // the life of the plan. Costs a missed narrowing, never a wrong answer --
    // but there is no reason to pay it.
    let bound = plan.definitely_bound_of(node);
    let inside = subtree(plan, node);
    !plan.nodes.iter().enumerate().any(|(id, above)| {
        let PlanOp::Filter { condition, .. } = &above.op else {
            return false;
        };
        // A filter that has already arrived is part of the subplan, not
        // something still on its way into it.
        if inside.contains(&id) || !plan.feeds(node, id) {
            return false;
        }
        let used = crate::sparql_refine::variables_used(condition);
        !used.is_empty()
            && used.iter().all(|name| bound.contains(name))
            && can_still_sink_into(plan, id, node)
    })
}

/// Whether `sink_filter_into_an_evaluable_side` still has a route from this
/// filter into this region.
///
/// The same route that rule takes, asked of the plan: commute down past the
/// other filters of the group, require a `Join`, and descend the tree of inner
/// joins. Anything else between the two — a `LeftJoin`, a `Union` arm, a
/// `Minus` — is a barrier the sink refuses to cross, so a filter behind one is
/// not on its way anywhere and this region is not waiting for it.
fn can_still_sink_into(plan: &Plan, filter: NodeId, node: NodeId) -> bool {
    let PlanOp::Filter { input, .. } = plan.nodes[filter].op else {
        return false;
    };
    let mut below = input;
    while let PlanOp::Filter { input: next, .. } = plan.nodes[below].op {
        below = next;
    }
    let mut frontier = vec![below];
    while let Some(current) = frontier.pop() {
        let PlanOp::Join { left, right, .. } = plan.nodes[current].op else {
            continue;
        };
        for side in [left, right] {
            if side == node {
                return true;
            }
            frontier.push(side);
        }
    }
    false
}

/// Whether no consumer of this node also qualifies — i.e. this node is the top
/// of its region.
fn is_the_top_of_its_region(plan: &Plan, node: NodeId, pass: &dyn Materialisation) -> bool {
    !plan.nodes.iter().enumerate().any(|(id, other)| {
        other.op.inputs().contains(&node) && is_an_evaluable_region(plan, id, pass)
    })
}

/// Whether every node below `root` feeds `root` and nothing else.
///
/// A naive plan is a tree, so this holds; it is checked rather than assumed
/// because lifting a shared node out would silently drop the other consumer's
/// input.
fn subtree_is_private(plan: &Plan, root: NodeId) -> bool {
    let inside = subtree(plan, root);
    plan.nodes.iter().enumerate().all(|(id, node)| {
        // Reading the root is what a consumer is supposed to do -- it will read
        // the replacement instead. Reading anything *below* the root from
        // outside is what makes the subtree not a subtree, and lifting it out
        // would leave that reader without an input.
        inside.contains(&id)
            || !node
                .op
                .inputs()
                .iter()
                .any(|input| *input != root && inside.contains(input))
    })
}

/// Every node reachable from `root` through inputs, `root` included.
fn subtree(plan: &Plan, root: NodeId) -> Vec<NodeId> {
    let mut out = vec![root];
    let mut index = 0;
    while index < out.len() {
        for input in plan.nodes[out[index]].op.inputs() {
            if !out.contains(&input) {
                out.push(input);
            }
        }
        index += 1;
    }
    out
}

// ---------------------------------------------------------------------------
// Writing a subplan back as a query
// ---------------------------------------------------------------------------

/// The graph pattern this subplan is, so it can be evaluated.
///
/// The inverse of the naive plan's own walk, and partial in the one place
/// [`crate::sparql_refine::Expr::try_as_expression`] is: a filter whose
/// expression survives only as its rendering cannot be written back. Every
/// other node kind is a pattern this rebuilds exactly.
pub fn pattern_of(plan: &Plan, node: NodeId) -> Option<GraphPattern> {
    let child = |id: &NodeId| pattern_of(plan, *id).map(Box::new);
    Some(match &plan.nodes[node].op {
        PlanOp::Unit => GraphPattern::Bgp {
            patterns: Vec::new(),
        },
        PlanOp::Match { pattern, .. } => GraphPattern::Bgp {
            patterns: vec![(**pattern).clone()],
        },
        PlanOp::Path {
            subject,
            path,
            object,
        } => GraphPattern::Path {
            subject: subject.clone(),
            path: (**path).clone(),
            object: object.clone(),
        },
        PlanOp::Values { variables, rows } => GraphPattern::Values {
            variables: variables.clone(),
            bindings: rows.clone(),
        },
        PlanOp::Join { left, right, .. } => GraphPattern::Join {
            left: child(left)?,
            right: child(right)?,
        },
        PlanOp::LeftJoin {
            left,
            right,
            condition,
            witness,
            ..
        } => GraphPattern::LeftJoin {
            left: child(left)?,
            right: match witness {
                Some(witness) => {
                    Box::new(crate::sparql_algebra::with_witness(*child(right)?, witness))
                }
                None => child(right)?,
            },
            expression: match condition {
                Some(condition) => Some(condition.try_as_expression()?),
                None => None,
            },
        },
        // `NOT EXISTS` is a filter, not a difference: `MINUS` and `NOT EXISTS`
        // disagree when the two sides share no variable, so writing this back
        // as a `Minus` would be a different question.
        PlanOp::AntiJoin { left, right, .. } => GraphPattern::Filter {
            expr: Expression::Not(Box::new(Expression::Exists(child(right)?))),
            inner: child(left)?,
        },
        PlanOp::Union { left, right } => GraphPattern::Union {
            left: child(left)?,
            right: child(right)?,
        },
        PlanOp::Minus { left, right } => GraphPattern::Minus {
            left: child(left)?,
            right: child(right)?,
        },
        PlanOp::Filter { input, condition } => GraphPattern::Filter {
            expr: condition.try_as_expression()?,
            inner: child(input)?,
        },
        PlanOp::Bind { input, var, expr } => GraphPattern::Extend {
            inner: child(input)?,
            variable: Variable::new_unchecked(var.clone()),
            expression: expr.try_as_expression()?,
        },
        PlanOp::Group {
            input,
            keys,
            measures,
            having,
        } => {
            let mut pattern = GraphPattern::Group {
                inner: child(input)?,
                variables: keys
                    .iter()
                    .map(|k| Variable::new_unchecked(k.clone()))
                    .collect(),
                aggregates: measures
                    .iter()
                    .map(|m| (Variable::new_unchecked(m.var.clone()), m.aggregate.clone()))
                    .collect(),
            };
            // `HAVING` is a filter over the grouped rows, which is what it was
            // before the grouping rule moved it in.
            for condition in having {
                pattern = GraphPattern::Filter {
                    expr: condition.try_as_expression()?,
                    inner: Box::new(pattern),
                };
            }
            pattern
        }
        PlanOp::Sort { input, terms, .. } => GraphPattern::OrderBy {
            inner: child(input)?,
            expression: terms
                .iter()
                .map(|term| {
                    let expr = term.expr.try_as_expression()?;
                    Some(if term.desc {
                        OrderExpression::Desc(expr)
                    } else {
                        OrderExpression::Asc(expr)
                    })
                })
                .collect::<Option<Vec<_>>>()?,
        },
        PlanOp::Distinct { input } => GraphPattern::Distinct {
            inner: child(input)?,
        },
        PlanOp::Reduced { input } => GraphPattern::Reduced {
            inner: child(input)?,
        },
        PlanOp::Slice {
            input,
            limit,
            offset,
        } => GraphPattern::Slice {
            inner: child(input)?,
            start: *offset,
            length: *limit,
        },
        PlanOp::Project { input, vars } | PlanOp::SubSelect { input, vars, .. } => {
            GraphPattern::Project {
                inner: child(input)?,
                variables: vars
                    .iter()
                    .map(|v| Variable::new_unchecked(v.clone()))
                    .collect(),
            }
        }
        PlanOp::Graph { input, name } => GraphPattern::Graph {
            name: graph_name(name)?,
            inner: child(input)?,
        },
        // A scan or an unnest is never inside a schema-only subplan, and the
        // three query forms are roots whose output is not a relation — both
        // are refused by `materialisable_root` before this is reached, and refused
        // again here rather than approximated.
        PlanOp::Service { .. }
        | PlanOp::Scan { .. }
        | PlanOp::Unnest { .. }
        | PlanOp::Number { .. }
        | PlanOp::Construct { .. }
        | PlanOp::Describe { .. }
        | PlanOp::Ask { .. } => return None,
    })
}

/// A `PlanOp::Graph`'s name, back as the pattern it was rendered from.
fn graph_name(name: &str) -> Option<NamedNodePattern> {
    match name.strip_prefix('?') {
        Some(variable) => Some(NamedNodePattern::Variable(Variable::new(variable).ok()?)),
        None => {
            let iri = name.strip_prefix('<')?.strip_suffix('>')?;
            Some(NamedNodePattern::NamedNode(
                spargebra::term::NamedNode::new(iri).ok()?,
            ))
        }
    }
}

// ---------------------------------------------------------------------------
// Evaluating one
// ---------------------------------------------------------------------------

/// The one materialisation pass this change adds: evaluate what depends on
/// nothing but the datamodel.
///
/// Its criterion is [`schema_only`]; its dataset is the datamodel as quads, in
/// the one named graph this endpoint serves it in — the same shape the engine
/// leg loads, so a probe answers what the engine would answer.
///
/// The store is built lazily and once. A plan with no `GRAPH` node naming the
/// schema graph never asks, so the overwhelming majority of requests pay
/// nothing; a plan that does asks once, however many subplans it has.
pub struct SchemaGraphMaterialisation<'a> {
    schema_view: &'a SchemaView,
    dataset: &'a DatasetSpec,
    store: OnceCell<Option<Store>>,
}

impl<'a> SchemaGraphMaterialisation<'a> {
    pub fn new(schema_view: &'a SchemaView, dataset: &'a DatasetSpec) -> Self {
        Self {
            schema_view,
            dataset,
            store: OnceCell::new(),
        }
    }
}

impl Materialisation for SchemaGraphMaterialisation<'_> {
    fn name(&self) -> &'static str {
        "schema_graph"
    }

    fn qualifies(&self, plan: &Plan, node: NodeId) -> bool {
        schema_only(plan, node, self.dataset)
    }

    fn dataset(&self) -> Option<&Store> {
        self.store
            .get_or_init(|| {
                // Every schema graph the dataset serves, each in its own
                // named graph under its own inference: the shape the engine leg
                // loads, so a probe answers what the engine would answer. The
                // planner hands this the dataset *as the query reads it*
                // ([`DatasetSpec::read_by`]), so that is the graphs it can
                // reach and no others; one build per inference.
                let store = Store::new().ok()?;
                let quads = crate::sparql_schema_graph::SchemaGraph::quads_of_graphs(
                    self.schema_view,
                    self.dataset.schema_graphs(),
                )
                .ok()?;
                for quad in &quads {
                    store.insert(quad).ok()?;
                }
                Some(store)
            })
            .as_ref()
    }
}

/// The relation a subplan denotes, as the variables and rows a
/// [`PlanOp::Values`] holds.
///
/// Shared by every pass: the write-back, the evaluation, the blank-node refusal
/// and the row cap are properties of *replacing a subplan with a relation*, not
/// of any one criterion.
///
/// `None` when the subplan cannot be written back as a query, when the pass has
/// no dataset to answer against, when a solution carries a blank node, or when
/// there are more rows than [`MAX_MATERIALISED_ROWS`] — each of which leaves
/// the plan exactly as it was.
///
/// Duplicate rows are **kept**. SPARQL solutions are a bag and so is a `VALUES`
/// block; folding duplicates away here would change a count.
pub fn materialise(plan: &Plan, root: NodeId, pass: &dyn Materialisation) -> Option<Relation> {
    let pattern = pattern_of(plan, root)?;
    let mut variables: Vec<Variable> = Vec::new();
    pattern.on_in_scope_variable(|variable| {
        if !variables.contains(variable) {
            variables.push(variable.clone());
        }
    });
    if variables.is_empty() {
        // Nothing to bind, so nothing a relation can say that the plan does
        // not already say.
        return None;
    }
    variables.sort_by(|left, right| left.as_str().cmp(right.as_str()));

    let query = Query::Select {
        dataset: None,
        pattern: GraphPattern::Project {
            inner: Box::new(pattern),
            variables: variables.clone(),
        },
        base_iri: None,
    };
    let QueryResults::Solutions(solutions) = SparqlEvaluator::new()
        .for_query(query)
        .on_store(pass.dataset()?)
        .execute()
        .ok()?
    else {
        return None;
    };

    let mut rows: Vec<Vec<Option<GroundTerm>>> = Vec::new();
    for solution in solutions {
        let solution = solution.ok()?;
        let mut row = Vec::with_capacity(variables.len());
        for variable in &variables {
            row.push(match solution.get(variable.as_str()) {
                Some(term) => Some(ground(term)?),
                None => None,
            });
        }
        rows.push(row);
        if rows.len() > MAX_MATERIALISED_ROWS {
            return None;
        }
    }
    // A bag, so sorting changes nothing about what it denotes -- and it makes
    // the node a reader and a test can rely on, where the evaluator's solution
    // order is not something to rely on.
    rows.sort_by_key(|row| {
        row.iter()
            .map(|cell| match cell {
                Some(term) => term.to_string(),
                None => String::new(),
            })
            .collect::<Vec<_>>()
    });
    Some((variables, rows))
}

/// A solution term as a `VALUES` cell. `None` for a blank node, which a
/// `VALUES` cannot write — and which must not simply be skipped, since that
/// would shrink the relation.
fn ground(term: &OxTerm) -> Option<GroundTerm> {
    match term {
        OxTerm::NamedNode(node) => Some(GroundTerm::NamedNode(node.clone())),
        OxTerm::Literal(literal) => Some(GroundTerm::Literal(literal.clone())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkml_meta::SchemaDefinition;
    use std::path::Path;

    const SCHEMA_GRAPH: &str = "https://data.infrabel.be/asset360/schema";

    fn asset360_schema_view() -> SchemaView {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("data");
        let mut sv = SchemaView::new();
        for name in ["types.yaml", "rsm.yaml", "eulynx.yaml", "asset360.yaml"] {
            let yaml = std::fs::read_to_string(dir.join(name)).unwrap();
            let deser = serde_yml::Deserializer::from_str(&yaml);
            let schema: SchemaDefinition = serde_path_to_error::deserialize(deser).unwrap();
            sv.add_schema(schema).unwrap();
        }
        sv
    }

    /// The plan the criterion produces for the query of asset360 GitLab issue
    /// #409, read end to end. Three things had to happen, and each is a
    /// separate general rule:
    ///
    /// 1. the `FILTER` sank onto the side that binds `?code`, because SPARQL
    ///    puts a group's filter above the group's join;
    /// 2. the subplan below it depended on nothing outside the schema, so it
    ///    was evaluated and replaced by the one row it denotes;
    /// 3. that relation, joined to the scan, narrowed it.
    ///
    /// The lowered statement is the acceptance criterion: `signalType = 'GSA'`
    /// is the code the column stores, reached from the concept IRI the schema
    /// graph names, over nine permissible values rather than 23,503 rows.
    #[test]
    fn the_schema_side_is_evaluated_and_the_scan_is_narrowed() {
        let plan = plan_for(&format!(
            "SELECT ?s ?code WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
             FILTER(CONTAINS(?code, \"GS\")) }}"
        ));
        assert!(
            plan.contains("filter    signalType = 'GSA'"),
            "the fetch must be narrowed to the code the schema filter permits:\n{plan}"
        );
    }

    /// A request pays for the schema graphs it can read, once per inference. A
    /// dataset serving four (an alias and three inferences) built all four, in
    /// every rule that asks, for a query naming one: ~300 ms each.
    #[test]
    fn a_plan_builds_only_the_schema_graphs_the_query_can_read_once_per_inference() {
        use linkml_runtime::schema_rdf::TypeInference;
        const ALIAS: &str = "https://data.infrabel.be/asset360/schema-alias";
        const INFERRED: &str = "https://data.infrabel.be/asset360/schema-inferred";
        const MIXINS: &str = "https://data.infrabel.be/asset360/schema-mixins";
        let dataset = crate::sparql_dataset::dataset_with(
            TypeInference::ASSERTED,
            &[],
            &[
                (SCHEMA_GRAPH, TypeInference::ASSERTED),
                (ALIAS, TypeInference::ASSERTED),
                (INFERRED, TypeInference::IS_A),
                (MIXINS, TypeInference::IS_A_AND_MIXINS),
            ],
        );
        let sv = asset360_schema_view();
        let builds_for = |graph: &str| {
            let text = query(&format!(
                "SELECT ?s ?code WHERE {{ \
                 ?s a asset360:Signal ; asset360:signalType ?t . \
                 GRAPH {graph} {{ ?t skos:notation ?code }} \
                 FILTER(CONTAINS(?code, \"GS\")) }}"
            ));
            let parsed = crate::sparql_scoper::parse_query(&text, Some(&sv)).unwrap();
            crate::sparql_schema_graph::BUILDS.with(|builds| builds.set(0));
            crate::sparql_plan::plan_query_refined(
                &parsed,
                &sv,
                &dataset,
                crate::sparql_plan::Finishing::Rows,
            )
            .expect("plans");
            crate::sparql_schema_graph::BUILDS.with(|builds| builds.get())
        };
        // One graph named: one build, not four, and not one per rule.
        assert_eq!(builds_for(&format!("<{SCHEMA_GRAPH}>")), 1);
        // `GRAPH ?g` can read all four, which are three inferences.
        assert_eq!(builds_for("?g"), 3);
    }

    /// The same query with no schema graph configured: no rule exists, nothing
    /// is evaluated, and the fetch is what it was before any of this.
    #[test]
    fn without_a_schema_graph_nothing_is_evaluated() {
        let schema_view = asset360_schema_view();
        let plan = crate::sparql_plan::plan_of(
            &query(&format!(
                "SELECT ?s ?code WHERE {{ \
                 ?s a asset360:Signal ; asset360:signalType ?t . \
                 GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
                 FILTER(CONTAINS(?code, \"GS\")) }}"
            )),
            &schema_view,
            crate::sparql_dataset::default_dataset(),
        )
        .expect("the query scopes");
        assert!(
            !format!("{plan}").contains("filter    signalType"),
            "{plan}"
        );
    }

    /// Nothing here is about enums, and nothing about `skos:notation`. The
    /// same shape over `rdfs:label`, and over a *join inside the schema graph*
    /// with no filter at all, narrows the same way -- because the criterion
    /// asks what the subplan depends on and not what it says.
    #[test]
    fn the_criterion_is_not_a_predicate_whitelist() {
        let by_label = plan_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t rdfs:label ?l }} \
             FILTER(STRSTARTS(?l, \"VSS\")) }}"
        ));
        assert!(
            by_label.contains("signalType IN ('VSS', 'VSS_HO', 'VSS_LO')"),
            "three of the nine values start with VSS:\n{by_label}"
        );

        // Two schema triples joined to each other, and the scheme is the
        // selective predicate. An enum-aware rewrite of `skos:notation` would
        // not have seen this at all.
        let by_scheme = plan_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ \
             ?t skos:inScheme ?scheme . ?scheme rdfs:label \"SignalTypes\" }} }}"
        ));
        assert!(
            by_scheme.contains("signalType IN ('GSA', 'KSS', 'OTHER'"),
            "the nine values of SignalTypes and no others:\n{by_scheme}"
        );
    }

    /// A region in each of the positions a subplan can sit in, none of which
    /// the criterion distinguishes: replacing a subplan by the relation it
    /// denotes is an equivalence, so it holds wherever the subplan sits.
    ///
    /// Each of these is asserted on the *answer-preserving* side rather than on
    /// the narrowing: under an `OPTIONAL` the narrowing must **not** reach the
    /// scan -- the rows whose value the schema does not describe are answers --
    /// while the evaluation itself is still sound and still happens.
    #[test]
    fn an_optional_schema_subplan_is_evaluated_but_narrows_nothing() {
        let plan = plan_for(&format!(
            "SELECT ?s ?code WHERE {{ \
             ?s a asset360:Signal . \
             OPTIONAL {{ ?s asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
             FILTER(CONTAINS(?code, \"GS\")) }} }}"
        ));
        // The outer scan is not narrowed: the condition lives inside the
        // `OPTIONAL` body's relation (M1 lowers the table there), which is
        // where it decides whether the optional side matched.
        assert!(
            !plan.contains("\n      filter    signalType"),
            "an optional match must not narrow the fetch:\n{plan}"
        );
        assert!(
            plan.contains("relation  q0") && plan.contains("          filter    signalType"),
            "the narrowing is the optional body's own:\n{plan}"
        );
    }

    /// A `UNION` arm is a subplan like any other: the rule never looks at the
    /// union, and the arm carrying the schema filter is evaluated and replaced
    /// exactly as it would be on its own. This is the composability claim,
    /// executed.
    ///
    /// Asserted on the *refined* plan and not on the statement, because
    /// turning a narrowed arm into a narrowed statement is the per-arm
    /// lowering of asset360 GitLab issue #410. That has now landed, and the
    /// condition did ride along: the only thing that changed here is that the
    /// untouched arm folds into a scan instead of staying a `match`, because
    /// #410's `in_other_union_arm` stopped the *other* arm's type match
    /// counting as a second class on the star. The narrowing is still on the
    /// arm that earned it, and still only on that arm.
    /// **Where asset360-rust#40 and #41 meet, and nobody had run it.**
    ///
    /// A `UNION` whose *every* arm carries a schema-side filter: #40 evaluates
    /// each arm's schema subplan, #41 folds each arm into a scan and stacks
    /// all-SQL unions into one statement. This records what the pair actually
    /// does, including the part it does not do yet.
    ///
    /// What composes: before #41, `FoldMatchesIntoScan` counted the *other*
    /// arm's type match as a second class on the star, so neither arm folded
    /// and every node stayed with the engine -- there was no scan for #40's
    /// `values_narrow_the_joined_scan` to narrow, and the fallback reported
    /// "no rule derived a narrowing". With #41's `in_other_union_arm` both arms
    /// fold, and #40's narrowing now fires on a shape it could not reach
    /// before. #41 *enables* #40 here; neither displaces the other.
    ///
    /// What does not, and it is not a regression: the narrowings do not reach
    /// the statement. A schema-side filter leaves the materialised `values`
    /// relation and its join on the arm, both engine nodes, so `PushUnion` --
    /// which requires every node feeding either arm to be SQL -- never fires,
    /// the union is not lowered, and the merge refuses a condition sitting
    /// under an unlowered union because a per-class fetch cannot say which
    /// branch the condition belongs to. Conservative and sound: a short fetch
    /// would be a wrong answer, a wide one is only a slow right one. `main`
    /// fetches both classes whole for this query too, so nothing got worse.
    ///
    /// Closing the gap meant lowering the materialised `VALUES` into the
    /// statement so the arm becomes all-SQL, which is what M1
    /// ([`crate::sparql_constant`], asset360 #494) does: the test now pins
    /// the closed gap, each arm's narrowing on its own arm of a stacked
    /// union.
    #[test]
    fn a_union_of_schema_filtered_arms_narrows_each_arm_and_the_fetch() {
        let body = format!(
            "SELECT ?s WHERE {{ \
             {{ ?s a asset360:Signal ; asset360:signalType ?t . \
                GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
                FILTER(CONTAINS(?code, \"GS\")) }} \
             UNION \
             {{ ?s a asset360:BaliseGroup ; asset360:baliseGroupType ?b . \
                GRAPH <{SCHEMA_GRAPH}> {{ ?b skos:notation ?bc }} \
                FILTER(CONTAINS(?bc, \"SwBG\")) }} }}"
        );

        // #41: both arms fold into scans, each keeping only its own class.
        let refined = refined_for(&body);
        for (class, slot) in [
            ("asset360:Signal", "signalType"),
            ("asset360:BaliseGroup", "baliseGroupType"),
        ] {
            // Its own class alone: no line of other classes under the scan.
            let reads = scan_reads(&refined, &format!("scan {class} → ?s"));
            assert!(
                !reads.iter().any(|read| read.starts_with("+ ")),
                "{class}'s arm folds into a scan of its own class alone:\n{refined}"
            );
            // #40: and that scan is narrowed by its own arm's schema filter.
            assert!(
                refined.contains(&format!("filter (?s.{slot} IN (")),
                "the arm's schema filter narrows {class}'s scan:\n{refined}"
            );
        }

        // The gap this test used to pin is closed by M1 (asset360 #494): the
        // materialised `VALUES` of each arm lowers as a constant table, so
        // each arm is all-SQL, the union is stacked, and each narrowing
        // reaches the fetch on its own arm -- and only there.
        let lowered = plan_for(&body);
        assert!(
            lowered.contains("union all"),
            "each arm is all-SQL, so the union is stacked:\n{lowered}"
        );
        let (signal_arm, balise_arm) = lowered
            .split_once("scan      asset360:BaliseGroup")
            .expect("the BaliseGroup arm");
        assert!(
            signal_arm.contains("filter    signalType = 'GSA'")
                && !signal_arm.contains("baliseGroupType"),
            "the Signal arm carries its own narrowing and no other:\n{lowered}"
        );
        assert!(
            balise_arm.contains("filter    baliseGroupType = 'SwBG'")
                && !balise_arm.contains("signalType ="),
            "the BaliseGroup arm carries its own narrowing and no other:\n{lowered}"
        );
    }

    #[test]
    fn a_union_arm_narrows_on_its_own() {
        let plan = refined_for(&format!(
            "SELECT ?s WHERE {{ \
             {{ ?s a asset360:Signal ; asset360:signalType ?t . \
                GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
                FILTER(CONTAINS(?code, \"GS\")) }} \
             UNION \
             {{ ?s a asset360:BaliseGroup }} }}"
        ));
        assert!(
            plan.contains("values ?code ?t"),
            "the arm's schema subplan is evaluated in place:\n{plan}"
        );
        assert!(
            scan_reads(&plan, "scan asset360:BaliseGroup → ?s").is_empty(),
            "the other arm is untouched -- it reads nothing the narrowing \
             asked for:\n{plan}"
        );
    }

    /// **The test that says the structure is right rather than asserting it:**
    /// a second materialisation, defined entirely in this test module, running
    /// through the same rule, touching nothing in the pass that already exists.
    ///
    /// Its criterion is different from the schema pass's — "reads nothing at
    /// all" rather than "reads only the schema graph" — and its dataset is an
    /// empty store, which is what "nothing to read" *is*. Everything else, the
    /// maximal-subplan search and the write-back and the row cap and the
    /// replacement, it inherits.
    ///
    /// If adding this had needed an edit to `SchemaGraphMaterialisation`, the
    /// design would have the same defect as the version before it: a
    /// mechanism that is general in the prose and specific in the code.
    #[test]
    fn a_second_pass_needs_no_edit_to_the_first() {
        let mut plan = crate::sparql_refine::naive_plan(
            &crate::sparql_scoper::parse_query(
                "SELECT ?x ?y WHERE { VALUES ?x { 1 2 } VALUES ?y { 3 } }",
                None,
            )
            .unwrap(),
            crate::sparql_dataset::default_dataset(),
        )
        .expect("a naive plan");
        let rule = crate::sparql_rules::Materialise::new(ReadsNothing::default());
        crate::sparql_rules::refine(&mut plan, &[&rule]).expect("every invariant holds");

        let printed = format!("{plan}");
        assert_eq!(plan.find("values").len(), 1, "{printed}");
        assert!(printed.contains("values ?x ?y × 2 row(s)"), "{printed}");
    }

    /// Two regions that qualify independently are both materialised. The order
    /// between them is immaterial because replacing a subplan by the relation
    /// it denotes is an equivalence and the two are disjoint — that is an
    /// argument, and this is the part of it that can be run.
    #[test]
    fn two_independent_regions_are_both_materialised() {
        let plan = refined_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t ; asset360:regime ?r . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?tc }} \
             GRAPH <{SCHEMA_GRAPH}> {{ ?r skos:notation ?rc }} \
             FILTER(CONTAINS(?tc, \"GS\")) FILTER(CONTAINS(?rc, \"VNS\")) }}"
        ));
        assert_eq!(
            plan.matches("values").count(),
            2,
            "both regions are evaluated:\n{plan}"
        );
        let statement = plan_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t ; asset360:regime ?r . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?tc }} \
             GRAPH <{SCHEMA_GRAPH}> {{ ?r skos:notation ?rc }} \
             FILTER(CONTAINS(?tc, \"GS\")) FILTER(CONTAINS(?rc, \"VNS\")) }}"
        ));
        assert!(statement.contains("signalType = 'GSA'"), "{statement}");
        assert!(statement.contains("regime = 'VNS'"), "{statement}");
    }

    /// A materialisation over a subplan that reads nothing at all. Deliberately
    /// trivial: the point is that a criterion and a dataset are the whole of a
    /// pass.
    #[derive(Default)]
    struct ReadsNothing {
        store: OnceCell<Option<Store>>,
    }

    impl Materialisation for ReadsNothing {
        fn name(&self) -> &'static str {
            "reads_nothing"
        }

        fn qualifies(&self, plan: &Plan, node: NodeId) -> bool {
            fn walk(plan: &Plan, node: NodeId) -> bool {
                match &plan.nodes[node].op {
                    PlanOp::Values { .. } | PlanOp::Unit => true,
                    PlanOp::Match { .. }
                    | PlanOp::Path { .. }
                    | PlanOp::Graph { .. }
                    | PlanOp::Service { .. }
                    | PlanOp::Scan { .. }
                    | PlanOp::Unnest { .. } => false,
                    other => other.inputs().iter().all(|input| walk(plan, *input)),
                }
            }
            // No `no_free_variables` here, and that is the point: a pass
            // states what it reads, and the precondition every pass shares is
            // `is_an_evaluable_region`'s.
            walk(plan, node)
        }

        fn dataset(&self) -> Option<&Store> {
            // An empty store: "nothing to read" is a dataset, not a refusal.
            self.store.get_or_init(|| Store::new().ok()).as_ref()
        }
    }

    /// A filter the sink rule will never move must not block the region for
    /// the life of the plan.
    ///
    /// The `FILTER` is outside the `OPTIONAL` and the region is inside it, so
    /// `sink_filter_into_an_evaluable_side` — which refuses to sink through a
    /// `LeftJoin` — can never deliver it. The gate asks whether the filter
    /// *can still sink*, not whether one exists, so the region is evaluated
    /// anyway. What that costs is the predicate: the relation is every
    /// permissible value rather than the matching ones, so it narrows nothing
    /// and the engine applies the filter as it did before. A missed
    /// optimisation, and the answer is the same either way.
    #[test]
    fn a_filter_that_can_never_sink_does_not_block_the_region() {
        let plan = refined_for(&format!(
            "SELECT ?s ?code WHERE {{ \
             ?s a asset360:Signal . \
             OPTIONAL {{ ?s asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} }} \
             FILTER(CONTAINS(?code, \"GS\")) }}"
        ));
        assert!(
            plan.contains("values ?code ?t"),
            "the region is evaluated rather than waiting forever:\n{plan}"
        );
        assert!(
            plan.contains("CONTAINS(?code"),
            "and the filter it never received is still applied:\n{plan}"
        );
    }

    /// A `GRAPH` naming a variable is the schema graph, because this endpoint
    /// serves exactly one named graph -- and the probe binds `?g` to it rather
    /// than assuming nobody looks.
    #[test]
    fn a_graph_naming_a_variable_is_the_schema_graph() {
        let plan = plan_for(
            "SELECT ?s ?g WHERE { \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH ?g { ?t skos:notation ?code } \
             FILTER(CONTAINS(?code, \"GS\")) }",
        );
        assert!(plan.contains("signalType = 'GSA'"), "{plan}");
    }

    /// The dataset invariant the case above rests on, asserted rather than
    /// described: the endpoint puts the datamodel in one named graph and the
    /// instances in the default one, so a variable graph can bind to nothing
    /// else. If a second named graph is ever served, this fails and
    /// `names_the_schema_graph` has to be narrowed with it.
    #[test]
    fn the_endpoint_serves_exactly_one_named_graph() {
        let quads = crate::sparql_schema_graph::SchemaGraph::build(
            &asset360_schema_view(),
            linkml_runtime::schema_rdf::TypeInference::ASSERTED,
        )
        .quads_in(SCHEMA_GRAPH)
        .unwrap();
        let names: std::collections::BTreeSet<String> = quads
            .iter()
            .map(|quad| quad.graph_name.to_string())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
    }

    /// A predicate no permissible value satisfies answers nothing, and the
    /// plan says so: an empty relation is representable, and it is the
    /// *correct* plan rather than a shape to decline.
    #[test]
    fn a_schema_predicate_matching_nothing_becomes_an_empty_relation() {
        let plan = refined_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
             FILTER(CONTAINS(?code, \"no such code\")) }}"
        ));
        assert!(plan.contains("values"), "{plan}");
        assert!(plan.contains("0 row(s)"), "{plan}");
    }

    /// A filter that reads an instance variable is a dependency on something
    /// outside the schema, so the subplan under it is not closed and the filter
    /// is not evaluated with that variable unbound -- which would be an error,
    /// which would exclude every solution, which would answer nothing for a
    /// query that has an answer.
    #[test]
    fn a_filter_reading_the_instance_side_is_not_evaluated() {
        let plan = refined_for(&format!(
            "SELECT ?s WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t ; asset360:NationalUniqueID ?id . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
             FILTER(CONTAINS(?code, ?id)) }}"
        ));
        assert!(
            plan.contains("filter CONTAINS(?code, ?id)"),
            "the filter stays where the engine can evaluate it:\n{plan}"
        );
        // The narrowing the schema table made is a long membership test: the
        // label counts the values and they hang under it, one a line, so no
        // line of the printout is a wall of IRIs.
        let lines: Vec<&str> = plan.lines().collect();
        let at = lines
            .iter()
            .position(|line| {
                line.contains("filter (?s.signalType IN ") && line.contains(" values)")
            })
            .unwrap_or_else(|| panic!("the membership test counts its values:\n{plan}"));
        assert!(
            lines[at + 1]
                .trim_start_matches([' ', '│'])
                .starts_with('<')
                || lines[at + 1].contains("asset360:"),
            "the values hang under the filter:\n{plan}"
        );
        assert!(
            plan.contains("asset360:SignalRegime#CVT"),
            "a value under the filter, shortened:\n{plan}"
        );
        assert!(
            lines.iter().all(|line| line.chars().count() < 160),
            "no line is a wall:\n{plan}"
        );
    }

    /// An instance query pays nothing: no `GRAPH` node names the schema graph,
    /// so no subplan qualifies and the store is never built.
    /// **A subclass question over the schema graph is a constant table joined
    /// on the type variable** (#515): `GRAPH <schema> { ?t rdfs:subClassOf+ X }`
    /// -- one hop or transitive -- reads nothing but the schema, so the
    /// materialisation pass replaces the `GRAPH` subtree by the `VALUES` of its
    /// solutions and what is left is `?s a ?t` joined on `?t`. Spelling the
    /// table as a `VALUES` block gives the same plan shape.
    #[test]
    fn a_subclass_question_is_a_constant_table_joined_on_the_type() {
        for graph_spelling in [
            format!("GRAPH <{SCHEMA_GRAPH}> {{ ?t rdfs:subClassOf asset360:Asset }}"),
            format!("GRAPH <{SCHEMA_GRAPH}> {{ ?t rdfs:subClassOf+ asset360:Asset }}"),
        ] {
            let plan = refined_for(&format!(
                "SELECT ?s ?t WHERE {{ ?s a ?t . {graph_spelling} }}"
            ));
            assert!(plan.contains("values ?t"), "{plan}");
            assert!(plan.contains("⋈ inner-join on ?t"), "{plan}");
            assert!(!plan.contains("graph "), "{plan}");
        }
    }

    #[test]
    fn an_instance_query_is_untouched() {
        let plan = refined_for("SELECT ?s WHERE { ?s a asset360:Signal }");
        assert!(!plan.contains("values"), "{plan}");
    }

    fn query(body: &str) -> String {
        format!(
            "PREFIX asset360: <https://data.infrabel.be/asset360/> \
             PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#> \
             PREFIX skos: <http://www.w3.org/2004/02/skos/core#> {body}"
        )
    }

    /// The lowered execution plan, which is what the endpoint renders.
    fn plan_for(body: &str) -> String {
        let schema_view = asset360_schema_view();
        let plan = crate::sparql_plan::plan_of(
            &query(body),
            &schema_view,
            &crate::sparql_dataset::schema_dataset(SCHEMA_GRAPH),
        )
        .expect("the query scopes");
        format!("{plan}")
    }

    /// The refined plan, for the cases that are about a node rather than about
    /// the statement.
    /// The lines that hang under the scan whose tree line contains `scan`:
    /// its other classes (`+ …`), its type designator and one line per slot
    /// it reads, up to the next node's line (the one carrying an executor
    /// tag). Panics when the plan has no such scan.
    fn scan_reads(text: &str, scan: &str) -> Vec<String> {
        let lines: Vec<&str> = text.lines().collect();
        let at = lines
            .iter()
            .position(|line| line.contains(scan))
            .unwrap_or_else(|| panic!("no `{scan}` in:\n{text}"));
        lines[at + 1..]
            .iter()
            .take_while(|line| {
                !line.trim().is_empty() && !line.contains("▦ sql") && !line.contains("⚙ engine")
            })
            .map(|line| line.trim_start_matches([' ', '│']).to_owned())
            .collect()
    }

    fn refined_for(body: &str) -> String {
        crate::sparql_plan::plan_texts_of(
            &query(body),
            &asset360_schema_view(),
            &crate::sparql_dataset::schema_dataset(SCHEMA_GRAPH),
        )
        .1
        .expect("the query refines")
    }

    /// **The asset360 review's finding 1, at the step that is unsound.**
    ///
    /// `?nm` is in scope on the `VALUES` side and *unbound in one of its rows*,
    /// and the instance side is what binds it. Sinking the filter onto that
    /// side evaluates `CONTAINS` against an unbound variable, which is an error
    /// in SPARQL, which drops the `UNDEF` row -- and the query's answers that
    /// came through that row with it. Above the join the same filter sees the
    /// value the scan supplied.
    ///
    /// Asserted on the refined plan and not on the rendered SQL, because the
    /// sink is the step that stops being an equivalence. Whether a lost
    /// solution then reaches the statement depends on which consumer rule
    /// happens to fire on the narrowed relation, and pinning the consumer would
    /// be pinning the symptom. Before the fix this plan reads
    /// `join n0, filter(values)`; the review reproduced the full wrong answer
    /// from it against the production datamodel.
    #[test]
    fn a_filter_does_not_sink_onto_a_side_that_may_leave_it_unbound() {
        let refined = refined_for(
            "SELECT ?s ?nm ?tag WHERE { \
             ?s a asset360:Signal ; asset360:NationalUniqueID ?nm . \
             VALUES (?nm ?tag) { (UNDEF \"wild\") (\"GSA\" \"specific\") } \
             FILTER(CONTAINS(?nm, \"GS\")) }",
        );
        let values = refined
            .lines()
            .find(|line| line.contains("values ?"))
            .expect("the relation is in the plan");
        assert!(
            values.contains("× 2 row(s)"),
            "the relation keeps both rows, UNDEF included:\n{refined}"
        );
        let filter = refined
            .lines()
            .position(|line| line.contains("filter CONTAINS"))
            .expect("the filter is in the plan");
        let join = refined
            .lines()
            .position(|line| line.contains("join"))
            .expect("the join is in the plan");
        assert!(
            filter > join,
            "the filter stays above the join, where ?nm is bound:\n{refined}"
        );
    }

    /// The same rule still sinks where the side *does* guarantee the binding:
    /// finding 1's fix narrows the precondition, and this is what it must not
    /// narrow away. This is issue #409's own query, and its acceptance
    /// criterion is `the_schema_side_is_evaluated_and_the_scan_is_narrowed`.
    #[test]
    fn a_filter_still_sinks_onto_a_side_that_guarantees_the_binding() {
        let refined = refined_for(&format!(
            "SELECT ?s ?code WHERE {{ \
             ?s a asset360:Signal ; asset360:signalType ?t . \
             GRAPH <{SCHEMA_GRAPH}> {{ ?t skos:notation ?code }} \
             FILTER(CONTAINS(?code, \"GS\")) }}"
        ));
        assert!(
            refined.contains("values"),
            "the schema side was evaluated, so the filter reached it:\n{refined}"
        );
    }

    /// The property itself, asked directly: which expressions may be
    /// evaluated at plan time. The two rewrite-level tests around this one are
    /// its consumers; this is the statement they rest on, so a new arm is
    /// pinned here whether or not a query shape reaches it.
    #[test]
    fn only_a_context_free_expression_may_be_evaluated_early() {
        for (sparql, safe) in [
            // Pure functions of their arguments.
            ("CONTAINS(?code, \"GS\")", true),
            ("SUBSTR(UCASE(STR(?code)), 1, 2)", true),
            ("(?code = \"GSA\")", true),
            // A fresh draw per call -- review finding 2.
            ("(RAND() < 0.5)", false),
            ("CONTAINS(STRUUID(), ?code)", false),
            ("CONTAINS(STR(UUID()), ?code)", false),
            ("CONTAINS(STR(BNODE()), ?code)", false),
            // A reading of the evaluation context -- review finding 9.
            ("CONTAINS(STR(IRI(\"foo\")), ?code)", false),
            ("CONTAINS(STR(URI(\"foo\")), ?code)", false),
            ("CONTAINS(STR(NOW()), ?code)", false),
            ("<https://example.org/f>(?code)", false),
            // Nested under a pure function, so the whole expression declines.
            ("IF(RAND() < 0.5, \"a\", \"b\")", false),
        ] {
            let parsed = spargebra::SparqlParser::new()
                .parse_query(&format!(
                    "SELECT * WHERE {{ ?code ?p ?o FILTER({sparql}) }}"
                ))
                .unwrap_or_else(|e| panic!("`{sparql}` parses: {e}"));
            let spargebra::Query::Select { pattern, .. } = &parsed else {
                unreachable!("a SELECT")
            };
            let mut conditions: Vec<crate::sparql_refine::Expr> = Vec::new();
            collect_filter_conditions(pattern, &mut conditions);
            let [condition] = conditions.as_slice() else {
                panic!("`{sparql}` yields exactly one filter")
            };
            assert_eq!(
                condition.evaluates_the_same_out_of_context(),
                safe,
                "`{sparql}`"
            );
        }
    }

    /// Every `FILTER` condition in a pattern, as an [`Expr`].
    fn collect_filter_conditions(
        pattern: &GraphPattern,
        out: &mut Vec<crate::sparql_refine::Expr>,
    ) {
        match pattern {
            GraphPattern::Filter { expr, inner } => {
                out.push(crate::sparql_refine::Expr::from(expr));
                collect_filter_conditions(inner, out);
            }
            GraphPattern::Project { inner, .. }
            | GraphPattern::Distinct { inner }
            | GraphPattern::Reduced { inner }
            | GraphPattern::Graph { inner, .. }
            | GraphPattern::Extend { inner, .. }
            | GraphPattern::Slice { inner, .. }
            | GraphPattern::OrderBy { inner, .. } => collect_filter_conditions(inner, out),
            GraphPattern::Join { left, right, .. } | GraphPattern::Union { left, right } => {
                collect_filter_conditions(left, out);
                collect_filter_conditions(right, out);
            }
            _ => {}
        }
    }

    /// **Finding 9's own shape**, which finding 2's is not: a read-free
    /// `BIND` region that binds a variable the instance side also binds, so
    /// materialising it derives a fetch restriction on that column. The
    /// expression is deterministic and still unsafe, because `IRI` resolves
    /// against the base IRI and `materialise` rebuilds the subplan with
    /// `base_iri: None`. Under a `BASE` the review got
    /// `hasName IN ("Other")` in the plan and zero rows from an endpoint whose
    /// correct answer is two.
    ///
    /// Asserted as "no restriction is derived", which is the right assertion
    /// whatever the base happens to be: the planner cannot know the answer, so
    /// it must not act on a guess.
    #[test]
    fn a_context_dependent_bind_does_not_narrow_the_fetch() {
        for expression in [
            // Finding 9, verbatim in shape.
            "IF(COALESCE(STR(IRI(\"foo\")) = \"https://example.org/foo\", false), \"AAA\", \"BBB\")",
            "IF(COALESCE(STR(URI(\"foo\")) = \"https://example.org/foo\", false), \"AAA\", \"BBB\")",
            // Finding 2, in the same shape, so the two are pinned side by side.
            "IF(RAND() < 0.5, \"AAA\", \"BBB\")",
            "SUBSTR(STRUUID(), 1, 3)",
        ] {
            let plan = plan_for(&format!(
                "SELECT ?s ?nm ?tag WHERE {{ \
                 ?s a asset360:Signal ; asset360:NationalUniqueID ?nm . \
                 {{ VALUES ?tag {{ \"x\" }} BIND({expression} AS ?nm) }} }}"
            ));
            assert!(
                !plan.contains("filter    NationalUniqueID"),
                "{expression} must not become a fetch restriction:\n{plan}"
            );
        }
    }

    /// **The asset360 review's finding 10.**
    ///
    /// `hasName` appears only inside a negated pattern, so it is a property
    /// the fetch must *read* and never a property the outer record must
    /// *have*. Making it `requires` put `object_data ? 'NationalUniqueID'`
    /// into the fetch SQL, and the record with no name was dropped before the
    /// engine could evaluate the negation -- so a record the query answers was
    /// lost on both wheels.
    ///
    /// Asserted on the scan's own declaration, which is where the inversion
    /// happens; the SQL predicate the review quoted is that declaration
    /// rendered.
    #[test]
    fn a_negated_pattern_does_not_make_its_property_required() {
        let refined = refined_for(
            "SELECT ?s WHERE { ?s a asset360:Signal . \
             FILTER NOT EXISTS { ?s asset360:NationalUniqueID \"GSA\" } }",
        );
        let reads = scan_reads(&refined, "scan asset360:Signal");
        assert!(
            !reads
                .iter()
                .any(|read| read.starts_with("NationalUniqueID") && !read.contains("(optional)")),
            "a property only a negation reads must not be required:\n{refined}"
        );
    }

    /// The four ways SPARQL lets a variable be in scope and unbound, asked of
    /// the analysis directly rather than through a query that happens to
    /// produce one of them. This is the property the review asked for; the two
    /// rules above are its consumers.
    #[test]
    fn in_scope_and_definitely_bound_are_different_questions() {
        for (body, variable, guaranteed) in [
            // An UNDEF column.
            (
                "SELECT * WHERE { VALUES (?a ?b) { (UNDEF \"x\") (\"y\" \"z\") } }",
                "a",
                false,
            ),
            (
                "SELECT * WHERE { VALUES (?a ?b) { (UNDEF \"x\") (\"y\" \"z\") } }",
                "b",
                true,
            ),
            // An OPTIONAL's right side.
            (
                "SELECT * WHERE { ?s a asset360:Signal . \
                 OPTIONAL { ?s asset360:NationalUniqueID ?a } }",
                "a",
                false,
            ),
            // A UNION arm that does not mention it.
            (
                "SELECT * WHERE { { ?s a asset360:Signal ; asset360:NationalUniqueID ?a } \
                 UNION { ?s a asset360:Signal } }",
                "a",
                false,
            ),
            // A BIND, whose expression may error and leave the variable
            // unbound rather than failing the solution.
            (
                "SELECT * WHERE { ?s a asset360:Signal . BIND(1/0 AS ?a) }",
                "a",
                false,
            ),
        ] {
            let plan = crate::sparql_refine::naive_plan(
                &crate::sparql_scoper::parse_query(&query(body), None).unwrap(),
                crate::sparql_dataset::default_dataset(),
            )
            .expect("the query parses");
            let root = plan.nodes.len() - 1;
            assert!(
                plan.variables_of(root).contains(variable),
                "?{variable} is in scope for `{body}`"
            );
            assert_eq!(
                plan.definitely_bound_of(root).contains(variable),
                guaranteed,
                "?{variable} guaranteed for `{body}`:\n{plan}"
            );
        }
    }

    /// The materialisation reads the graphs the query can see, as the engine
    /// does: a `FROM` alone leaves no named graph (SPARQL 1.1 13.2), so the
    /// schema graph is not there to evaluate and nothing is materialised;
    /// naming it in `FROM NAMED` brings the evaluation back. Same answer on
    /// both routes, whichever rules fired.
    #[test]
    fn the_materialisation_honours_the_datasets_clause() {
        const G: &str = SCHEMA_GRAPH;
        let text = |clause: &str| {
            refined_for(&format!(
                "SELECT ?code {clause} WHERE {{ GRAPH <{G}> {{ ?t skos:notation ?code }} \
                 FILTER(CONTAINS(?code, \"GS\")) }}"
            ))
        };
        for hidden in ["FROM <urn:x>", "FROM <urn:x> FROM NAMED <urn:y>"] {
            let plan = text(hidden);
            assert!(
                plan.contains("graph "),
                "{hidden}: schema graph kept:\n{plan}"
            );
            assert!(
                !plan.contains("values"),
                "{hidden}: evaluated a hidden graph:\n{plan}"
            );
        }
        for visible in ["", &format!("FROM <urn:x> FROM NAMED <{G}>")] {
            let plan = text(visible);
            assert!(plan.contains("values"), "{visible}: not evaluated:\n{plan}");
        }
    }
}
