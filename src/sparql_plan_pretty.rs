//! A human-facing rendering of a refined plan.
//!
//! [`crate::sparql_plan::refined_plan_text`] is the diagnostic printout: one
//! line per node in index order, the claims and the obligations beside it,
//! complete because a node that is not in the string is not in the plan. That
//! ordering is the order the plan was built in, which is not the order a
//! reader wants to meet it in.
//!
//! This rendering arranges the same facts for a reader:
//!
//! * the **verdict** first — who answers what, in one sentence, because that
//!   is the first question a plan is opened to answer;
//! * the **tree**, not the index order: scans as leaves, the operators above
//!   them as branches, so a join's two sides sit under the join;
//! * an **executor tag** per node (`▦ sql` / `⚙ engine`) beginning in a fixed
//!   column, so the SQL/engine cut is a straight line down the tree instead of
//!   scattered as `[S]`/`[E]`;
//! * a **ledger** line: how many obligations were discharged and what, if
//!   anything, is left — the roll-up of the per-node claims, stated once;
//! * the **declined** rules, when there are any, as a closing section.
//!
//! What is deliberately *not* here: node ids (`n0`–`n4`), pass ids, the
//! rewrites section. They exist for machines and for the design's proof
//! obligations; a reader follows branches, and the ledger already carries the
//! obligation roll-up. The diagnostic printout keeps them.

use std::fmt::Write as _;

use crate::sparql_plan::Refinement;
use crate::sparql_refine::{
    Executor, JoinKey, NodeId, Plan, PlanOp, QueryForm, ReferenceEdge, SlotPresence,
};

/// The column the executor tag sits in, so tags form a straight line down the
/// tree and the cut between the SQL subplan and the engine's is legible at a
/// glance. Labels longer than the column push their tag along; nothing is
/// truncated.
const TAG_COLUMN: usize = 72;

/// The refined plan and the pipeline's verdict on it, as one page a human can
/// read: header, verdict, tree, ledger, and the declined rules when there are
/// any.
///
/// `declined` is [`crate::sparql_rules::declined`]'s output for this plan,
/// computed by the caller because it needs the schema.
pub(crate) fn render(
    plan: &Plan,
    refinement: &Refinement,
    declined: &[(&'static str, NodeId, String)],
    refusal: Option<&str>,
) -> String {
    let mut out = String::new();
    header(plan, refinement, refusal, &mut out);
    verdict(plan, refinement, refusal, &mut out);
    tree(plan, executed(refinement, refusal), &mut out);
    ledger(plan, &mut out);
    declined_section(plan, declined, &mut out);
    out
}

/// Whether production runs this tree. A refinement that declined, or a refusal
/// after refinement, leaves the tree as the plan the rules derived -- not as
/// what answers -- and the page says so.
fn executed(refinement: &Refinement, refusal: Option<&str>) -> bool {
    refusal.is_none() && !matches!(refinement, Refinement::Fallback { .. })
}

// ---------------------------------------------------------------------------
// Header and verdict
// ---------------------------------------------------------------------------

fn header(plan: &Plan, refinement: &Refinement, refusal: Option<&str>, out: &mut String) {
    let subject = match &plan.form {
        QueryForm::Select => projection(plan, "SELECT"),
        QueryForm::Describe => projection(plan, "DESCRIBE"),
        form => form.as_str().to_owned(),
    };
    let route = match refusal {
        Some(refusal) if refusal.starts_with("Answered by the schema-graph route") => "schema",
        Some(_) => "refused",
        None => route_tag(refinement),
    };
    let pad = " ".repeat(
        TAG_COLUMN
            .saturating_sub(subject.chars().count() + "route: ".len())
            .max(1),
    );
    let line = format!(" {subject}{pad}route: {route}");
    let _ = writeln!(out, "{line}");
    // The rule is at least as wide as the header, so a long projection does
    // not run past it.
    let _ = writeln!(out, "{}", "═".repeat(TAG_COLUMN.max(line.chars().count())));
}

/// The projection in the header: the first `Project` below whatever wraps the
/// root -- a `LIMIT` or a `DISTINCT` puts a `Slice`, a `Distinct` or a
/// `Reduced` there -- or the bare word when no projection is in sight.
fn projection(plan: &Plan, word: &str) -> String {
    let mut id = match plan.nodes.len().checked_sub(1) {
        Some(id) => id,
        None => return word.to_owned(),
    };
    loop {
        match &plan.nodes[id].op {
            PlanOp::Project { vars, .. } | PlanOp::Describe { vars, .. } => {
                return format!(
                    "{} {}",
                    word,
                    vars.iter()
                        .map(|var| format!("?{var}"))
                        .collect::<Vec<_>>()
                        .join(" ")
                );
            }
            PlanOp::Slice { .. }
            | PlanOp::Distinct { .. }
            | PlanOp::Reduced { .. }
            | PlanOp::Sort { .. } => {
                let mut inputs = plan.nodes[id].op.input_ids();
                match inputs.next() {
                    Some(next) => id = next,
                    None => return word.to_owned(),
                }
            }
            _ => return word.to_owned(),
        }
    }
}

/// The one word for the right of the header: which of the pipeline's outcomes
/// this plan is.
fn route_tag(refinement: &Refinement) -> &'static str {
    match refinement {
        Refinement::UsedAlone(_) => "statement",
        Refinement::UsedRows(_) => "rows",
        Refinement::Used(_) => "fetch",
        Refinement::Fallback { .. } => "fallback",
    }
}

/// The verdict, in one sentence: who answers what. The pipeline's own note is
/// already a sentence and is used as-is where there is one; the two cases
/// without one get the shape stated plainly.
fn verdict(plan: &Plan, refinement: &Refinement, refusal: Option<&str>, out: &mut String) {
    let sentence = match refusal {
        Some(refusal) => (*refusal).to_owned(),
        None => match refinement {
            Refinement::UsedAlone(note) => capitalize(
                note,
                "SQL answers the whole query; the engine is never involved.",
            ),
            Refinement::UsedRows(note) => capitalize(
                note,
                "SQL answers every data read; the engine finishes over its rows.",
            ),
            Refinement::Used(why) => match why {
                Some(why) => format!("SQL fetches the rows; the engine finishes the query — {why}"),
                None => "SQL fetches the rows; the engine finishes the query.".to_owned(),
            },
            Refinement::Fallback { why, .. } => {
                format!("Refinement declined — the engine answers over the scoper's fetch — {why}")
            }
        },
    };
    // The pipeline's notes name nodes by id and the tree carries none, so
    // every `n4` in a sentence becomes the label its tree line carries.
    let sentence = rewrite_node_ids(plan, &sentence);
    let _ = writeln!(out, " verdict   {sentence}\n");
}

/// Resolve every standalone `n<id>` in `text` to the label `id`'s tree line
/// carries; an id the plan does not have stays as it was written.
fn rewrite_node_ids(plan: &Plan, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        let standalone = chars[i] == 'n'
            && i + 1 < chars.len()
            && chars[i + 1].is_ascii_digit()
            && (i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_'));
        if !standalone {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        let mut end = i + 1;
        let mut id = 0usize;
        while end < chars.len() && chars[end].is_ascii_digit() {
            id = id * 10 + (chars[end] as u32 - '0' as u32) as usize;
            end += 1;
        }
        if plan.nodes.get(id).is_some() {
            let (label, _) = node_label(plan, id);
            out.push_str(&label);
        } else {
            out.push('n');
            let digits: String = chars[i + 1..end].iter().collect();
            out.push_str(&digits);
        }
        i = end;
    }
    out
}

fn capitalize(text: &str, fallback: &str) -> String {
    let text = if text.is_empty() { fallback } else { text };
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

// ---------------------------------------------------------------------------
// The tree
// ---------------------------------------------------------------------------

fn tree(plan: &Plan, executed: bool, out: &mut String) {
    if executed {
        let _ = writeln!(out, " plan");
    } else {
        let _ = writeln!(
            out,
            " plan  (refined; not executed — production answers over the scoper's fetch)"
        );
    }
    let root = match plan.nodes.len().checked_sub(1) {
        Some(root) => root,
        None => return,
    };
    render_node(plan, root, "  ", None, out);
}

/// One node's line, its sub-lines (what a scan reads, slot by slot), and then
/// its inputs below it with box-drawing connectors. `last` is `None` at the
/// root, which carries no connector.
fn render_node(plan: &Plan, id: NodeId, indent: &str, last: Option<bool>, out: &mut String) {
    let node = &plan.nodes[id];
    let (label, subs) = node_label(plan, id);
    let tag = match node.executor {
        Executor::Sql => "▦ sql",
        Executor::Engine => "⚙ engine",
    };
    let connector = match last {
        None => "",
        Some(true) => "└─ ",
        Some(false) => "├─ ",
    };
    // The tag begins in the fixed column, so the cut between the SQL subplan
    // and the engine's is a straight line down the tree; a label too long for
    // the column pushes its tag along.
    let prefix = indent.chars().count() + connector.chars().count() + label.chars().count();
    let pad = " ".repeat(TAG_COLUMN.saturating_sub(prefix).max(1));
    let _ = writeln!(out, "{indent}{connector}{label}{pad}{tag}");
    let child_indent = match last {
        None => "  ",
        Some(true) => "   ",
        Some(false) => "│  ",
    };
    for sub in &subs {
        let _ = writeln!(out, "{indent}{child_indent}    {sub}");
    }
    let inputs: Vec<NodeId> = node.op.input_ids().collect();
    let count = inputs.len();
    for (position, input) in inputs.iter().enumerate() {
        render_node(
            plan,
            *input,
            &format!("{indent}{child_indent}"),
            Some(position + 1 == count),
            out,
        );
    }
}

/// A node's label and the lines that hang under it. The label is one line;
/// what a scan reads gets a line per slot because a star's slot list is the
/// fetch's payload, and one line per record read is the whole point of the
/// scan.
fn node_label(plan: &Plan, id: NodeId) -> (String, Vec<String>) {
    let node_op = &plan.nodes[id].op;
    match node_op {
        PlanOp::Scan {
            star_var,
            class_uri,
            classes,
            slots,
            identifier_values,
            direct_type,
            direct_type_in,
            ..
        } => {
            let mut label = format!("scan {}", crate::sparql_plan::shorten(class_uri));
            let extra = classes.iter().filter(|class| *class != class_uri).count();
            if extra > 0 {
                // Under `IS_A_AND_MIXINS` the extra classes are mixin users
                // too, so the count says what is there, not what it is.
                label.push_str(&format!(" (+ {extra} classes)"));
            }
            let _ = write!(label, " → ?{star_var}");
            if !identifier_values.is_empty() {
                let _ = write!(
                    label,
                    " is {}",
                    identifier_values
                        .iter()
                        .map(|value| crate::sparql_plan::shorten(value))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            if !direct_type_in.is_empty() {
                let _ = write!(
                    label,
                    " type in {{{}}}",
                    direct_type_in
                        .iter()
                        .map(|class| crate::sparql_plan::shorten(class))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            let mut subs = Vec::new();
            if let Some(var) = direct_type {
                subs.push(format!("type → ?{var}"));
            }
            for slot in slots {
                let mut sub = slot.path.join(".");
                if let Some(var) = &slot.var {
                    let _ = write!(sub, " ⟶ ?{var}");
                }
                if slot.multivalued {
                    sub.push_str(" []");
                }
                if slot.presence == SlotPresence::Optional {
                    sub.push('?');
                }
                subs.push(sub);
            }
            (label, subs)
        }
        PlanOp::Join {
            on, reference, key, ..
        } => (
            join_label("⋈ inner-join", on, reference.as_ref(), key.as_ref()),
            Vec::new(),
        ),
        PlanOp::LeftJoin {
            reference,
            key,
            condition,
            witness,
            ..
        } => {
            let mut label = join_label("⟕ left-join", &[], reference.as_ref(), key.as_ref());
            if let Some(witness) = witness {
                let _ = write!(label, "  witness ?{witness}");
            }
            if let Some(condition) = condition {
                let _ = write!(label, "  if {condition}");
            }
            (label, Vec::new())
        }
        PlanOp::AntiJoin { reference, .. } => (
            format!("anti-join{}", edge_text(reference.as_ref(), None)),
            Vec::new(),
        ),
        PlanOp::Union { .. } => ("∪ union".to_owned(), Vec::new()),
        PlanOp::Minus { .. } => ("∖ minus".to_owned(), Vec::new()),
        PlanOp::Filter { condition, .. } => (format!("filter {condition}"), Vec::new()),
        PlanOp::Bind { var, expr, .. } => (format!("bind ?{var} ← {expr}"), Vec::new()),
        PlanOp::Group {
            keys,
            measures,
            having,
            ..
        } => {
            let mut label = format!(
                "group by {}",
                keys.iter()
                    .map(|key| format!("?{key}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            if !measures.is_empty() {
                let _ = write!(
                    label,
                    " · {}",
                    measures
                        .iter()
                        .map(|measure| format!("?{} ← {}", measure.var, measure.aggregate))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            if !having.is_empty() {
                let _ = write!(
                    label,
                    " · having {}",
                    having
                        .iter()
                        .map(|condition| condition.to_string())
                        .collect::<Vec<_>>()
                        .join(" && ")
                );
            }
            (label, Vec::new())
        }
        PlanOp::Sort { .. } => (format!("order by {}", node_op.describe()), Vec::new()),
        PlanOp::Number { var, .. } => (format!("number ?{var}"), Vec::new()),
        PlanOp::Distinct { .. } => ("distinct".to_owned(), Vec::new()),
        PlanOp::Reduced { .. } => ("reduced".to_owned(), Vec::new()),
        PlanOp::Slice { limit, offset, .. } => (
            match limit {
                Some(limit) => format!("slice limit {limit} offset {offset}"),
                None => format!("slice offset {offset}"),
            },
            Vec::new(),
        ),
        PlanOp::Project { vars, .. } => (
            format!(
                "project {}",
                vars.iter()
                    .map(|var| format!("?{var}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            Vec::new(),
        ),
        PlanOp::SubSelect { vars, domain, .. } => {
            let mut label = format!(
                "sub-select {}",
                vars.iter()
                    .map(|var| format!("?{var}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            if let Some(domain) = domain {
                let _ = write!(label, "  domain {domain}");
            }
            (label, Vec::new())
        }
        PlanOp::Graph { name, .. } => (format!("graph {name}"), Vec::new()),
        PlanOp::Service { name, silent, .. } => (
            format!("service {name}{}", if *silent { " silent" } else { "" }),
            Vec::new(),
        ),
        PlanOp::Unnest {
            star_var,
            slot_path,
            var,
            presence,
            ..
        } => (
            format!(
                "unnest ?{star_var}.{} ⟶ ?{var}{}",
                slot_path.join("."),
                match presence {
                    SlotPresence::Required => "",
                    SlotPresence::Optional => " (optional)",
                }
            ),
            Vec::new(),
        ),
        PlanOp::Values { variables, rows } => {
            let mut label = format!(
                "values {} × {} row(s)",
                variables
                    .iter()
                    .map(|variable| variable.to_string())
                    .collect::<Vec<_>>()
                    .join(" "),
                rows.len()
            );
            // The lowering's own account of the table: alias, key, and the
            // rows it kept and dropped.
            if let Some(note) = crate::sparql_constant::lowered_note(plan, id) {
                label.push_str(&format!("  {note}"));
            }
            (label, Vec::new())
        }
        PlanOp::Construct { template, .. } => (
            format!("construct {} triple(s) in template", template.len()),
            Vec::new(),
        ),
        PlanOp::Describe { vars, .. } => (
            format!(
                "describe {}",
                vars.iter()
                    .map(|var| format!("?{var}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            Vec::new(),
        ),
        PlanOp::Ask { .. } => ("ask".to_owned(), Vec::new()),
        PlanOp::Path { .. } | PlanOp::Match { .. } | PlanOp::Unit => (
            format!("{} {}", node_op.kind(), node_op.describe())
                .trim()
                .to_owned(),
            Vec::new(),
        ),
    }
}

fn join_label(
    word: &str,
    on: &[String],
    reference: Option<&ReferenceEdge>,
    key: Option<&JoinKey>,
) -> String {
    let mut label = word.to_owned();
    if !on.is_empty() {
        let _ = write!(
            label,
            " on {}",
            on.iter()
                .map(|var| format!("?{var}"))
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
    let _ = write!(label, "{}", edge_text(reference, key));
    label
}

fn edge_text(reference: Option<&ReferenceEdge>, key: Option<&JoinKey>) -> String {
    match (reference, key) {
        (Some(edge), Some(key)) => format!(" via ?{}.{} by {key}", edge.holder, edge.slot),
        (Some(edge), None) => format!(" via ?{}.{}", edge.holder, edge.slot),
        (None, Some(key)) => format!(" by {key}"),
        (None, None) => String::new(),
    }
}

// ---------------------------------------------------------------------------
// Ledger and declined
// ---------------------------------------------------------------------------

fn ledger(plan: &Plan, out: &mut String) {
    let total = plan.obligations.len();
    // Saturating: an obligation id the ledger does not have must not panic a
    // renderer whose whole job is to be read.
    let discharged = total.saturating_sub(plan.residual.len());
    if plan.residual.is_empty() {
        let _ = writeln!(
            out,
            "\n ledger    obligations {discharged} / {total} discharged · residual: none"
        );
        return;
    }
    let _ = writeln!(
        out,
        "\n ledger    obligations {discharged} / {total} discharged"
    );
    let _ = writeln!(out, "           residual");
    for id in &plan.residual {
        match plan.obligations.get(*id) {
            Some(obligation) => {
                let _ = writeln!(out, "             o{id}  {obligation}");
            }
            None => {
                let _ = writeln!(out, "             o{id}  (not in the ledger)");
            }
        }
    }
}

fn declined_section(plan: &Plan, declined: &[(&'static str, NodeId, String)], out: &mut String) {
    if declined.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n declined");
    for (rule, node, why) in declined {
        // The node by the label its tree line carries, not by an id the tree
        // never shows.
        let label = match plan.nodes.get(*node) {
            Some(_) => node_label(plan, *node).0,
            None => format!("n{node}"),
        };
        let _ = writeln!(out, "   {rule}  {label}  {why}");
    }
}

#[cfg(test)]
mod tests {

    /// A schema with the two classes and the slots the tests read, in the same
    /// shape the planner's own tests build theirs in.
    fn schema() -> linkml_schemaview::schemaview::SchemaView {
        let yaml = r#"
id: https://data.infrabel.be/asset360
name: asset360
prefixes:
  asset360:
    prefix_reference: https://data.infrabel.be/asset360/
default_prefix: asset360
default_range: string
classes:
  Track:
    class_uri: asset360:Track
    attributes:
      asset360_uri:
        identifier: true
      name:
        range: string
      hasLength:
        range: float
      refersToLine:
        range: Line
  Line:
    class_uri: asset360:Line
    attributes:
      asset360_uri:
        identifier: true
      name:
        range: string
"#;
        let definition: linkml_meta::SchemaDefinition =
            serde_path_to_error::deserialize(serde_yml::Deserializer::from_str(yaml))
                .expect("the test schema parses");
        let mut view = linkml_schemaview::schemaview::SchemaView::new();
        view.add_schema(definition).expect("the test schema loads");
        view
    }

    fn pretty(query: &str) -> String {
        let view = schema();
        let parsed =
            crate::sparql_scoper::parse_query(query, Some(&view)).expect("the query parses");
        let dataset = crate::sparql_dataset::dataset_with(
            linkml_runtime::schema_rdf::TypeInference::IS_A,
            &[],
            &[],
        );
        crate::sparql_plan::pretty_plan_text(&parsed, &view, &dataset).expect("the query plans")
    }

    /// The join+filter query: the tree shows the cut, the ledger balances, and
    /// the verdict names the split.
    #[test]
    fn a_join_and_filter_shows_both_lanes() {
        let text = pretty(
            "SELECT ?t ?line WHERE { ?t a asset360:Track ; asset360:hasLength ?len ; \
             asset360:refersToLine ?line . ?line a asset360:Line . FILTER(?len > 1000) }",
        );
        assert!(text.contains("verdict"), "{text}");
        assert!(text.contains("⋈"), "{text}");
        assert!(text.contains("▦ sql"), "{text}");
        assert!(text.contains("⚙ engine"), "{text}");
        // The route word is the pipeline's own: the statement's rows, the
        // engine's finish.
        assert!(text.contains("route: rows"), "{text}");
        // The tags begin in the fixed column, straight down the tree; a label
        // too long for the column pushes its tag along, never pulls it back.
        let mut starts = Vec::new();
        for line in text.lines() {
            for tag in ["▦ sql", "⚙ engine"] {
                if let Some(at) = line.find(tag) {
                    starts.push(at);
                }
            }
        }
        assert!(!starts.is_empty(), "{text}");
        assert_eq!(
            starts.iter().min().copied(),
            Some(super::TAG_COLUMN),
            "{text}"
        );
        assert!(starts.iter().all(|at| *at >= super::TAG_COLUMN), "{text}");
        assert!(
            text.contains("ledger    obligations 5 / 5 discharged"),
            "{text}"
        );
        // An equality join between two stars does not lower to one statement:
        // the tree is the plan the rules derived, refined but not executed,
        // and says so.
        let fallback = pretty(
            "SELECT ?t ?l WHERE { ?t a asset360:Track ; asset360:name ?n . ?l a asset360:Line ; asset360:name ?n }",
        );
        assert!(fallback.contains("route: fallback"), "{fallback}");
        assert!(fallback.contains("not executed"), "{fallback}");
        // The scan's reads hang under the scan, slot by slot.
        assert!(text.contains("hasLength ⟶ ?len"), "{text}");
        assert!(text.contains("refersToLine ⟶ ?line"), "{text}");
    }

    /// A query SQL answers alone carries no engine tag at all, and says so in
    /// the header.
    #[test]
    fn a_statement_route_has_no_engine_lane() {
        let text = pretty("SELECT ?s ?name WHERE { ?s a asset360:Track ; asset360:name ?name }");
        assert!(text.contains("route: statement"), "{text}");
        assert!(!text.contains("⚙ engine"), "{text}");
        assert!(
            text.contains("ledger    obligations 2 / 2 discharged"),
            "{text}"
        );
        // A wrapper over the projection does not hide it from the header.
        let limited = pretty(
            "SELECT DISTINCT ?s ?name WHERE { ?s a asset360:Track ; asset360:name ?name } LIMIT 5",
        );
        assert!(limited.contains("SELECT ?s ?name"), "{limited}");
        // An ASK carries its form, not a projection.
        let ask = pretty("ASK { ?s a asset360:Track }");
        assert!(ask.contains("ASK"), "{ask}");
        // A query with no record scope is a sentence, not an error: the
        // schema-graph route answers it.
        let unscoped = pretty(
            "SELECT ?c WHERE { GRAPH <urn:graph:schema> { ?c rdfs:subClassOf asset360:Asset } }",
        );
        assert!(unscoped.contains("schema-graph route"), "{unscoped}");
        assert!(unscoped.contains("route: schema"), "{unscoped}");
    }

    /// A union is fetched, not answered: the tree still shows the SQL lane.
    #[test]
    fn a_union_is_a_fetch() {
        let text =
            pretty("SELECT ?s WHERE { { ?s a asset360:Track } UNION { ?s a asset360:Line } }");
        assert!(text.contains("▦ sql"), "{text}");
        assert!(text.contains("union"), "{text}");
        assert!(text.contains("route: fetch"), "{text}");
    }

    /// The aggregate shape: the group line carries keys and measures.
    #[test]
    fn an_aggregate_shows_its_group() {
        let text = pretty(
            "SELECT ?name (COUNT(*) AS ?n) WHERE { ?s a asset360:Track ; \
             asset360:name ?name } GROUP BY ?name",
        );
        assert!(text.contains("group by ?name"), "{text}");
        assert!(text.contains("?n ← COUNT(*)"), "{text}");
    }
}
