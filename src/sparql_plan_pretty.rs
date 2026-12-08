//! How a plan prints: the one printout a [`Plan`] has, naive or refined.
//!
//! `Plan`'s `Display` is [`plan_text`]: the plan as a tree, scans and matches
//! as leaves and the operators above them as branches, so a join's two sides
//! sit under the join. Every node carries
//!
//! * an **executor tag** (`▦ sql` / `⚙ engine`) beginning in a fixed column,
//!   so the SQL/engine cut is a straight line down the tree;
//! * the **obligations it discharges** (`o0 o1`), after the tag. Node ids
//!   change from the naive plan to the refined one; obligation ids do not, so
//!   they are how a reader follows a triple from the naive plan's `match` into
//!   the refined plan's scan.
//!
//! Below the tree: the obligations, counted and listed with the residual
//! marked, and the lifting rules' rewrites when any fired. Node ids appear
//! nowhere: a note that names a node by id is rewritten to the label its tree
//! line carries.
//!
//! What the pipeline *did* with a plan -- the route, the verdict, whether the
//! plan is what ran -- is not a property of the plan, so it is not in
//! `Display`. [`render`] puts it above the plan, for
//! [`crate::sparql_plan::refined_plan_text`].

use std::fmt::Write as _;

use unicode_width::UnicodeWidthStr;

use crate::sparql_plan::Refinement;
use crate::sparql_refine::{
    Executor, Expr, JoinKey, NodeId, Plan, PlanOp, QueryForm, ReferenceEdge, SlotPresence,
};

/// The column the executor tag sits in, so tags form a straight line down the
/// tree and the cut between the SQL subplan and the engine's is legible at a
/// glance. Labels longer than the column push their tag along; nothing is
/// truncated.
const TAG_COLUMN: usize = 72;

/// The most candidates a filter's `IN` list prints on its own line; a longer
/// list prints one value a line under the filter.
const IN_INLINE: usize = 3;

/// The width the verdict wraps at. The pipeline's notes are sentences and stay
/// one sentence, but a 200-character line is a wall, not a page.
const VERDICT_WIDTH: usize = 100;

/// The columns the verdict's label occupies (" verdict   "), so a wrapped
/// line's continuation aligns under the first and every line stays inside
/// [`VERDICT_WIDTH`].
const VERDICT_INDENT: usize = 11;

/// The display width of `text`: the column a terminal or editor puts it at.
/// Character counts are not display width -- CJK names and emoji-presentation
/// `⚙` are twice as wide as they are long (review Qwen 6).
fn width(text: &str) -> usize {
    UnicodeWidthStr::width(text)
}

/// A plan, as text a human reads: the tree, then its obligations. What
/// `Plan`'s `Display` prints -- the one printout a plan has, naive or refined.
pub(crate) fn plan_text(plan: &Plan) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Plan ({} → {})",
        plan.form.as_str(),
        plan.form.expects()
    );
    if let Some(root) = plan.nodes.len().checked_sub(1) {
        render_node(plan, root, "  ", None, &mut out);
        // The tree is walked from the root; a node no path from the root
        // reaches would be missing from it, and a printout that leaves out a
        // node of the plan is not the plan. Each such node is printed with
        // what hangs under it.
        let mut reached = vec![false; plan.nodes.len()];
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            if !std::mem::replace(&mut reached[id], true) {
                stack.extend(plan.nodes[id].op.input_ids());
            }
        }
        let mut below_another = vec![false; plan.nodes.len()];
        for node in &plan.nodes {
            for input in node.op.input_ids() {
                below_another[input] = true;
            }
        }
        let unreached: Vec<NodeId> = (0..plan.nodes.len())
            .filter(|id| !reached[*id] && !below_another[*id])
            .collect();
        if !unreached.is_empty() {
            let _ = writeln!(out, "\nnot reached from the root");
            for id in unreached {
                render_node(plan, id, "  ", None, &mut out);
            }
        }
    }
    obligations(plan, &mut out);
    rewrites(plan, &mut out);
    out
}

/// The refined plan and the pipeline's verdict on it, as one page: header,
/// verdict, the plan as its `Display` prints it, and the declined rules when
/// there are any.
///
/// `declined` is [`crate::sparql_rules::declined`]'s output for this plan,
/// computed by the caller because it needs the schema. `schema_route` says the
/// refusal is the schema-graph route's answer rather than a refusal the
/// pipeline stands by -- decided by the caller from the endpoint's own
/// predicate, because the renderer holds sentences, not error variants.
pub(crate) fn render(
    plan: &Plan,
    refinement: &Refinement,
    declined: &[(&'static str, NodeId, String)],
    refusal: Option<&str>,
    schema_route: bool,
) -> String {
    let mut out = String::new();
    header(plan, refinement, refusal, schema_route, &mut out);
    verdict(plan, refinement, refusal, &mut out);
    caption(refinement, refusal, schema_route, &mut out);
    out.push_str(&plan_text(plan));
    declined_section(plan, declined, &mut out);
    out
}

// ---------------------------------------------------------------------------
// Header and verdict
// ---------------------------------------------------------------------------

fn header(
    plan: &Plan,
    refinement: &Refinement,
    refusal: Option<&str>,
    schema_route: bool,
    out: &mut String,
) {
    let subject = match &plan.form {
        QueryForm::Select => projection(plan, "SELECT"),
        QueryForm::Describe => projection(plan, "DESCRIBE"),
        form => form.as_str().to_owned(),
    };
    // The route a refusal gets is decided by the caller's predicate, not by
    // the sentence's shape (review N1): the renderer is told, not guesses
    // again.
    let route = match refusal {
        Some(_) if schema_route => "schema",
        Some(_) => "refused",
        None => route_tag(refinement),
    };
    let pad = " ".repeat(
        TAG_COLUMN
            .saturating_sub(width(&subject) + "route: ".len())
            .max(1),
    );
    let line = format!(" {subject}{pad}route: {route}");
    let _ = writeln!(out, "{line}");
    // The rule is at least as wide as the header, so a long projection does
    // not run past it.
    let _ = writeln!(out, "{}", "═".repeat(TAG_COLUMN.max(width(&line))));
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
    // A note can run past 200 characters; wrap it, with the continuation
    // lines aligned under the first (review Opus 4). The wrap budget is the
    // margin minus the label indent, so every line -- first or continuation --
    // stays inside `VERDICT_WIDTH` columns.
    let lines = wrap_words(&sentence, VERDICT_WIDTH - VERDICT_INDENT);
    let _ = writeln!(out, " verdict   {}", lines[0]);
    for continuation in &lines[1..] {
        let _ = writeln!(out, "{}{continuation}", " ".repeat(VERDICT_INDENT));
    }
    let _ = writeln!(out);
}

/// Wrap `text` into lines no wider than `width` display columns, breaking at
/// spaces. A word wider than the line keeps its own line: nothing is
/// truncated, because the sentence is the plan's account and may not lose a
/// word to the margin.
fn wrap_words(text: &str, max_width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    for word in text.split(' ') {
        if !current.is_empty() && width(&current) + 1 + width(word) > max_width {
            lines.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(word);
    }
    if !current.is_empty() {
        lines.push(current);
    }
    if lines.is_empty() {
        lines.push(String::new());
    }
    lines
}

/// Resolve every standalone `n<id>` in `text` to the label `id`'s tree line
/// carries; an id the plan does not have stays as it was written.
fn rewrite_node_ids(plan: &Plan, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        // A `?n1` or `$n1` is a variable the query carries, not the pipeline's
        // node id (review N2): `n`-prefixed variables are common, and the
        // suggested rewrites a refusal suggests are the text the user is meant
        // to copy, so they must not come out nonsense.
        let standalone = chars[i] == 'n'
            && i + 1 < chars.len()
            && chars[i + 1].is_ascii_digit()
            && (i == 0
                || !(chars[i - 1].is_alphanumeric()
                    || chars[i - 1] == '_'
                    || chars[i - 1] == '?'
                    || chars[i - 1] == '$'));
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

/// What became of the plan, when it is not what production runs: on the
/// schema route or a refusal there is no scoper fetch for production to answer
/// over (review N3), and on a fallback the scoper's fetch is what runs.
fn caption(refinement: &Refinement, refusal: Option<&str>, schema_route: bool, out: &mut String) {
    let caption = match refusal {
        Some(_) if schema_route => "production answers from the schema graph",
        Some(_) => "production refuses this query",
        None if matches!(refinement, Refinement::Fallback { .. }) => {
            "production answers over the scoper's fetch"
        }
        None => return,
    };
    let _ = writeln!(out, " (this plan is not executed — {caption})\n");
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
    // the column pushes its tag along. Display width, not character count
    // (review Qwen 6).
    let prefix = width(indent) + width(connector) + width(&label);
    let pad = " ".repeat(TAG_COLUMN.saturating_sub(prefix).max(1));
    // The obligations this node discharges, after its tag: how a reader
    // follows one triple from the naive plan's `match` into the refined
    // plan's scan, since node ids change between the two and obligation ids
    // do not.
    let claims = if node.discharges.is_empty() {
        String::new()
    } else {
        format!(
            "  {}",
            node.discharges
                .iter()
                .map(|id| format!("o{id}"))
                .collect::<Vec<_>>()
                .join(" ")
        )
    };
    let tag = format!("{tag:<8}{claims}");
    let line = format!("{indent}{connector}{label}{pad}{tag}");
    let _ = writeln!(out, "{}", line.trim_end());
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
            // The inference the records are read under, as the matches it
            // replaced carried it.
            if let Some(tag) = crate::sparql_refine::inference_tag(plan.data_inference) {
                let _ = write!(label, " [{tag}]");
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
            // The other classes the scan reads, by name: a sub-line rather
            // than the label, because a family can be wide. Under
            // `IS_A_AND_MIXINS` they are mixin users too, so the line says
            // what is read, not why.
            let others: Vec<String> = classes
                .iter()
                .filter(|class| *class != class_uri)
                .map(|class| crate::sparql_plan::shorten(class))
                .collect();
            if !others.is_empty() {
                subs.push(format!("+ {}", others.join(", ")));
            }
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
                    sub.push_str(" (optional)");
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
        PlanOp::Filter { condition, .. } => match condition {
            // A membership test the rules built from a schema table can list
            // dozens of IRIs; on one line that is a wall. Past a handful, the
            // label says how many and the values hang under it, one a line,
            // the way a scan's slots do. Nothing is dropped.
            Expr::In { value, candidates } if candidates.len() > IN_INLINE => (
                format!("filter ({value} IN {} values)", candidates.len()),
                candidates
                    .iter()
                    .map(|candidate| crate::sparql_plan::shorten(&candidate.to_string()))
                    .collect(),
            ),
            _ => (format!("filter {condition}"), Vec::new()),
        },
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
            // The plan's own description, in the plan's own context, so the
            // `[inference]`/`[is_a]`/`[schema graph]` tags the diagnostic
            // printout carries are here too (review Opus 5).
            format!(
                "{} {}",
                node_op.kind(),
                crate::sparql_refine::PlanOp::describe_in_plan(plan, id)
            )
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

/// The obligations: how many the plan discharges, then each one by id, the
/// ids the tree's claims name. A residual obligation -- one no node claims --
/// is marked where it is listed.
fn obligations(plan: &Plan, out: &mut String) {
    let total = plan.obligations.len();
    // Saturating: an obligation id the ledger does not have must not panic a
    // renderer whose whole job is to be read.
    let discharged = total.saturating_sub(plan.residual.len());
    let residual = if plan.residual.is_empty() {
        "residual: none".to_owned()
    } else {
        format!(
            "residual: {}",
            plan.residual
                .iter()
                .map(|id| format!("o{id}"))
                .collect::<Vec<_>>()
                .join(" ")
        )
    };
    let _ = writeln!(
        out,
        "\nobligations  {discharged} / {total} discharged · {residual}"
    );
    for (id, obligation) in plan.obligations.iter().enumerate() {
        let mark = if plan.residual.contains(&id) {
            "  ← residual"
        } else {
            ""
        };
        let _ = writeln!(out, "  o{id:<3} {obligation}{mark}");
    }
    for id in &plan.residual {
        if *id >= total {
            let _ = writeln!(out, "  o{id:<3} (not in the ledger)  ← residual");
        }
    }
}

/// What the lifting rules did, in the order they fired, with the nodes they
/// name by the label their tree line carries.
fn rewrites(plan: &Plan, out: &mut String) {
    if plan.rewrites.is_empty() {
        return;
    }
    let _ = writeln!(out, "\nrewrites");
    for rewrite in &plan.rewrites {
        let text = rewrite_node_ids(plan, &plan.render_node_refs(rewrite));
        let _ = writeln!(out, "  {text}");
    }
}

pub(crate) fn declined_section(
    plan: &Plan,
    declined: &[(&'static str, NodeId, String)],
    out: &mut String,
) {
    if declined.is_empty() {
        return;
    }
    let _ = writeln!(out, "\ndeclined");
    for (rule, node, why) in declined {
        // The node by the label its tree line carries, not by an id the tree
        // never shows.
        let label = match plan.nodes.get(*node) {
            Some(_) => node_label(plan, *node).0,
            None => format!("n{node}"),
        };
        // The guard's sentence names nodes by id too (review Opus 4): the
        // same rewrite the verdict gets, so `n2` becomes the label its tree
        // line carries.
        let why = rewrite_node_ids(plan, why);
        let _ = writeln!(out, "  {rule}  {label}  {why}");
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
        crate::sparql_plan::refined_plan_text(&parsed, &view, &dataset).expect("the query plans")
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
        // Measured in characters from the line's start, not bytes: nested
        // lines begin with multi-byte connectors, and a byte offset would
        // pass the column trivially (review Opus 3).
        let mut starts = Vec::new();
        for line in text.lines() {
            for tag in ["▦ sql", "⚙ engine"] {
                if let Some(at) = line.find(tag) {
                    starts.push(line[..at].chars().count());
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
        // And a line pins the column exactly, so the alignment is not merely
        // "at or past".
        assert!(starts.contains(&super::TAG_COLUMN), "{text}");
        // The ledger balances: every obligation discharged, whatever the plan
        // has. Read off the line rather than pinned to a hand-counted total
        // (review Qwen 8).
        let (discharged, total) = ledger(&text);
        assert_eq!(discharged, total, "{text}");
        assert!(total > 0, "{text}");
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
        assert!(text.contains("obligations  2 / 2 discharged"), "{text}");
        // A wrapper over the projection does not hide it from the header.
        let limited = pretty(
            "SELECT DISTINCT ?s ?name WHERE { ?s a asset360:Track ; asset360:name ?name } LIMIT 5",
        );
        assert!(limited.contains("SELECT ?s ?name"), "{limited}");
        // An ASK carries its form, not a projection.
        let ask = pretty("ASK { ?s a asset360:Track }");
        assert!(ask.contains("ASK"), "{ask}");
        // A query with no record scope and no schema graph to read is a
        // refusal, not an answer (review N1): the page says the pipeline
        // refused it, rather than claiming the schema-graph route answered.
        let unscoped = pretty(
            "SELECT ?c WHERE { GRAPH <urn:graph:schema> { ?c rdfs:subClassOf asset360:Asset } }",
        );
        assert!(unscoped.contains("route: refused"), "{unscoped}");
        assert!(unscoped.contains("Refused by the pipeline"), "{unscoped}");
        assert!(!unscoped.contains("schema-graph route"), "{unscoped}");
    }

    /// A query that reads only the schema graph is answered by that route --
    /// and only then (review N1): the predicate the endpoint itself applies,
    /// not the refusal sentence's prefix, decides which sentence the page
    /// shows.
    #[test]
    fn a_schema_graph_query_is_answered_by_the_schema_route() {
        let view = schema();
        let parsed = crate::sparql_scoper::parse_query(
            "SELECT ?c WHERE { GRAPH <https://data.infrabel.be/asset360/schema> \
             { ?c rdfs:subClassOf owl:Class } }",
            Some(&view),
        )
        .expect("the query parses");
        let dataset = crate::sparql_dataset::dataset_with(
            linkml_runtime::schema_rdf::TypeInference::IS_A,
            &[],
            &[(
                "https://data.infrabel.be/asset360/schema",
                linkml_runtime::schema_rdf::TypeInference::ASSERTED,
            )],
        );
        let text = crate::sparql_plan::refined_plan_text(&parsed, &view, &dataset)
            .expect("the query plans");
        assert!(text.contains("route: schema"), "{text}");
        assert!(
            text.contains("Answered by the schema-graph route"),
            "{text}"
        );
        // The caption depends on the route (review N3): there is no scoper
        // fetch on this route, so the page does not claim one.
        assert!(
            text.contains("production answers from the schema graph"),
            "{text}"
        );
        assert!(!text.contains("scoper's fetch"), "{text}");
    }

    /// The other half of review N1: an untyped star is a data query, and the
    /// pipeline refuses it. The page must not say it is answered.
    #[test]
    fn an_untyped_star_is_a_refusal_not_an_answer() {
        let text = pretty("SELECT ?s ?n WHERE { ?s asset360:name ?n }");
        assert!(text.contains("route: refused"), "{text}");
        assert!(text.contains("Refused by the pipeline"), "{text}");
        assert!(!text.contains("schema-graph route"), "{text}");
        // The refusal's advice is the text the user copies, and it survives
        // the page intact.
        assert!(text.contains("asset360:name ?n"), "{text}");
    }

    /// Node-id rewriting (review N2): a variable named `?n1` or `$n2` is the
    /// query's, not the pipeline's, and the suggested rewrites must not come
    /// out nonsense; a real id still becomes its tree label, and an id the
    /// plan does not have stays as written.
    #[test]
    fn node_id_rewrites_leave_variables_alone() {
        let view = schema();
        let parsed = crate::sparql_scoper::parse_query(
            "SELECT ?s ?name WHERE { ?s a asset360:Track ; asset360:name ?name }",
            Some(&view),
        )
        .expect("the query parses");
        let dataset = crate::sparql_dataset::dataset_with(
            linkml_runtime::schema_rdf::TypeInference::IS_A,
            &[],
            &[],
        );
        let plan = crate::sparql_refine::naive_plan(&parsed, &dataset).expect("the plan builds");
        let rewritten = super::rewrite_node_ids(
            &plan,
            "n0 meets n1, but ?n1 and $n2 are variables; n99 is unknown",
        );
        assert!(rewritten.contains("?n1"), "{rewritten}");
        assert!(rewritten.contains("$n2"), "{rewritten}");
        assert!(!rewritten.contains("n0"), "{rewritten}");
        assert!(rewritten.contains("n99"), "{rewritten}");
        // And the real id became its label, not itself.
        assert!(!rewritten.contains(" n1 "), "{rewritten}");
    }

    /// The declined section and a non-empty residual (review Opus 8): the
    /// section renders, the guard's node id becomes the tree's label, and the
    /// ledger says what is left.
    #[test]
    fn a_declined_rule_and_a_residual_render_for_a_reader() {
        let view = schema();
        let parsed = crate::sparql_scoper::parse_query(
            "SELECT ?t ?line WHERE { ?t a asset360:Track ; asset360:refersToLine ?line }",
            Some(&view),
        )
        .expect("the query parses");
        let dataset = crate::sparql_dataset::dataset_with(
            linkml_runtime::schema_rdf::TypeInference::IS_A,
            &[],
            &[],
        );
        let mut plan =
            crate::sparql_refine::naive_plan(&parsed, &dataset).expect("the plan builds");
        // One obligation left, and one the ledger does not know: both render,
        // neither panics.
        plan.residual = vec![0, 99];
        let declined = vec![(
            "page_below_one_to_one",
            1,
            "G3a: n1 (join) is not one-to-one".to_owned(),
        )];
        let text = super::render(
            &plan,
            &crate::sparql_plan::Refinement::Used(None),
            &declined,
            None,
            false,
        );
        assert!(text.contains("declined"), "{text}");
        assert!(text.contains("page_below_one_to_one"), "{text}");
        // The guard's sentence names a node by id; the page shows the label
        // the tree carries instead (review Opus 4).
        assert!(!text.contains("G3a: n1"), "{text}");
        // The residual renders with its obligation ids, which the module doc
        // keeps on purpose (review Qwen 3).
        assert!(text.contains("residual"), "{text}");
        assert!(text.contains("o0"), "{text}");
        assert!(text.contains("(not in the ledger)"), "{text}");
        let (discharged, total) = ledger(&text);
        assert_eq!(total - discharged, 2, "{text}");
    }

    /// CONSTRUCT and DESCRIBE carry their forms in the header (review Opus 8:
    /// neither was tested).
    #[test]
    fn construct_and_describe_carry_their_forms() {
        let describe = pretty("DESCRIBE ?t WHERE { ?t a asset360:Track }");
        assert!(describe.contains("DESCRIBE ?t"), "{describe}");
        let construct = pretty(
            "CONSTRUCT { ?s asset360:name ?n } WHERE { ?s a asset360:Track ; asset360:name ?n }",
        );
        assert!(construct.contains("CONSTRUCT"), "{construct}");
        assert!(construct.contains("construct"), "{construct}");
    }

    /// The verdict wraps at the margin rather than running to 200 columns
    /// (review Opus 4), and never loses a word.
    #[test]
    fn the_verdict_wraps_at_the_margin() {
        let long: String = (0..60).map(|i| format!("word{i} ")).collect();
        let lines = super::wrap_words(long.trim_end(), 100);
        assert!(lines.len() > 1, "{lines:?}");
        for line in &lines {
            assert!(line.chars().count() <= 100, "{line}");
        }
        // Nothing lost: every word survives.
        let rejoined = lines.join(" ");
        for i in 0..60 {
            assert!(rejoined.contains(&format!("word{i}")), "{rejoined}");
        }
    }

    /// The ledger line, read off the page: how many obligations were
    /// discharged of how many.
    fn ledger(text: &str) -> (usize, usize) {
        let line = text
            .lines()
            .find(|line| line.contains("obligations "))
            .expect("the page carries a ledger line");
        let rest = line.split("obligations ").nth(1).expect("a ledger line");
        let mut parts = rest.split_whitespace();
        let discharged: usize = parts.next().expect("a count").parse().expect("a count");
        assert_eq!(parts.next(), Some("/"), "{line}");
        let total: usize = parts.next().expect("a count").parse().expect("a count");
        (discharged, total)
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
