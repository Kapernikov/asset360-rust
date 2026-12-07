//! The naive plan: the query, faithfully, with nothing pushed down.
//!
//! The single-pass planner this replaced decided pushdown once, for the query
//! as a whole: `analyse_pushdown` answered eligible or blocked, and one filter
//! it could not express in SQL cost the entire grouping. That cliff is a
//! property of *when* the decision is made. A planner that starts from "the
//! engine does everything" and moves work down one step at a time ends
//! wherever it runs out of rules, which is partial pushdown by construction.
//!
//! This module is the starting point of that: the algebra as the query wrote
//! it, every node tagged [`Executor::Engine`], nothing folded. Three things
//! make it expressible where the operator set in [`crate::sparql_ops`] does
//! not:
//!
//! * an [`Expr`] tree that holds anything spargebra parsed -- `REGEX`,
//!   arithmetic, a function call -- so "can this be pushed" stops being a fact
//!   decided during scoping and becomes a question asked of a node
//!   ([`Expr::to_sql`], which is partial);
//! * nodes for the constructs SQL cannot do at all -- union, minus, a left
//!   join as an operator, a property path, a bind, a sub-select -- so a
//!   refusal becomes "no rule pushed this" rather than a verdict code;
//! * an [`Executor`] tag per node, which a rule flips bottom-up, and an
//!   [`OutputKind`] per node so `CONSTRUCT` / `DESCRIBE` / `ASK` are
//!   representable before they are pushable.
//!
//! **The vocabulary is [`crate::sparql_plan`]'s**: an *obligation* is one
//! thing the query demands, to *discharge* one is for a node to take care of
//! it, and the *residual* is whatever no node took care of. A naive plan
//! discharges everything -- it is already correct, being what the endpoint
//! does today when nothing is pushed -- so its residual is empty.
//!
//! # Why this is a second artifact rather than a change to `ExecutionPlan`
//!
//! An [`crate::sparql_plan::ExecutionPlan`] is passes made of operators, and
//! it is what `views.py` and `sql_builder.py` read. Refinement works in a
//! different shape — one tree cut by a frontier — and
//! [`crate::sparql_plan::plan_query_refined`] *lowers* the refined tree into
//! those operators, so the two artifacts stay separate: this module's [`Plan`]
//! is what the rules rewrite, an `ExecutionPlan` is what the callers render.
//!
//! Historically this separation also bought safety. While a second, single-pass
//! planner still existed, nothing here was reachable from it, so the machinery
//! could be added without changing an answer. That planner is gone and
//! refinement is the only one; the split now survives only because it is the
//! rules' shape versus the renderers'.
//!
//! # The invariants
//!
//! Four are the design's, re-checked after every rule application because a
//! rule that forgets to move an obligation, claims one twice, or reparents a
//! node without renumbering must fail a check rather than quietly answer a
//! different question:
//!
//! 1. [`Plan::ledger_balances`] -- every obligation discharged exactly once.
//! 2. [`Plan::well_formed`] -- every node's inputs precede it.
//! 3. [`Plan::frontier_is_a_cut`] -- no `Sql` node above an `Engine` node,
//!    since SQL cannot consume engine output.
//! 4. [`Plan::root_matches_form`] -- the root's output kind is what the query
//!    form produces.
//!
//! There is a fifth, and it is the reason [`ScanSlot`] carries `multivalued`
//! rather than a bare slot name. 28d states the fold rule's precondition --
//! fold a multivalued slot only together with its unnest -- and says no
//! invariant can catch a violation, because the obligations are still all
//! claimed exactly once by the right nodes. That is true of a scan whose slots
//! are just names: multiplicity is then a fact about the schema, and the plan
//! cannot see it. Carrying it on the slot makes the check local, so
//! [`Plan::fanout_restored`] catches the missing unnest that would otherwise
//! only show up as a count of 1 where the answer was 3.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

use crate::sparql_dataset::{DatasetSpec, GraphReads, QueryGraphs};
use linkml_runtime::schema_rdf::{TypeInference, type_family};
use linkml_schemaview::schemaview::SchemaView;

use spargebra::Query;
use spargebra::algebra::{
    AggregateExpression, Expression, GraphPattern, OrderExpression, PropertyPathExpression,
};
use spargebra::term::{GroundTerm, NamedNodePattern, Term, TermPattern, TriplePattern, Variable};

pub use crate::sparql_ops::SlotReading;
use crate::sparql_plan::{LedgerError, Obligation, ObligationId, obligation_of_triple, shorten};
use crate::sparql_scoper::{FilterCondition, LikeAnchor, PushForm, ScopeError, literal_pushable};

/// Index into [`Plan::nodes`]. Printed as `n0`, `n1`, ... so a reader can
/// follow a node's inputs by eye, the way `o0`, `o1` work for obligations.
pub type NodeId = usize;

/// A node's identity, which survives renumbering.
///
/// [`NodeId`] is a *position*: an index into [`Plan::nodes`] that every
/// removal renumbers. Evidence a rule records about a node -- an obligation's
/// provenance, a join occurrence, a transfer step -- has to outlive the next
/// rewrite, so it names the node by this key instead. Allocated from a
/// counter on the plan and never reused; [`Plan::node`] resolves it to the
/// current position, or through [`Plan::retired`] to the node that took its
/// work over. Zero is "not yet assigned": a node built by a rule gets its key
/// when [`Plan::rebuild`] installs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeKey(pub usize);

impl NodeKey {
    /// The placeholder a freshly built node carries until the plan installs
    /// it. Never the key of a node in a plan.
    pub const UNASSIGNED: NodeKey = NodeKey(0);

    /// A reference to this node in a log line a rule writes: printed as the
    /// node's position *when the plan is printed* ([`Plan::render_node_refs`]),
    /// so a later rewrite that renumbers the plan does not make it lie.
    pub fn reference(&self) -> String {
        format!("⟦{}⟧", self.0)
    }
}

impl fmt::Display for NodeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "k{}", self.0)
    }
}

// ---------------------------------------------------------------------------
// Executor, output kind, query form
// ---------------------------------------------------------------------------

/// Who runs a node.
///
/// The naive plan sets every node to [`Executor::Engine`]; rules flip nodes to
/// [`Executor::Sql`], bottom up. The tag partitions the tree at the frontier:
/// the maximal `Sql` subtree becomes the statement, the rest is the engine's.
///
/// This is what [`crate::sparql_ops::Enforcement`] collapses into once the
/// split is load-bearing. A node is `Sql` while the engine also re-applies it
/// -- [`crate::sparql_ops::Enforcement::Narrows`] -- because the engine leg
/// re-runs the whole original query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Executor {
    Sql,
    Engine,
}

impl Executor {
    /// The one-character column in a plan printout, as 28d writes it.
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Sql => "[S]",
            Self::Engine => "[E]",
        }
    }
}

/// What a node produces.
///
/// Carried per node so the query forms can sit as shaping nodes at the top of
/// a plan without disturbing the frontier below them. A `CONSTRUCT` whose plan
/// roots in a `Project` is a planner bug, and before this it would have been
/// caught by nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputKind {
    /// A solution sequence: variable bindings. Everything the endpoint
    /// answers today.
    Solutions,
    /// An RDF graph.
    Triples,
    /// A single boolean.
    Boolean,
}

impl fmt::Display for OutputKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Solutions => "solutions",
            Self::Triples => "triples",
            Self::Boolean => "boolean",
        })
    }
}

/// Which of the four query forms a plan answers.
///
/// SPARQL Update is permanently out of scope -- writes reach golden records
/// through publish, which validates -- so there is no fifth variant and a plan
/// is a tree to be evaluated rather than a program with effects. That is what
/// lets a rule reorder or duplicate work freely, and what makes executing a
/// plan twice (rules on, rules off) a valid test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryForm {
    Select,
    Construct,
    Describe,
    Ask,
}

impl QueryForm {
    pub fn of(query: &Query) -> Self {
        match query {
            Query::Select { .. } => Self::Select,
            Query::Construct { .. } => Self::Construct,
            Query::Describe { .. } => Self::Describe,
            Query::Ask { .. } => Self::Ask,
        }
    }

    /// The output kind this form produces, which the plan's root must match.
    pub fn expects(&self) -> OutputKind {
        match self {
            Self::Select => OutputKind::Solutions,
            Self::Construct | Self::Describe => OutputKind::Triples,
            Self::Ask => OutputKind::Boolean,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Construct => "CONSTRUCT",
            Self::Describe => "DESCRIBE",
            Self::Ask => "ASK",
        }
    }
}

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

/// A comparison, as the query wrote it.
///
/// Wider than [`crate::sparql_scoper::CmpOp`] on purpose. That type is the
/// four ordering comparisons only; `!=` maps to [`FilterCondition::Ne`]
/// directly rather than through a `CmpOp`, because its renderer owes an extra
/// `IS NOT NULL` that an ordering comparison does not -- see
/// [`CompareOp::as_condition`]. A naive plan has to hold the comparison the
/// query wrote regardless, so `Ne` is representable here whether or not the
/// rule below it can push it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

impl CompareOp {
    /// The condition SQL renders for this comparison against `value`, when
    /// there is one.
    ///
    /// The one mapping from SPARQL's comparison vocabulary to the renderer's,
    /// shared by [`Expr::to_sql`] and by the `HAVING` lowering.
    ///
    /// `!=` maps to [`FilterCondition::Ne`], and what that owes the renderer
    /// is not the same as `<>`: SPARQL's inequality is false for an unbound
    /// variable where SQL's `<>` on `NULL` is unknown, so a bare `<>` drops
    /// exactly the rows an `OPTIONAL` keeps and the groups whose aggregate is
    /// unbound. The renderer has to compensate -- `expr IS NOT NULL AND expr
    /// <> %s` -- which is why `Ne` is its own [`FilterCondition`] arm rather
    /// than `Cmp` with an operator string of `"<>"`: a renderer reading `Cmp`
    /// has no way to know it owes the extra `IS NOT NULL`, while a renderer
    /// reading `Ne` cannot render it without supplying one.
    pub fn as_condition(&self, value: String) -> Option<FilterCondition> {
        use crate::sparql_scoper::CmpOp;
        let op = match self {
            Self::Eq => return Some(FilterCondition::Eq(value)),
            Self::Ne => return Some(FilterCondition::Ne(value)),
            Self::Lt => CmpOp::Lt,
            Self::Lte => CmpOp::Lte,
            Self::Gt => CmpOp::Gt,
            Self::Gte => CmpOp::Gte,
        };
        Some(FilterCondition::Cmp { op, value })
    }

    /// The same comparison written the other way round: `3 < ?n` asks what
    /// `?n > 3` asks, so a flipped spelling is not a different question.
    pub fn flipped(&self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::Ne => Self::Ne,
            Self::Lt => Self::Gt,
            Self::Lte => Self::Gte,
            Self::Gt => Self::Lt,
            Self::Gte => Self::Lte,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Gt => ">",
            Self::Gte => ">=",
        }
    }
}

/// A value expression, as the query wrote it.
///
/// The point of the tree is that the pushable subset stops being a constant of
/// the planner and becomes the sum of what the rules accept: [`Expr::to_sql`]
/// is partial, and a rule declines what it cannot render.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// A SPARQL variable, without the `?`.
    Var(String),
    Literal(Term),
    /// A path from a star's root to a value: what the SQL side can read.
    ///
    /// Not producible from the query alone -- deciding that `?name` is
    /// `?s.hasName` needs the schema and the star decomposition. The rule that
    /// rewrites a [`Expr::Var`] into one of these is the filter rule, once a
    /// [`PlanOp::Scan`] below it says which slot binds the variable. Until
    /// then a naive filter cannot render, which is the honest answer: a
    /// variable is not a column.
    Slot {
        star_var: String,
        slot_path: Vec<String>,
        /// Which of the three values at that address this is. See
        /// [`SlotReading`]; without it the address is ambiguous on any
        /// multivalued slot.
        reading: SlotReading,
        /// Whether the scan that reads this slot requires the value or only
        /// allows it. See [`SlotPresence`].
        ///
        /// Carried the same way `reading` already is, rather than re-derived
        /// from the plan when a rule needs it: the fact lives on the
        /// [`ScanSlot`] a scan reads, and `sparql_rules::Visible::collect`
        /// already visits every such slot while building a
        /// `sparql_rules::SlotBinding` -- it used to read `slot.presence` and
        /// then drop it. A `!bound` filter is sound to push only on an
        /// `Optional` slot (a `Required` one's scan already enforces
        /// existence, so `!bound` on it is unsatisfiable and the plan has no
        /// way to state that), and that question is asked once a variable has
        /// already become a slot -- inside [`Expr::to_sql`], which does not
        /// see the scan, only the expression. Riding along on `Expr::Slot` is
        /// what makes the fact available there without widening `to_sql`'s
        /// own signature, the way `numeric` and `right_multivalued` already
        /// ride on other join and scan facts elsewhere in this crate.
        presence: SlotPresence,
    },
    Compare {
        op: CompareOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /// Membership, kept apart from a chain of `Or`s because SQL has `IN` and
    /// [`FilterCondition::In`] is what the renderer already speaks.
    In {
        value: Box<Expr>,
        candidates: Vec<Expr>,
    },
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    /// Anything else spargebra parsed as a call: `REGEX`, `BOUND`, `IF`,
    /// arithmetic, a user function. Kept whole so the engine can evaluate it
    /// and a rule can decline it.
    Function {
        name: String,
        args: Vec<Expr>,
    },
    /// A boundary restriction (op 3a): `?var` is the identity of a record
    /// of `class_uri`. Not an expression a query can contain -- it is what
    /// a rule places at a scope root with the semi-join proof and what op
    /// 3b carries down to the scan, where the fold reads it as the star's
    /// type. Written back for the oracle as `EXISTS { ?var a <class> }`.
    ///
    /// `inference` is the type inference of the match or scan the restriction was
    /// derived from: `?var` is a record whose `rdf:type`s *under that inference*
    /// include `class_uri`. The fold reads it as the inference of the scan it
    /// makes, so a restriction never changes which graph a star reads.
    InClass {
        var: String,
        class_uri: String,
        inference: TypeInference,
    },
    /// An expression carrying a graph pattern -- `EXISTS`, `NOT EXISTS` --
    /// kept as the text the query wrote.
    ///
    /// [`Expr::Function`] cannot hold one: its arguments are expressions, and
    /// a pattern is not one. Text rather than a nested plan because the only
    /// consumer that has to *evaluate* this is the engine, and the engine
    /// re-runs the original query string; a plan needs the expression in order
    /// to reason about it, and "there is an EXISTS here, and no rule pushes
    /// it" is the whole of that reasoning today.
    Opaque(String),
}

/// A comparison SQL can express, in the vocabulary the renderer already
/// speaks.
///
/// [`Expr::to_sql`] returns these rather than a string because SQL text needs
/// a table alias, a JSONB path and the slot's numeric-ness, none of which live
/// on an expression -- and a "SQL string" that is not runnable SQL is a trap
/// for the next reader. `sql_builder.py` renders a
/// (star, path, [`FilterCondition`]) triple already.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlCondition {
    pub star_var: String,
    pub slot_path: Vec<String>,
    pub condition: FilterCondition,
    /// Which value at that address the condition holds of. A renderer that
    /// ignores this renders a containment test as an equality on an array,
    /// which matches nothing.
    pub reading: SlotReading,
}

/// A condition SQL can ask whose shape is a *tree* rather than a conjunction.
///
/// The representation `FILTER(A || B)` needed and did not have. Every
/// [`SqlCondition`] a filter operator carries is implicitly one conjunct of an
/// implicitly conjunctive list -- `_OpScan.filters` on the Python side is
/// `slot -> [conditions]` -- so a disjunction had nowhere to go: it was
/// accepted, scoped, and never lifted. That is not a slow query but a failed
/// one, because a filter that does not narrow makes the fetch read the whole
/// class and the engine leg is bounded by `TripleLimitExceeded`.
///
/// **A contract, not an internal detail.** A PyO3 class mirrors it and
/// `sql_builder.py` renders it, so the shape is read in two other repos.
/// Three things about it are load-bearing:
///
/// * **The leaf is an [`SqlCondition`] plus the physical facts a renderer
///   needs**, rather than a slot path and an operator string. One shape for
///   "a condition SQL can ask" means a leaf cannot drift from what
///   [`Expr::to_sql`] produces -- and `numeric` rides on the *leaf* because
///   `?nm = "BX517" || ?len > 10` is one operator whose two branches disagree
///   about it. A per-operator flag would cast one of them wrong, and
///   comparing a number as text makes `'9' >= '10'` true.
/// * **`All` and `Any` are n-ary and never empty.** `Any([])` is `FALSE`: a
///   pushed condition that selects *nothing* makes the engine re-run the query
///   over no records and answer empty to a query that has an answer, which is
///   the one direction a pushed condition is not free in. `to_sql_tree`
///   declines an empty branch list rather than emitting one.
/// * **A consumer must refuse a node it does not know.** There is no
///   "unknown condition" node and no wildcard in the walks below, so a new
///   [`FilterCondition`] arm or a new node kind is a compile error at every
///   consumer in this crate rather than a branch silently skipped -- and a
///   silently skipped branch of a disjunction narrows the answer to the other
///   branch.
///
/// **`Not` is representable and is not produced today**, deliberately. SQL's
/// three-valued logic makes `NOT (col = 'x')` *unknown* rather than true where
/// the column is NULL, so a negated subtree drops exactly the rows a narrowing
/// fetch has to keep -- the same debt [`FilterCondition::Ne`] pays with an
/// explicit `IS NOT NULL`, which a renderer reading a bare `Not` has no way to
/// know it owes. Negation therefore reaches SQL as a *leaf* (`Ne`,
/// `NotBound`), whose renderer knows what it owes. The second reason is the
/// reading weakening a narrowing pass applies (see
/// `sparql_ops::reading_for_enforcement`): relaxing a leaf from "the element
/// this row bound" to "some element of the array" only relaxes the whole
/// condition under monotone connectives, and `Not` is not one. A producer of
/// `Not` owes an answer to both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConditionTree {
    /// Every branch holds. Non-empty.
    All(Vec<ConditionTree>),
    /// Some branch holds. Non-empty -- see the type's doc comment.
    Any(Vec<ConditionTree>),
    /// The branch does not hold. Never produced by [`Expr::to_sql_tree`]; see
    /// the type's doc comment for the two things a producer owes first.
    Not(Box<ConditionTree>),
    Leaf(ConditionLeaf),
}

/// One condition at the bottom of a [`ConditionTree`], with the physical facts
/// the address does not carry.
///
/// `numeric` is here rather than on the operator because the branches of one
/// disjunction name different slots: see [`ConditionTree`]'s doc comment.
/// `reading` is already inside the [`SqlCondition`], for the same reason it is
/// there for a single filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionLeaf {
    pub condition: SqlCondition,
    /// Whether the value compares as a number rather than as text.
    ///
    /// Resolved where the schema is -- [`Expr::to_sql_tree`] -- through the
    /// same `numeric_at_path` a single filter's lowering asks, so the two
    /// cannot disagree about a column.
    pub numeric: bool,
    /// Whether this leaf's slot has an indexed physical column behind it,
    /// resolved against the *real* class URI at the same point `numeric` is.
    ///
    /// A leaf, not the whole tree, because branches of one disjunction can
    /// name different slots -- `?nm = "BX517" || geof:sfIntersects(?w, ...)`
    /// is one operator whose branches disagree about this exactly the way
    /// they disagree about `numeric`. Resolved here (`tree_shape_unchecked`,
    /// which already has `class_of_star` in scope to compute `numeric`)
    /// rather than downstream from `star_var`, because a resolution carried
    /// on the leaf is a fact a later consumer reads rather than re-derives
    /// from a value that is not what the registry's parameter name promises
    /// -- see the PyO3 boundary's fix history for what re-deriving it from
    /// `star_var` cost.
    pub broken_out_column: Option<crate::sparql_columns::BrokenOutColumn>,
}

impl ConditionTree {
    /// Every leaf, left to right.
    ///
    /// The walk every consumer of the tree needs and the reason `Not` is a
    /// node rather than a flag: a check that has to hold of each leaf --
    /// "its star is scanned", "it does not read a collection as a column" --
    /// asks it here rather than re-implementing the recursion, and cannot
    /// therefore forget a branch.
    pub fn leaves(&self) -> Vec<&ConditionLeaf> {
        let mut out = Vec::new();
        self.collect_leaves(&mut out);
        out
    }

    fn collect_leaves<'a>(&'a self, out: &mut Vec<&'a ConditionLeaf>) {
        match self {
            Self::All(branches) | Self::Any(branches) => {
                for branch in branches {
                    branch.collect_leaves(out);
                }
            }
            Self::Not(inner) => inner.collect_leaves(out),
            Self::Leaf(leaf) => out.push(leaf),
        }
    }

    /// The one star every leaf names, or `None` when the leaves name several
    /// (or none at all).
    ///
    /// **The boundary of what a tree may lift, and it is a hard refusal.** A
    /// disjunction spanning two stars cannot narrow either star's fetch
    /// independently: the branches only separate after the join, so rendering
    /// one side would answer a different question and rendering both as a
    /// conjunction a narrower one. Such a filter stays unlifted and the engine
    /// finishes it.
    ///
    /// One function rather than a check in `to_sql_tree` and a second
    /// derivation where the operator names its star: a derivation performed
    /// twice is how an operator comes to disagree with the tree it carries.
    pub fn star(&self) -> Option<&str> {
        let leaves = self.leaves();
        let (first, rest) = leaves.split_first()?;
        let star = first.condition.star_var.as_str();
        rest.iter()
            .all(|leaf| leaf.condition.star_var == star)
            .then_some(star)
    }

    /// The same tree with every leaf rewritten.
    ///
    /// For the one physical fact the lowering rather than the expression
    /// decides: whether a narrowing pass, having dropped the fan-out, still
    /// has an element for a leaf to name. Sound only because `All` and `Any`
    /// are monotone in their branches -- see this type's note on `Not`.
    pub fn map_leaves(&self, rewrite: &impl Fn(&ConditionLeaf) -> ConditionLeaf) -> Self {
        let branches = |branches: &[Self]| -> Vec<Self> {
            branches
                .iter()
                .map(|branch| branch.map_leaves(rewrite))
                .collect()
        };
        match self {
            Self::All(parts) => Self::All(branches(parts)),
            Self::Any(parts) => Self::Any(branches(parts)),
            Self::Not(inner) => Self::Not(Box::new(inner.map_leaves(rewrite))),
            Self::Leaf(leaf) => Self::Leaf(rewrite(leaf)),
        }
    }
}

impl fmt::Display for ConditionTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let joined = |f: &mut fmt::Formatter<'_>, branches: &[Self], sep: &str| -> fmt::Result {
            f.write_str("(")?;
            for (index, branch) in branches.iter().enumerate() {
                if index > 0 {
                    write!(f, " {sep} ")?;
                }
                write!(f, "{branch}")?;
            }
            f.write_str(")")
        };
        match self {
            Self::All(branches) => joined(f, branches, "AND"),
            Self::Any(branches) => joined(f, branches, "OR"),
            Self::Not(inner) => write!(f, "NOT {inner}"),
            // Both physical facts the leaf carries are printed, the way the
            // single-condition line prints them: a printout that hid them
            // would hide what a renderer depends on, and inside a tree they
            // differ from branch to branch.
            Self::Leaf(leaf) => write!(
                f,
                "{}{}{} {}",
                leaf.condition.slot_path.join("."),
                leaf.condition.reading,
                if leaf.numeric { "[num]" } else { "" },
                leaf.condition.condition
            ),
        }
    }
}

impl Expr {
    /// The conditions this expression *has the shape of*, without asking
    /// whether they mean what the query means.
    ///
    /// Not public, and the name says why: the shape is only half the test.
    /// A condition compares stored text, so it asks the query's question only
    /// when the constant is the term the column's values render as -- and
    /// deciding that needs the schema, which an expression does not have.
    /// [`Expr::to_sql`] is the public entry and asks both halves. See
    /// [`stored_texts_equal_to`] for what the second half prevents.
    ///
    /// Partial in two directions, and both are the point:
    ///
    /// * by construct -- `REGEX`, arithmetic, `!=`, a disjunction, a
    ///   comparison between two slots all decline;
    /// * by *state* -- an expression over [`Expr::Var`] declines because a
    ///   variable is not a column. It becomes renderable when a rule has
    ///   rewritten the variable into an [`Expr::Slot`], which is the same
    ///   thing as saying a filter can only be pushed once the scan below it
    ///   exists.
    ///
    /// A conjunction is all-or-nothing here: splitting it -- pushing the half
    /// that renders and leaving the rest above -- changes who *claims* the
    /// filter obligation, and that is a rule's decision to make and to record,
    /// not a rendering detail.
    /// The same expression with one variable replaced by an expression.
    ///
    /// For the rule that sinks a condition on a group key below the grouping:
    /// the key is a variable in the query's vocabulary and a column in SQL's,
    /// and this is the substitution between them.
    pub fn substitute_var(&self, from: &str, to: &Expr) -> Self {
        match self {
            Self::Var(var) if var == from => to.clone(),
            Self::And(parts) => Self::And(
                parts
                    .iter()
                    .map(|part| part.substitute_var(from, to))
                    .collect(),
            ),
            Self::Or(parts) => Self::Or(
                parts
                    .iter()
                    .map(|part| part.substitute_var(from, to))
                    .collect(),
            ),
            Self::Not(inner) => Self::Not(Box::new(inner.substitute_var(from, to))),
            Self::Compare { op, left, right } => Self::Compare {
                op: *op,
                left: Box::new(left.substitute_var(from, to)),
                right: Box::new(right.substitute_var(from, to)),
            },
            Self::In { value, candidates } => Self::In {
                value: Box::new(value.substitute_var(from, to)),
                candidates: candidates.clone(),
            },
            other => other.clone(),
        }
    }

    /// The same expression with one variable renamed.
    ///
    /// For a rule that folds a rename into the node that produces the value:
    /// the alias disappears, so every reference to the old name has to become
    /// a reference to the new one or it names nothing.
    pub fn rename_var(&self, from: &str, to: &str) -> Self {
        match self {
            Self::Var(var) if var == from => Self::Var(to.to_owned()),
            Self::And(parts) => {
                Self::And(parts.iter().map(|part| part.rename_var(from, to)).collect())
            }
            Self::Or(parts) => {
                Self::Or(parts.iter().map(|part| part.rename_var(from, to)).collect())
            }
            Self::Not(inner) => Self::Not(Box::new(inner.rename_var(from, to))),
            Self::Compare { op, left, right } => Self::Compare {
                op: *op,
                left: Box::new(left.rename_var(from, to)),
                right: Box::new(right.rename_var(from, to)),
            },
            Self::In { value, candidates } => Self::In {
                value: Box::new(value.rename_var(from, to)),
                candidates: candidates.clone(),
            },
            other => other.clone(),
        }
    }

    pub(crate) fn sql_shape_unchecked(
        &self,
        schema: &SchemaView,
        class_of_star: &HashMap<String, String>,
    ) -> Option<Vec<SqlCondition>> {
        let texts_equal_to = |star_var: &String, slot_path: &[String], term: &Term| {
            stored_texts_equal_to(schema, class_of_star.get(star_var)?, slot_path, term)
        };
        let text_of = |star_var: &String, slot_path: &[String], term: &Term| {
            stored_text_of(schema, class_of_star.get(star_var)?, slot_path, term)
        };
        match self {
            Self::And(parts) => {
                let mut out = Vec::new();
                for part in parts {
                    out.extend(part.sql_shape_unchecked(schema, class_of_star)?);
                }
                Some(out)
            }
            Self::Compare { op, left, right } => {
                let (slot, term) = slot_and_term(left, right)?;
                let Self::Slot {
                    star_var,
                    slot_path,
                    reading,
                    ..
                } = slot
                else {
                    return None;
                };
                // Equality asks which stored values *render as* this term, and
                // a column may hold several that do -- two permissible values
                // sharing a `meaning`, say -- so it is a membership in
                // general and an `Eq` only when the answer is one text. Every
                // other operator compares the text itself, so it asks the
                // narrower question and declines wherever the stored spelling
                // is not the term's.
                let condition = if matches!(op, CompareOp::Eq) {
                    let texts = texts_equal_to(star_var, slot_path, term)?;
                    membership(texts)?
                } else {
                    op.as_condition(text_of(star_var, slot_path, term)?)?
                };
                Some(vec![SqlCondition {
                    star_var: star_var.clone(),
                    slot_path: slot_path.clone(),
                    condition,
                    reading: *reading,
                }])
            }
            Self::In { value, candidates } => {
                let Self::Slot {
                    star_var,
                    slot_path,
                    reading,
                    ..
                } = value.as_ref()
                else {
                    return None;
                };
                // A membership is a disjunction, so a candidate no stored
                // value renders as contributes no record and is dropped --
                // where the same term in an equality has no other disjunct to
                // fall back on and must decline. Losing every candidate is the
                // "no records" case, which no condition states, so it declines
                // too.
                let mut values: Vec<String> = Vec::with_capacity(candidates.len());
                for candidate in candidates {
                    let Self::Literal(term) = candidate else {
                        return None;
                    };
                    for text in texts_equal_to(star_var, slot_path, term).unwrap_or_default() {
                        if !values.contains(&text) {
                            values.push(text);
                        }
                    }
                }
                Some(vec![SqlCondition {
                    star_var: star_var.clone(),
                    slot_path: slot_path.clone(),
                    condition: membership(values)?,
                    reading: *reading,
                }])
            }
            // `!=` -- spargebra has no `NotEqual` variant (confirmed by
            // reading `spargebra::algebra::Expression`), so `From<&Expression>
            // for Expr` spells it `Not(Compare { op: Eq, .. })` the same way
            // `sparql_scoper::extract_equality_from_expr`'s `Expression::Not`
            // arm reads `Expression::Not(Expression::Equal(..))`. Without this
            // arm `CompareOp::Ne` is dead: nothing else ever builds an
            // `Expr::Compare { op: Ne, .. }` from a parsed query, only from a
            // test that constructs one by hand.
            Self::Not(inner) => match inner.as_ref() {
                Self::Compare {
                    op: CompareOp::Eq,
                    left,
                    right,
                } => {
                    let (slot, term) = slot_and_term(left, right)?;
                    let Self::Slot {
                        star_var,
                        slot_path,
                        reading,
                        ..
                    } = slot
                    else {
                        return None;
                    };
                    // `!=` is the negation of an equality, so it asks the same
                    // question -- and it can only be stated when the answer is
                    // a single text. A term two stored values render as would
                    // need "differs from both", which `FilterCondition::Ne`
                    // does not say and a chain of them would get wrong on a
                    // multivalued column.
                    let [only] =
                        <[String; 1]>::try_from(texts_equal_to(star_var, slot_path, term)?).ok()?;
                    Some(vec![SqlCondition {
                        star_var: star_var.clone(),
                        slot_path: slot_path.clone(),
                        condition: CompareOp::Ne.as_condition(only)?,
                        reading: *reading,
                    }])
                }
                // `!bound(?v)`, once `?v` has resolved to a slot. Sound only
                // under the same two preconditions the scoper's identical
                // lift applies (see `extract_equality_from_expr`'s
                // `Expression::Bound` arm):
                //
                // * **one hop.** A nested path's absence is "the key at this
                //   step is missing", a different predicate from "the leaf
                //   value is absent" -- no `FilterCondition` arm renders that,
                //   and the renderer only ever walks a multi-hop path with
                //   `->>`.
                // * **optional.** A `Required` slot's scan already enforces
                //   existence (`object_data ? 'field'`), so `!bound` on it is
                //   unsatisfiable and the plan has no way to state "selects
                //   nothing" as a condition.
                //
                // The scoper reads these off a query-syntax fact
                // (`optional_fields`, built from each triple's `OPTIONAL`
                // nesting depth). This route reads the same distinction off
                // `Expr::Slot::presence`, which travels with the slot itself
                // rather than needing a separate map -- see that field's doc
                // comment for why carrying it there, rather than widening
                // `to_sql`'s signature, was the right fix once the earlier
                // draft of this comment (which declined `!bound` altogether,
                // reasoning that the fact was not reachable here) turned out
                // to have the wrong premise: `Visible::collect` had the fact
                // in scope the whole time and was dropping it on the floor
                // building `SlotBinding`.
                //
                // A **third** scoper precondition -- "resolvable", i.e. the
                // variable names a slot at all -- has no separate check here:
                // it is what the `let [Self::Slot { .. }] = args.as_slice()`
                // pattern below already asks, since an unresolved variable is
                // still `Expr::Var` at this point and simply fails to match.
                //
                // A **fourth** thing the scoper computes explicitly --
                // "depth 0", i.e. whether the read sits inside an `OPTIONAL`
                // at all -- has no separate check here either, and not by
                // oversight: `SlotPresence` is not a per-triple depth count
                // to be compared against zero, it is the *destination* fact
                // depth-counting exists to produce -- the plan's own,
                // already-resolved answer to "does this scan's read of this
                // slot require the value or only allow it", set once by
                // whichever rule folded the `OPTIONAL` (or its absence) into
                // the scan. By the time a `ScanSlot` exists at all, its
                // `presence` already accounts for every `OPTIONAL` the query
                // wrote around it; there is no further depth for this
                // function to re-derive.
                Self::Function { name, args } if name == "BOUND" => {
                    let [
                        Self::Slot {
                            star_var,
                            slot_path,
                            reading,
                            presence,
                        },
                    ] = args.as_slice()
                    else {
                        return None;
                    };
                    if slot_path.len() != 1 || *presence != SlotPresence::Optional {
                        return None;
                    }
                    Some(vec![SqlCondition {
                        star_var: star_var.clone(),
                        slot_path: slot_path.clone(),
                        condition: FilterCondition::NotBound,
                        reading: *reading,
                    }])
                }
                // Every other negation -- `!CONTAINS`, `!(A && B)`, `!BOUND`
                // of anything but a resolved single-hop optional slot --
                // declines.
                _ => None,
            },
            // `geof:sfIntersects`, the same shape and the same two-refusal
            // literal check `sparql_scoper::lift_intersects` applies for the
            // fetch (`intersects_wkt_from_literal`): a constant not typed
            // exactly `wktLiteral`, or one under a CRS other than CRS84,
            // declines rather than lifting a statement the engine would
            // answer differently. The one thing this route checks that the
            // fetch-side lift does not need repeated here is the registry
            // gate (`crate::sparql_columns::broken_out_column`) -- that one
            // lives in `constants_are_the_columns_terms`, the only place in
            // this file with a schema and a `class_of_star` map to ask it
            // through. Re-running the literal check here (rather than
            // trusting that gate alone) also means a direct,
            // `to_sql`-bypassing call to this `_unchecked` method -- as the
            // tests below make -- cannot mint an `Intersects` condition from
            // a constant `spargeo` would read as unbound.
            Self::Function { name, args } if is_sf_intersects(name) => {
                let [
                    Self::Slot {
                        star_var,
                        slot_path,
                        reading,
                        ..
                    },
                    Self::Literal(Term::Literal(literal)),
                ] = args.as_slice()
                else {
                    return None;
                };
                // The registry gate as well as the literal one: the slot must
                // have a broken-out column to push against at all, or the
                // statement names a column that was never there.
                crate::sparql_columns::broken_out_column(class_of_star.get(star_var)?, slot_path)?;
                let wkt = crate::sparql_scoper::intersects_wkt_from_literal(literal)?;
                Some(vec![SqlCondition {
                    star_var: star_var.clone(),
                    slot_path: slot_path.clone(),
                    condition: FilterCondition::Intersects { wkt },
                    reading: *reading,
                }])
            }
            // The three substring predicates, `STRSTARTS`/`STRENDS`/`CONTAINS`,
            // the same shape as `sparql_scoper::extract_equality_from_expr`
            // lifts for the fetch. `LCASE` on the haystack folds the column
            // for a case-insensitive match; `LCASE` on the needle is a
            // different question (it folds the constant, not the column) and
            // is not unwrapped -- `peel_lcase` only ever looks at the
            // haystack position.
            Self::Function { name, args } => {
                let anchor = like_anchor(name)?;
                let [haystack, needle] = args.as_slice() else {
                    return None;
                };
                let (haystack, case_insensitive) = peel_lcase(haystack);
                let Self::Slot {
                    star_var,
                    slot_path,
                    reading,
                    ..
                } = haystack
                else {
                    return None;
                };
                let Self::Literal(term) = needle else {
                    return None;
                };
                // A substring test is about the stored text itself, so it asks
                // the narrower question: an enum column storing `GSA` and
                // rendering `eul:GSA` has no text a substring of a *label*
                // matches, and pushing one would select nothing rather than
                // narrow.
                let value = text_of(star_var, slot_path, term)?;
                Some(vec![SqlCondition {
                    star_var: star_var.clone(),
                    slot_path: slot_path.clone(),
                    condition: FilterCondition::Like {
                        value,
                        anchor,
                        case_insensitive,
                    },
                    reading: *reading,
                }])
            }
            // A disjunction is not a conjunction of conditions, and there is
            // no rule that renders it as one. `Not` has its own arm above --
            // it is not always a decline, since `!=` is one -- so it does not
            // belong in this group.
            Self::Or(_)
            | Self::Var(_)
            | Self::Literal(_)
            | Self::Slot { .. }
            | Self::InClass { .. }
            | Self::Opaque(_) => None,
        }
    }

    /// The conditions this expression is worth in SQL, or `None` when SQL
    /// cannot ask the same question.
    ///
    /// The only public way to obtain a [`SqlCondition`], and it takes a schema
    /// because half the test needs one. 28d argues a pushed condition carries
    /// no correctness risk, since the engine leg re-runs the whole query and
    /// SQL therefore only ever *narrows*. That holds for a condition selecting
    /// a superset of the answer and fails for one selecting *nothing*: the
    /// engine then re-runs the query over no instances and reports an empty
    /// answer to a query that has one. Comparing stored text against a term
    /// the column never spells is exactly that case.
    ///
    /// `class_of_star` says which class each star variable was scanned as,
    /// which is what turns a slot path into a column whose stored form can be
    /// asked about. A star the map does not name declines: an address nobody
    /// can resolve is not a condition.
    pub fn to_sql(
        &self,
        schema: &SchemaView,
        class_of_star: &HashMap<String, String>,
    ) -> Option<Vec<SqlCondition>> {
        self.sql_shape_unchecked(schema, class_of_star)
    }

    /// The [`ConditionTree`] this expression is worth in SQL, or `None` when
    /// SQL cannot ask the same question.
    ///
    /// A **separate entry point** from [`Expr::to_sql`], and that is the
    /// design rather than an accident:
    ///
    /// * it returns `None` when there is no `Or` anywhere, so a pure
    ///   conjunction stays on the conjunctive fast path and **no shape in the
    ///   corpus changes route**. `filters` is read by the fetch narrowing and
    ///   by star-data as well as by the statement renderer; a conjunction that
    ///   started arriving as one opaque tree would need every one of those
    ///   consumers to learn the tree for nothing gained.
    /// * `sql_shape_unchecked`'s `Or` arm keeps declining for the same reason.
    ///
    /// It asks the *same first half* [`Expr::to_sql`] asks --
    /// [`Expr::constants_are_the_columns_terms`] -- before shaping anything,
    /// and the reason is sharper here than there. A pushed condition is free
    /// only while it selects a superset; one selecting *nothing* makes the
    /// engine re-run the query over no records and answer empty. In a
    /// disjunction a dead branch does not merely fail to narrow, it narrows to
    /// the *other* branch: `FILTER(?nm = "BX517" || ?kind = "GSA")` on an enum
    /// column that stores `GSA` and renders as `eul:GSA` would answer
    /// "the ones called BX517", which is a different question. So a tree shape
    /// this check does not walk is that bug reintroduced.
    ///
    /// Declines, each with what it prevents:
    ///
    /// * **any leaf declines** -- a disjunction is all-or-nothing, since
    ///   dropping one branch narrows the answer to the rest;
    /// * **the leaves name more than one star** -- see [`ConditionTree::star`];
    /// * **no `Or` anywhere** -- the fast path above;
    /// * **an empty `All` or `Any`** -- `Any([])` is `FALSE`, which selects
    ///   nothing. Not reachable from a parsed query (`flatten_or` builds at
    ///   least two branches), and refused rather than trusted to stay
    ///   unreachable.
    pub fn to_sql_tree(
        &self,
        schema: &SchemaView,
        class_of_star: &HashMap<String, String>,
    ) -> Option<ConditionTree> {
        if !self.contains_disjunction() {
            return None;
        }
        let tree = self.tree_shape_unchecked(schema, class_of_star)?;
        tree.star()?;
        Some(tree)
    }

    /// Whether an `Or` appears anywhere in this expression.
    ///
    /// The gate that keeps the conjunctive fast path exactly as it was: only a
    /// shape that has no representation as a list of conjuncts takes the tree
    /// route. Walks the connectives only -- an `Or` buried inside a
    /// [`Expr::Function`]'s arguments is inside a shape that declines
    /// regardless, and inside an [`Expr::Opaque`] there is no expression to
    /// walk.
    fn contains_disjunction(&self) -> bool {
        match self {
            Self::Or(_) => true,
            Self::And(parts) => parts.iter().any(Self::contains_disjunction),
            Self::Not(inner) => inner.contains_disjunction(),
            Self::Compare { .. }
            | Self::In { .. }
            | Self::Var(_)
            | Self::Literal(_)
            | Self::Slot { .. }
            | Self::InClass { .. }
            | Self::Function { .. }
            | Self::Opaque(_) => false,
        }
    }

    /// Whether an `EXISTS`/`NOT EXISTS` appears anywhere in this expression.
    ///
    /// [`Expr::Opaque`] keeps such a subquery as its *rendering* and not as a
    /// pattern, so nothing that walks this expression can see what it reads or
    /// which variables it correlates on. In particular
    /// [`variables_used`] reports none for it.
    ///
    /// So any rule whose precondition is stated over the variables or the
    /// reads of an expression has to ask this first and decline: "names no
    /// variables" and "names none I can see" are different answers, and a rule
    /// that cannot tell them apart is deciding on the absence of information.
    /// Closing this properly means making `Expr` carry the pattern, which is
    /// the asset360 review's finding 3 and is its own piece of work.
    pub fn contains_an_opaque_subquery(&self) -> bool {
        match self {
            Self::Opaque(_) => true,
            Self::And(parts) | Self::Or(parts) | Self::Function { args: parts, .. } => {
                parts.iter().any(Self::contains_an_opaque_subquery)
            }
            Self::Not(inner) => inner.contains_an_opaque_subquery(),
            Self::Compare { left, right, .. } => {
                left.contains_an_opaque_subquery() || right.contains_an_opaque_subquery()
            }
            Self::In { value, candidates } => {
                value.contains_an_opaque_subquery()
                    || candidates.iter().any(Self::contains_an_opaque_subquery)
            }
            Self::Var(_) | Self::Literal(_) | Self::Slot { .. } | Self::InClass { .. } => false,
        }
    }

    /// **Whether evaluating this expression early gives the answer execution
    /// would give.**
    ///
    /// The precondition for evaluating an expression at plan time, and it is
    /// one property and not a list of hazards: an expression may be evaluated
    /// early exactly when its value is a function of *its arguments alone*.
    /// Anything else -- a fresh draw, or a reading of the environment the
    /// evaluator happens to be in -- can differ between the plan-time
    /// evaluator and the execution-time one, and the two both run: the engine
    /// is handed the *original* query, so an expression evaluated early is
    /// evaluated again later. A rewrite that assumed they agree is only sound
    /// if they must.
    ///
    /// The asset360 review reproduced both halves of that.
    ///
    /// * **A fresh draw.** `BIND(IF(RAND() < 0.5, "Shared", "Other") AS ?nm)`
    ///   reads nothing, so a "reads only the schema" criterion accepted it. It
    ///   narrowed the fetch to one name; the engine then tossed the coin again
    ///   and chose the other. A query with one solution returned zero or one.
    ///   `STRUUID` behaved the same way (review finding 2).
    /// * **A reading of the environment.** `BIND(... STR(IRI("foo")) ...)` is
    ///   perfectly deterministic, and still wrong to evaluate early:
    ///   `IRI` resolves a relative IRI against the *base IRI*, and
    ///   [`crate::sparql_materialise::materialise`] rebuilds the subplan as a
    ///   query with `base_iri: None`. Under a `BASE` declaration the two
    ///   evaluations disagree, the fetch was restricted to the wrong name, and
    ///   the endpoint answered zero rows where the query has two (review
    ///   finding 9).
    ///
    /// **Finding 9 is why this is one predicate and not two.** Determinism
    /// alone is not the property; being closed over the evaluation context is
    /// the other half, and a check written for volatility only would have
    /// passed finding 9's expression. So the arms below are the *kinds* of
    /// dependence rather than a list of functions to avoid:
    ///
    /// | function | depends on |
    /// |---|---|
    /// | `RAND`, `UUID`, `STRUUID`, `BNODE` | a fresh draw per call |
    /// | `NOW` | the evaluation's timestamp -- stable within one evaluation, which is exactly the problem when there are two |
    /// | `IRI` / `URI` | the query's base IRI |
    /// | a custom function (name written `<iri>`) | the evaluator's function registry, which the plan-time evaluator's need not share |
    /// | [`Expr::Opaque`] | the dataset and active graph, and it hides its own pattern so neither can be checked |
    ///
    /// Everything else is a pure function of its arguments, so it qualifies
    /// exactly when they do.
    ///
    /// **What this does not cover, and deliberately.** A dataset clause
    /// (`FROM`, `FROM NAMED`) also changes what an evaluation sees, and no
    /// expression check can notice it because the clause is not in the
    /// expression -- it is not in the [`Plan`] at all. That is review finding 4
    /// and it is fixed by putting the dataset into the plan, not by another arm
    /// here.
    pub fn evaluates_the_same_out_of_context(&self) -> bool {
        match self {
            Self::Opaque(_) => false,
            Self::Function { name, args } => {
                !matches!(
                    name.as_str(),
                    "RAND" | "UUID" | "STRUUID" | "BNODE" | "NOW" | "IRI"
                )
                    // A custom function is written as its IRI, in brackets.
                    && !name.starts_with('<')
                    && args.iter().all(Self::evaluates_the_same_out_of_context)
            }
            Self::And(parts) | Self::Or(parts) => {
                parts.iter().all(Self::evaluates_the_same_out_of_context)
            }
            Self::Not(inner) => inner.evaluates_the_same_out_of_context(),
            Self::Compare { left, right, .. } => {
                left.evaluates_the_same_out_of_context()
                    && right.evaluates_the_same_out_of_context()
            }
            Self::In { value, candidates } => {
                value.evaluates_the_same_out_of_context()
                    && candidates
                        .iter()
                        .all(Self::evaluates_the_same_out_of_context)
            }
            Self::Var(_) | Self::Literal(_) | Self::Slot { .. } | Self::InClass { .. } => true,
        }
    }

    /// The tree this expression has the *shape* of, with the physical facts
    /// filled in.
    ///
    /// The counterpart of [`Expr::sql_shape_unchecked`], and it delegates to
    /// it at every leaf rather than re-deriving one: a leaf that could drift
    /// from what `to_sql` produces is a leaf a renderer would render
    /// differently from the same condition written without an `Or` around it.
    /// Every shape that is not a connective therefore has to produce **exactly
    /// one** condition to be a leaf -- an arm that produced several would be a
    /// hidden conjunction, and this declines it rather than guessing which
    /// connective it meant.
    ///
    /// Takes the schema for one fact only: `numeric`, which is a property of
    /// the column and not of the condition, resolved through the same
    /// `numeric_at_path` a single filter's lowering asks.
    fn tree_shape_unchecked(
        &self,
        schema: &SchemaView,
        class_of_star: &HashMap<String, String>,
    ) -> Option<ConditionTree> {
        let branches = |parts: &[Self]| -> Option<Vec<ConditionTree>> {
            if parts.is_empty() {
                // `Any([])` selects nothing; see `to_sql_tree`.
                return None;
            }
            parts
                .iter()
                .map(|part| part.tree_shape_unchecked(schema, class_of_star))
                .collect()
        };
        match self {
            Self::Or(parts) => Some(ConditionTree::Any(branches(parts)?)),
            Self::And(parts) => Some(ConditionTree::All(branches(parts)?)),
            // The one wildcard, and it is not a hole: everything it catches
            // is handed to `sql_shape_unchecked`, which *is* exhaustive over
            // `Expr`, so a new variant is a compile error there rather than a
            // leaf silently invented here.
            other => {
                let conditions = other.sql_shape_unchecked(schema, class_of_star)?;
                let [condition] = <[SqlCondition; 1]>::try_from(conditions).ok()?;
                let leaf_class_uri = class_of_star.get(&condition.star_var);
                let numeric = leaf_class_uri.is_some_and(|class_uri| {
                    crate::sparql_scoper::numeric_at_path(schema, class_uri, &condition.slot_path)
                });
                let broken_out_column = leaf_class_uri.and_then(|class_uri| {
                    crate::sparql_columns::broken_out_column(class_uri, &condition.slot_path)
                });
                Some(ConditionTree::Leaf(ConditionLeaf {
                    condition,
                    numeric,
                    broken_out_column,
                }))
            }
        }
    }
}

/// Every variable an expression reads.
///
/// Used where a rule has to ask whether a subplan is closed — whether what it
/// names, it also binds. A [`Expr::Slot`] names none: it is already a column,
/// and the variable it replaced is gone. An [`Expr::Opaque`] names none it can
/// report, which is one of the two reasons a subplan carrying one is not
/// evaluated (see [`Expr::try_as_expression`]).
pub fn variables_used(expr: &Expr) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(expr: &Expr, out: &mut Vec<String>) {
        match expr {
            Expr::Var(name) => {
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
            Expr::Compare { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            Expr::In { value, candidates } => {
                walk(value, out);
                for candidate in candidates {
                    walk(candidate, out);
                }
            }
            Expr::And(parts) | Expr::Or(parts) | Expr::Function { args: parts, .. } => {
                for part in parts {
                    walk(part, out);
                }
            }
            Expr::Not(inner) => walk(inner, out),
            Expr::InClass { var, .. } => {
                if !out.contains(var) {
                    out.push(var.clone());
                }
            }
            Expr::Literal(_) | Expr::Slot { .. } | Expr::Opaque(_) => {}
        }
    }
    walk(expr, &mut out);
    out
}

/// Every builtin SPARQL function, so a name can be turned back into one.
///
/// Listed rather than matched arm by arm, and matched by `Function`'s own
/// `Display`, so this cannot disagree with the forward direction: the name a
/// [`Expr::Function`] carries *is* `function.to_string()` (see
/// `From<&Expression> for Expr`), so asking each variant what it prints is the
/// same question asked backwards. `Custom` is not here -- it carries an IRI and
/// is recognised by its angle brackets.
///
/// Feature-gated variants (`sparql-12`, `sep-0002`, and the RDF-star triple
/// accessors) are absent because the crate does not enable those features, so
/// they cannot be parsed either -- and a name that does not match any of these
/// simply declines, which is the safe direction: the subplan is left for the
/// engine rather than evaluated from a guess.
const BUILTIN_FUNCTIONS: [spargebra::algebra::Function; 46] = {
    use spargebra::algebra::Function::*;
    [
        Str,
        Lang,
        LangMatches,
        Datatype,
        Iri,
        BNode,
        Rand,
        Abs,
        Ceil,
        Floor,
        Round,
        Concat,
        SubStr,
        StrLen,
        Replace,
        UCase,
        LCase,
        EncodeForUri,
        Contains,
        StrStarts,
        StrEnds,
        StrBefore,
        StrAfter,
        Year,
        Month,
        Day,
        Hours,
        Minutes,
        Seconds,
        Timezone,
        Tz,
        Now,
        Uuid,
        StrUuid,
        Md5,
        Sha1,
        Sha256,
        Sha384,
        Sha512,
        StrLang,
        StrDt,
        IsIri,
        IsBlank,
        IsLiteral,
        IsNumeric,
        Regex,
    ]
};

impl Expr {
    /// The SPARQL expression this came from, when it can be written back.
    ///
    /// The inverse of `From<&Expression> for Expr`, and **partial in exactly
    /// two places**, both of which are the representation's limit rather than a
    /// list of shapes:
    ///
    /// * [`Expr::Opaque`] keeps an `EXISTS` as its *rendering*, so there is no
    ///   pattern left to write back. Making `Expr` carry the pattern would
    ///   close this, and is worth doing on its own.
    /// * [`Expr::Slot`] is not an expression a query can contain -- it exists
    ///   only after a rule resolved a variable to a column, which is a fact
    ///   about a plan and not about SPARQL.
    ///
    /// `every_expression_survives_the_round_trip` checks the rest by
    /// construction rather than by inspection.
    pub(crate) fn try_as_expression(&self) -> Option<Expression> {
        let pair = |left: &Expr, right: &Expr| -> Option<(Box<Expression>, Box<Expression>)> {
            Some((
                Box::new(left.try_as_expression()?),
                Box::new(right.try_as_expression()?),
            ))
        };
        let fold = |parts: &[Expr], join: fn(Box<Expression>, Box<Expression>) -> Expression| {
            let mut parts = parts.iter();
            let mut out = parts.next()?.try_as_expression()?;
            for part in parts {
                out = join(Box::new(out), Box::new(part.try_as_expression()?));
            }
            Some(out)
        };
        Some(match self {
            Self::Var(name) => Expression::Variable(Variable::new_unchecked(name.clone())),
            Self::Literal(term) => match term {
                Term::NamedNode(node) => Expression::NamedNode(node.clone()),
                Term::Literal(literal) => Expression::Literal(literal.clone()),
                _ => return None,
            },
            Self::Compare { op, left, right } => {
                let (left, right) = pair(left, right)?;
                match op {
                    CompareOp::Eq => Expression::Equal(left, right),
                    CompareOp::Ne => Expression::Not(Box::new(Expression::Equal(left, right))),
                    CompareOp::Gt => Expression::Greater(left, right),
                    CompareOp::Gte => Expression::GreaterOrEqual(left, right),
                    CompareOp::Lt => Expression::Less(left, right),
                    CompareOp::Lte => Expression::LessOrEqual(left, right),
                }
            }
            Self::In { value, candidates } => Expression::In(
                Box::new(value.try_as_expression()?),
                candidates
                    .iter()
                    .map(Self::try_as_expression)
                    .collect::<Option<Vec<_>>>()?,
            ),
            Self::And(parts) => fold(parts, Expression::And)?,
            Self::Or(parts) => fold(parts, Expression::Or)?,
            Self::Not(inner) => Expression::Not(Box::new(inner.try_as_expression()?)),
            Self::Function { name, args } => {
                let arguments = args
                    .iter()
                    .map(Self::try_as_expression)
                    .collect::<Option<Vec<_>>>()?;
                function_expression(name, arguments)?
            }
            // `?v` is the identity of a record of the class: exactly the
            // records with that type.
            Self::InClass { var, class_uri, .. } => {
                Expression::Exists(Box::new(GraphPattern::Bgp {
                    patterns: vec![TriplePattern {
                        subject: TermPattern::Variable(Variable::new_unchecked(var.clone())),
                        predicate: NamedNodePattern::NamedNode(
                            spargebra::term::NamedNode::new(crate::sparql_scoper::RDF_TYPE).ok()?,
                        ),
                        object: TermPattern::NamedNode(
                            spargebra::term::NamedNode::new(class_uri.clone()).ok()?,
                        ),
                    }],
                }))
            }
            Self::Slot { .. } => return None,
            Self::Opaque(_) => return None,
        })
    }
}

/// [`function_expression`], for the algebra translation.
pub(crate) fn function_expression_of(name: &str, args: Vec<Expression>) -> Option<Expression> {
    function_expression(name, args)
}

/// Rebuild the expression a function name and its arguments came from.
///
/// The forward map spells several *expression* kinds as functions -- `BOUND`,
/// `IF`, `COALESCE`, `sameTerm` and the arithmetic operators are variants of
/// [`Expression`], not members of `Function` -- so those are named here, and
/// everything else is a builtin or a custom IRI.
fn function_expression(name: &str, mut args: Vec<Expression>) -> Option<Expression> {
    let one = |args: Vec<Expression>| -> Option<Box<Expression>> {
        <[Expression; 1]>::try_from(args)
            .ok()
            .map(|[only]| Box::new(only))
    };
    let two = |args: Vec<Expression>| -> Option<(Box<Expression>, Box<Expression>)> {
        <[Expression; 2]>::try_from(args)
            .ok()
            .map(|[left, right]| (Box::new(left), Box::new(right)))
    };
    Some(match name {
        "BOUND" => match one(args)?.as_ref() {
            Expression::Variable(variable) => Expression::Bound(variable.clone()),
            _ => return None,
        },
        "IF" => {
            let [condition, then, otherwise] = <[Expression; 3]>::try_from(args).ok()?;
            Expression::If(Box::new(condition), Box::new(then), Box::new(otherwise))
        }
        "COALESCE" => Expression::Coalesce(args),
        "sameTerm" => {
            let (left, right) = two(args)?;
            Expression::SameTerm(left, right)
        }
        "+" if args.len() == 1 => Expression::UnaryPlus(one(args)?),
        "-" if args.len() == 1 => Expression::UnaryMinus(one(args)?),
        "+" => {
            let (left, right) = two(args)?;
            Expression::Add(left, right)
        }
        "-" => {
            let (left, right) = two(args)?;
            Expression::Subtract(left, right)
        }
        "*" => {
            let (left, right) = two(args)?;
            Expression::Multiply(left, right)
        }
        "/" => {
            let (left, right) = two(args)?;
            Expression::Divide(left, right)
        }
        _ => {
            // A custom function arrives as `<iri>` -- `Function::Custom`'s
            // `Display` forwards to `NamedNode`'s, which writes the brackets.
            if let Some(iri) = name.strip_prefix('<').and_then(|r| r.strip_suffix('>')) {
                return Some(Expression::FunctionCall(
                    spargebra::algebra::Function::Custom(
                        spargebra::term::NamedNode::new(iri).ok()?,
                    ),
                    std::mem::take(&mut args),
                ));
            }
            let function = BUILTIN_FUNCTIONS
                .into_iter()
                .find(|candidate| candidate.to_string() == name)?;
            Expression::FunctionCall(function, args)
        }
    })
}

/// **Which stored texts a column holds for values that render as `term`.**
///
/// The one question a pushed *equality* is really asking, and the reason a
/// schema reaches into an expression at all. SQL compares the text in JSONB;
/// SPARQL compares the term that text renders as; the two are the same string
/// for some columns and not for others, and getting it wrong is silent. An enum
/// column storing `GSA` whose values render as `eul:GSA` answers a pushed
/// `= 'http://...GSA'` with no rows, and `= 'GSA'` with every row the query
/// meant to exclude.
///
/// Total over [`PushForm`], which is what makes it a property of the column
/// rather than a rule about enums:
///
/// | form | answer |
/// | --- | --- |
/// | `Literal` | the lexical form, when the literal is the term this column renders |
/// | `Iri` | the IRI |
/// | `Enum` | the codes that render as the term -- several, since two values may share a `meaning` |
/// | `Tagged` | `None`: this column's term cannot be reproduced |
///
/// `None` means *no condition says this*, and the caller must decline rather
/// than invent one: the answer is "no records", which SQL cannot state as a
/// comparison. Never `Some(vec![])` -- an empty membership is the same
/// unsayable thing, so the empty case comes back as `None`.
pub(crate) fn stored_texts_equal_to(
    schema: &SchemaView,
    class_uri: &str,
    slot_path: &[String],
    term: &Term,
) -> Option<Vec<String>> {
    let form = crate::sparql_scoper::push_form_of_path(schema, class_uri, slot_path);
    let texts = match (&form, term) {
        (PushForm::Literal { .. }, Term::Literal(literal)) => {
            literal_pushable(literal, &form).then(|| vec![literal.value().to_owned()])?
        }
        (PushForm::Iri, Term::NamedNode(node)) => vec![node.as_str().to_owned()],
        (PushForm::Enum { meanings }, _) => {
            let pattern = match term {
                Term::NamedNode(node) => spargebra::term::TermPattern::NamedNode(node.clone()),
                Term::Literal(literal) => spargebra::term::TermPattern::Literal(literal.clone()),
                _ => return None,
            };
            crate::sparql_scoper::enum_codes(meanings, &pattern)?
        }
        _ => return None,
    };
    (!texts.is_empty()).then_some(texts)
}

/// **The stored text that *is* this term**, for the comparisons that are about
/// the text rather than about the value.
///
/// Ordering and substring do not ask [`stored_texts_equal_to`]'s question. They
/// compare the stored spelling directly, so they are expressible only where the
/// stored spelling is the term's own: a plain literal, or an IRI. An enum
/// column declines -- a substring of a *label* matches no code, and an ordering
/// over codes is not the ordering over the concept IRIs SPARQL compares.
pub(crate) fn stored_text_of(
    schema: &SchemaView,
    class_uri: &str,
    slot_path: &[String],
    term: &Term,
) -> Option<String> {
    let form = crate::sparql_scoper::push_form_of_path(schema, class_uri, slot_path);
    match (&form, term) {
        (PushForm::Literal { .. }, Term::Literal(literal)) => {
            literal_pushable(literal, &form).then(|| literal.value().to_owned())
        }
        (PushForm::Iri, Term::NamedNode(node)) => Some(node.as_str().to_owned()),
        _ => None,
    }
}

/// One condition from a set of stored texts: an equality when there is one,
/// a membership when there are several, and nothing at all when there are none
/// -- which is the case no condition states.
fn membership(texts: Vec<String>) -> Option<FilterCondition> {
    match <[String; 1]>::try_from(texts) {
        Ok([only]) => Some(FilterCondition::Eq(only)),
        Err(several) => (!several.is_empty()).then_some(FilterCondition::In(several)),
    }
}

/// The [`LikeAnchor`] a SPARQL function name asks for, when it names one of
/// the three substring predicates.
///
/// The name is the SPARQL keyword, not a URI or a custom `Display` -- see
/// `From<&Expression> for Expr`, which builds `Expr::Function::name` as
/// `function.to_string()`, and `spargebra::algebra::Function`'s own
/// `Display`, which spells these `"STRSTARTS"` / `"STRENDS"` / `"CONTAINS"`.
/// Verified by printing a naive plan for `FILTER(CONTAINS(?nm, "x"))` rather
/// than assumed.
fn like_anchor(name: &str) -> Option<LikeAnchor> {
    match name {
        "STRSTARTS" => Some(LikeAnchor::Prefix),
        "STRENDS" => Some(LikeAnchor::Suffix),
        "CONTAINS" => Some(LikeAnchor::Anywhere),
        _ => None,
    }
}

/// Whether a `Function`-shaped expression's name is `geof:sfIntersects`.
///
/// `name` here is `function.to_string()` (see `like_anchor`'s doc comment for
/// why), and `spargebra::algebra::Function::Custom`'s `Display` forwards to
/// `NamedNode`'s, which wraps the IRI in angle brackets -- confirmed by
/// printing one rather than assumed. `sparql_scoper::SF_INTERSECTS_IRI` is
/// the bare IRI the scoper matches on `Function::Custom`'s `NamedNode`
/// directly, before it is ever stringified; stripping the brackets here
/// keeps the one IRI literal the source of truth for both routes instead of
/// a second copy that could drift out of sync with it.
fn is_sf_intersects(name: &str) -> bool {
    name.strip_prefix('<')
        .and_then(|rest| rest.strip_suffix('>'))
        == Some(crate::sparql_scoper::SF_INTERSECTS_IRI)
}

/// Peels an `LCASE(...)` wrapper off a substring function's haystack
/// argument, reporting whether it was there.
///
/// Only the haystack position is ever passed here. `LCASE` on the *needle*
/// folds the constant rather than the column -- a different question, not a
/// case-insensitive spelling of the same one -- so it is never unwrapped, by
/// construction: nothing calls this on the needle.
fn peel_lcase(haystack: &Expr) -> (&Expr, bool) {
    match haystack {
        Expr::Function { name, args } if name == "LCASE" => match args.as_slice() {
            [only] => (only, true),
            // The wrong arity for `LCASE`: not a column either way, so the
            // caller's own `Expr::Slot` match fails and declines.
            _ => (haystack, false),
        },
        other => (other, false),
    }
}

/// One side a slot, the other a constant. Returns them in that order, or
/// `None` when the comparison is between two variables, two constants or two
/// slots -- none of which is a column against a value.
///
/// The **term**, not its text: which text it is worth against this column is
/// [`stored_texts_equal_to`]'s question, and answering it here would mean
/// answering it without the column.
fn slot_and_term<'e>(left: &'e Expr, right: &'e Expr) -> Option<(&'e Expr, &'e Term)> {
    match (left, right) {
        (slot @ Expr::Slot { .. }, Expr::Literal(term)) => Some((slot, term)),
        // A reversed comparison would need its operator flipped, which the
        // caller has already turned into a condition. Left to the rule that
        // normalises the expression instead of being guessed at here.
        _ => None,
    }
}

/// The stored text of a term, for a caller outside this module.
///
/// Used by the identity fold, where a literal and an IRI carrying the same URI
/// are the same question -- see `FoldIdentityConstant`.
pub fn lexical_of(term: &Term) -> String {
    lexical(term)
}

/// The stored text of a term: a literal's lexical form, an IRI's string.
///
/// The SQL side compares against JSONB text, so the datatype and the language
/// tag are not part of the value -- which is exactly why a pushed comparison
/// only ever *narrows* while the engine re-applies SPARQL's term semantics.
fn lexical(term: &Term) -> String {
    match term {
        Term::NamedNode(node) => node.as_str().to_owned(),
        Term::Literal(literal) => literal.value().to_owned(),
        other => other.to_string(),
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Var(name) => write!(f, "?{name}"),
            Self::Literal(term) => write!(f, "{term}"),
            Self::Slot {
                star_var,
                slot_path,
                reading,
                ..
            } => write!(f, "?{star_var}.{}{reading}", slot_path.join(".")),
            Self::Compare { op, left, right } => {
                write!(f, "({left} {} {right})", op.as_str())
            }
            Self::In { value, candidates } => write!(
                f,
                "({value} IN ({}))",
                candidates
                    .iter()
                    .map(|candidate| candidate.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Self::And(parts) => write!(f, "({})", join_exprs(parts, " && ")),
            Self::Or(parts) => write!(f, "({})", join_exprs(parts, " || ")),
            Self::Not(inner) => write!(f, "!{inner}"),
            Self::Function { name, args } => write!(f, "{name}({})", join_exprs(args, ", ")),
            Self::InClass {
                var,
                class_uri,
                inference,
            } => write!(
                f,
                "?{var} ∈ {}{}",
                shorten(class_uri),
                if *inference == TypeInference::ASSERTED {
                    String::new()
                } else {
                    format!(" [{inference}]")
                }
            ),
            Self::Opaque(text) => f.write_str(text),
        }
    }
}

fn join_exprs(parts: &[Expr], separator: &str) -> String {
    parts
        .iter()
        .map(|part| part.to_string())
        .collect::<Vec<_>>()
        .join(separator)
}

impl From<&Expression> for Expr {
    /// Total: every expression spargebra can parse has a representation here,
    /// because a naive plan is the query and not a subset of it.
    fn from(expression: &Expression) -> Self {
        let binary = |op: CompareOp, left: &Expression, right: &Expression| Expr::Compare {
            op,
            left: Box::new(Expr::from(left)),
            right: Box::new(Expr::from(right)),
        };
        match expression {
            Expression::NamedNode(node) => Expr::Literal(node.clone().into()),
            Expression::Literal(literal) => Expr::Literal(literal.clone().into()),
            Expression::Variable(variable) => Expr::Var(variable.as_str().to_owned()),
            // Flattened, so a three-way conjunction is one node with three
            // parts rather than a nest a rule has to walk to find the
            // conjunct it can push.
            Expression::And(left, right) => Expr::And(flatten_and(left, right)),
            Expression::Or(left, right) => Expr::Or(flatten_or(left, right)),
            Expression::Equal(left, right) => binary(CompareOp::Eq, left, right),
            Expression::Greater(left, right) => binary(CompareOp::Gt, left, right),
            Expression::GreaterOrEqual(left, right) => binary(CompareOp::Gte, left, right),
            Expression::Less(left, right) => binary(CompareOp::Lt, left, right),
            Expression::LessOrEqual(left, right) => binary(CompareOp::Lte, left, right),
            Expression::In(value, candidates) => Expr::In {
                value: Box::new(Expr::from(value.as_ref())),
                candidates: candidates.iter().map(Expr::from).collect(),
            },
            Expression::Not(inner) => Expr::Not(Box::new(Expr::from(inner.as_ref()))),
            // `sameTerm` is not `=`: it compares terms rather than values, so
            // it is a function and not a `Compare` a rule might push as an
            // equality.
            Expression::SameTerm(left, right) => Expr::Function {
                name: "sameTerm".to_owned(),
                args: vec![Expr::from(left.as_ref()), Expr::from(right.as_ref())],
            },
            Expression::Add(left, right) => arithmetic("+", left, right),
            Expression::Subtract(left, right) => arithmetic("-", left, right),
            Expression::Multiply(left, right) => arithmetic("*", left, right),
            Expression::Divide(left, right) => arithmetic("/", left, right),
            Expression::UnaryPlus(inner) => Expr::Function {
                name: "+".to_owned(),
                args: vec![Expr::from(inner.as_ref())],
            },
            Expression::UnaryMinus(inner) => Expr::Function {
                name: "-".to_owned(),
                args: vec![Expr::from(inner.as_ref())],
            },
            Expression::Bound(variable) => Expr::Function {
                name: "BOUND".to_owned(),
                args: vec![Expr::Var(variable.as_str().to_owned())],
            },
            Expression::If(condition, then, otherwise) => Expr::Function {
                name: "IF".to_owned(),
                args: vec![
                    Expr::from(condition.as_ref()),
                    Expr::from(then.as_ref()),
                    Expr::from(otherwise.as_ref()),
                ],
            },
            Expression::Coalesce(args) => Expr::Function {
                name: "COALESCE".to_owned(),
                args: args.iter().map(Expr::from).collect(),
            },
            Expression::FunctionCall(function, args) => Expr::Function {
                name: function.to_string(),
                args: args.iter().map(Expr::from).collect(),
            },
            Expression::Exists(pattern) => Expr::Opaque(format!("EXISTS {{ {pattern} }}")),
        }
    }
}

fn arithmetic(name: &str, left: &Expression, right: &Expression) -> Expr {
    Expr::Function {
        name: name.to_owned(),
        args: vec![Expr::from(left), Expr::from(right)],
    }
}

fn flatten_and(left: &Expression, right: &Expression) -> Vec<Expr> {
    let mut out = Vec::new();
    for side in [left, right] {
        match Expr::from(side) {
            Expr::And(parts) => out.extend(parts),
            other => out.push(other),
        }
    }
    out
}

fn flatten_or(left: &Expression, right: &Expression) -> Vec<Expr> {
    let mut out = Vec::new();
    for side in [left, right] {
        match Expr::from(side) {
            Expr::Or(parts) => out.extend(parts),
            other => out.push(other),
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

/// One aggregate of a grouping, under the variable spargebra bound it to.
///
/// That variable is the internal one for `(COUNT(*) AS ?n)` -- the name the
/// author wrote is on the [`PlanOp::Bind`] one level up, which a naive plan
/// keeps as a node, so nothing is lost by not resolving it here.
#[derive(Debug, Clone)]
pub struct Measure {
    pub var: String,
    pub aggregate: AggregateExpression,
}

/// One `ORDER BY` term.
#[derive(Debug, Clone)]
pub struct SortTerm {
    pub expr: Expr,
    pub desc: bool,
}

/// Whose ordering a [`PlanOp::Sort`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrigin {
    /// The query's own `ORDER BY`.
    Query,
    /// R3's restoring sort, over the ordinal the executor numbers the
    /// statement's rows into.
    Ordinal,
}

/// One value a [`PlanOp::Scan`] reads, and whether reading it fans out.
///
/// `multivalued` is the field the fold rule's precondition rests on. 28d
/// writes the scan as `requires [hasName, hasTrafficKind]` and observes that
/// no invariant can catch a fold that drops the unnest; with multiplicity on
/// the slot, [`Plan::fanout_restored`] can.
///
/// A *path* and not a name, because a value inside an inlined structure is
/// still a value the SQL side can read: `?s :location ?loc . ?loc :longitude
/// ?lon` reads `["location", "longitude"]`, which is what the star
/// decomposition calls a `PathFilter` and renders by walking into the JSON.
/// One name is the common case and a one-element path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanSlot {
    pub path: Vec<String>,
    /// The variable the folded `match` bound to this slot's value, when the
    /// read binds one.
    ///
    /// `None` for a read that constrains the value without naming it: `?s
    /// :name "BX517"` asserts that the slot exists *and* what it holds, and
    /// the existence half is a slot the scan reads while the value half is a
    /// condition above it. The scoper's star says the same thing by listing
    /// the name in `required_fields` with no entry in `slot_variables`.
    ///
    /// A slot with no variable binds nothing, so nothing above the scan can
    /// read it: no condition resolves through it, no join keys on it, and a
    /// multivalued one owes no unnest -- there is no binding whose
    /// multiplicity could be lost.
    pub var: Option<String>,
    /// Whether the slot holds an array, so one record answers the query once
    /// per value.
    pub multivalued: bool,
    pub presence: SlotPresence,
}

/// Whether a scan *requires* the value it reads, or only allows it.
///
/// The scoper's star decomposition carries it as `required_fields` versus
/// `optional_fields`, and it decides one thing in the SQL: whether an
/// `object_data ? 'slot'` existence check is emitted.
///
/// **Orthogonal to whether the read binds a variable**, which is
/// [`ScanSlot::var`]. The two facts together are the whole of what a scan does
/// with a value, and keeping them apart is what let the optional read stop
/// being a special case:
///
/// | presence | `var` | what it is |
/// |---|---|---|
/// | `Required` | `Some` | a mandatory read: no value, no row |
/// | `Required` | `None` | the existence half of `?s :name "BX"` |
/// | `Optional` | `None` | delivered for the engine's benefit, read by nothing in SQL |
/// | `Optional` | `Some` | an *absorbed* optional read: a nullable column the SQL side binds |
///
/// The last row is what makes a missing-value bucket possible, and it is also
/// what makes the claim honest. A column delivered but bound by nothing does
/// not produce the solution an `OPTIONAL` asks for -- the engine does, and a
/// scan claiming it would be a node saying it did something it did not. A
/// nullable column the SQL side *binds* produces exactly those solutions: the
/// value where there is one, and no binding where there is not. So the claim
/// follows the binding rather than the existence check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotPresence {
    /// `object_data ? 'slot'` (and not JSON `null`): a record without a value
    /// is not a row.
    Required,
    /// No existence check, so a record without a value is still a row and the
    /// column reads as `NULL` there.
    Optional,
}

/// The reference a pushed join joins on, recorded rather than re-derived.
///
/// The same edge as [`crate::sparql_scoper::JoinEdge`], whose `left` is the
/// referenced star, `right` the star holding the foreign key and `right_slot`
/// the slot holding it -- named here for what each is, because "left" and
/// "right" also name the sides of the plan node and the two need not line up.
///
/// A rule could leave this out: `on` plus the scans below determine it, which
/// is the derivation the rule performs. Recording it means a consumer does not
/// repeat that derivation -- and a derivation performed twice is where a
/// renderer comes to disagree with the plan it is rendering. It also gives
/// [`Plan::reference_joins_agree`] something to check, so a rule that records
/// the wrong direction fails at the rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceEdge {
    /// The star whose records are referenced: its identifier is the value the
    /// foreign key holds.
    pub referenced: String,
    /// The star holding the foreign key.
    pub holder: String,
    /// The slot on `holder` whose value is `referenced`'s identifier.
    pub slot: String,
    /// The hops from the holder's record to the structure that holds `slot`:
    /// empty for a column of the record, `[hasCoveredSection]` for a
    /// reference held by an unnested element of that collection -- the
    /// design's element-held edge, which the statement reads off the
    /// element's row (`e.value->>'slot'`) and never as the fetch's
    /// any-element containment.
    pub path: Vec<String>,
}

/// The key a pushed join joins on, beside the reference edge: two columns
/// that hold the same term (op 5 of the design), recorded rather than
/// re-derived so a renderer reads a fact and [`Plan::join_keys_agree`] can
/// check it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinKey {
    /// `left.<identity> = right.<identity>`: two records of one class, each
    /// side's `var` a scanned star's identity or a relation column carrying
    /// one. Text equality of two IRIs is term equality.
    Identity { var: String, class_uri: String },
    /// Two inlined elements of one `(holder class, path)`: equal iff the
    /// whole occurrence identifier agrees -- the blank node's identity in the
    /// graph the engine answers over.
    Element {
        var: String,
        holder_class_uri: String,
        path: Vec<String>,
    },
    /// `on = []`: every pair. `CROSS JOIN`, or `LEFT JOIN … ON true`.
    Cross,
    /// One side is a [`PlanOp::Values`] lowered as a constant table (M1 of
    /// `docs/design/sparql-schema-relations-and-row-finish.md`), and the
    /// join is SQL equality between its key column and the other side's
    /// column for `var` -- which is SPARQL compatibility *only* under the
    /// preconditions [`crate::sparql_constant::LowerConstantRelation`]
    /// checks (K1–K7), and [`Plan::join_keys_agree`] checks again.
    ///
    /// `translation` is how a cell becomes the stored text the other
    /// column holds; `column` names that column for a reader; `kept` and
    /// `dropped` count the table's rows after the translation -- a dropped
    /// row is one whose term lies outside the other column's image, which
    /// matches nothing because the other side binds `var` in every solution.
    Value {
        var: String,
        translation: KeyTranslation,
        column: String,
        kept: usize,
        dropped: usize,
    },
}

/// How a constant table's key cell becomes the stored text of the column it
/// is compared with: the inverse image of that column's stored-to-term map,
/// which is what makes SQL equality `sameTerm` (M1's K4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyTranslation {
    /// A record's identity: the IRI's own text.
    Identity,
    /// An enum slot: a concept IRI → the stored code(s) that mean it.
    EnumCode,
    /// A string slot (plain, or of one fixed language): the lexical form.
    Lexical,
}

impl KeyTranslation {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Identity => "identity",
            Self::EnumCode => "enum→code",
            Self::Lexical => "lexical",
        }
    }

    /// What a dropped cell is, for a printout: what it lies outside of.
    pub fn outside(&self) -> &'static str {
        match self {
            Self::Identity => "not an IRI",
            Self::EnumCode => "outside enum",
            Self::Lexical => "of another kind",
        }
    }
}

impl fmt::Display for JoinKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity { var, class_uri } => {
                write!(f, "identity ?{var} of {}", shorten(class_uri))
            }
            Self::Element { var, path, .. } => write!(f, "element ?{var} at {}", path.join(".")),
            Self::Cross => f.write_str("cross"),
            Self::Value {
                var,
                translation,
                column,
                ..
            } => write!(f, "value ?{var} ({column}, {})", translation.as_str()),
        }
    }
}

/// One step of a plan.
///
/// Inputs are node indices, so the tree is a flat vector and a rewrite is an
/// edit to it. Nothing here is nested, which is what lets a rule insert or
/// drop a node and have [`Plan::well_formed`] check the result.
#[derive(Debug, Clone)]
pub enum PlanOp {
    /// The single empty solution: what an empty group graph pattern matches,
    /// and the identity a join over nothing needs.
    Unit,
    /// One triple pattern, matched against the graph.
    ///
    /// There is no scan in a naive plan -- a scan is already a pushdown
    /// decision, so naively each triple pattern is a match, and the joins
    /// between them are nodes too.
    Match {
        pattern: Box<TriplePattern>,
        /// The graph this triple is matched against.
        /// [`GraphReads::Data`] for a triple read from the data graph --
        /// outside any `GRAPH`, or under one that names the data graph --
        /// which holds `rdf:type` triples the way the plan's one inference
        /// ([`Plan::data_inference`]) writes them.
        ///
        /// Any other value is a triple under a [`PlanOp::Graph`] that stays:
        /// the datamodel ([`GraphReads::Schema`]), `GRAPH ?g` or a graph the
        /// endpoint does not serve ([`GraphReads::Other`]). No data rule may
        /// fold such a triple into a [`PlanOp::Scan`] -- the records a scan
        /// reads are the data graph's, not that graph's.
        reads: GraphReads,
    },
    /// A property path. Engine-only, and no rule pushes one.
    Path {
        subject: TermPattern,
        path: Box<PropertyPathExpression>,
        object: TermPattern,
    },
    /// An inline table.
    Values {
        variables: Vec<Variable>,
        rows: Vec<Vec<Option<GroundTerm>>>,
    },
    /// A natural join. `on` is the variables both sides bind, which is what
    /// the join is on in SPARQL.
    Join {
        left: NodeId,
        right: NodeId,
        on: Vec<String>,
        /// The reference edge this join joins on, once a rule has pushed it.
        ///
        /// `None` in a naive plan and on any join no rule pushed: a natural
        /// join on a shared variable is not necessarily a reference, and
        /// recording one that is not is what
        /// [`Plan::reference_joins_agree`] refuses.
        reference: Option<ReferenceEdge>,
        /// The column key this join joins on, once op 5 has pushed it: two
        /// identities, two elements, or no key at all. Exclusive with
        /// `reference`; [`Plan::join_keys_agree`] checks it.
        key: Option<JoinKey>,
    },
    /// `OPTIONAL`, as an operator rather than a plan-level node.
    LeftJoin {
        left: NodeId,
        right: NodeId,
        /// The reference edge this join joins on, once a rule has pushed it.
        ///
        /// Same field and same reason as [`PlanOp::Join`]'s: the direction is
        /// recorded rather than re-derived, and
        /// [`Plan::reference_joins_agree`] checks it against the scans.
        reference: Option<ReferenceEdge>,
        /// The column key, as on [`PlanOp::Join`].
        key: Option<JoinKey>,
        /// The condition spargebra lifts out of `OPTIONAL { ... FILTER(x) }`.
        ///
        /// Claimed by this node, per conjunct: nothing pushes it (it decides
        /// whether the optional side matched, so applying it to the fetch
        /// drops the rows the join exists to keep), and an obligation nobody
        /// claims is what makes losing it visible.
        condition: Option<Expr>,
        /// A *match witness*: a fresh variable this join binds to `true` in
        /// exactly the solutions where its right side matched, and leaves
        /// unbound where the left row was kept unextended. Set only by the
        /// lifting rules R1 and R2 (`crate::sparql_lift`), which read it
        /// above the join as `BOUND(?m)`. In algebra it is `BIND(true AS
        /// ?m)` appended to the right side; in SQL it is a column that is
        /// non-`NULL` exactly when the right side joined.
        witness: Option<String>,
    },
    /// `FILTER NOT EXISTS { ... }`: rows of `left` with no solution in
    /// `right`.
    ///
    /// A node rather than an opaque condition above a left join, because the
    /// negation is the whole question and a plan that cannot see it cannot
    /// push it. It binds `left`'s variables only — `NOT EXISTS` tests, it does
    /// not bind — and it claims the filter obligation the block raised.
    ///
    /// **Why this may narrow the fetch, where a positive `EXISTS` may not.**
    /// The engine re-runs the whole query over the fetched instances. Pushing
    /// this leaves the fetch holding exactly the rows with no match, and no
    /// record of the right side at all — over which `NOT EXISTS` holds
    /// vacuously, which is the same answer the anti-join computed. A pushed
    /// `EXISTS` would leave the fetch holding rows whose matches are *not*
    /// fetched, over which `EXISTS` is vacuously false: every row would be
    /// dropped. So the negation pushes and the positive one does not.
    AntiJoin {
        left: NodeId,
        right: NodeId,
        /// The reference edge the negation correlates on, once a rule has
        /// pushed it. Same field and same reason as [`PlanOp::LeftJoin`]'s.
        reference: Option<ReferenceEdge>,
    },
    Union {
        left: NodeId,
        right: NodeId,
    },
    Minus {
        left: NodeId,
        right: NodeId,
    },
    Filter {
        input: NodeId,
        condition: Expr,
    },
    /// `BIND`, and the `Extend` spargebra uses to alias an aggregate.
    Bind {
        input: NodeId,
        var: String,
        expr: Expr,
    },
    Group {
        input: NodeId,
        keys: Vec<String>,
        measures: Vec<Measure>,
        /// Conditions on the grouped rows: SPARQL's `HAVING`, as SQL's.
        ///
        /// Empty until the grouping rule pushes the filters above the grouping
        /// into it, which it may do only because SQL says the same thing with
        /// a `HAVING` clause -- a filter over aggregates is not an operator
        /// above a grouping in SQL, it is part of it. Each condition names a
        /// key or a measure; which column that is, and whether the constant it
        /// compares against is one SQL may compare against that column, is the
        /// lowering's question.
        having: Vec<Expr>,
    },
    Sort {
        input: NodeId,
        terms: Vec<SortTerm>,
        /// Whose ordering this is: the query's `ORDER BY`, or the sort that
        /// restores the statement's row order from its ordinal (R3). No rule
        /// matches an `Ordinal` sort and no progress measure counts one.
        origin: SortOrigin,
    },
    /// The executor numbers its input's rows `1, 2, …` into `var`, in the
    /// order they arrive. Only R3 (`crate::sparql_lift`) places one, directly
    /// above the SQL statement whose row order it records, and only an
    /// `Ordinal` sort reads it: order crosses the SQL/engine boundary as data,
    /// because no engine operator is trusted to preserve it.
    Number {
        input: NodeId,
        var: String,
    },
    Distinct {
        input: NodeId,
    },
    /// `REDUCED`. Discharges nothing: the query may drop duplicates or keep
    /// them, so there is no obligation to enumerate.
    Reduced {
        input: NodeId,
    },
    Slice {
        input: NodeId,
        limit: Option<usize>,
        offset: usize,
    },
    /// The variables the query asked for, in `SELECT` order.
    Project {
        input: NodeId,
        vars: Vec<String>,
    },
    /// A *barrier*: the root of a scope, a subtree SPARQL evaluates to a
    /// solution multiset of its own and combines with the outside through
    /// `vars` and nothing else.
    ///
    /// Two things put one here, and the builder constructs both, so the
    /// logical plan has one shape for a unit whether or not anything lowers
    /// it (`docs/design/sparql-scopes-as-relations.md`, *The fact: a scope*):
    ///
    /// * a sub-`SELECT`. The **complete** sub-query -- its own `Slice`,
    ///   `Distinct`, `Project`, `Sort` included, built on a spine of its own
    ///   -- is the input, and `vars` is its projection. The barrier is
    ///   therefore always the direct input of the node that combines the
    ///   sub-query with the outside, and always has every modifier beneath
    ///   it. `domain` is the naming domain it opens: a variable inside it
    ///   the projection does not export is private to it, and the scoper
    ///   numbers its domains in the same walk.
    /// * the body of an `OPTIONAL` (and an `EXISTS` block read as a left
    ///   join side): every variable the body binds is exported, which is the
    ///   identity projection `Project(R, vars(R)) ≡ R` -- op 1 of the
    ///   design, applied by the builder rather than by a rule so the boundary
    ///   never depends on rule order. It opens no naming domain: the `?a`
    ///   inside an `OPTIONAL` *is* the outer `?a`.
    SubSelect {
        input: NodeId,
        vars: Vec<String>,
        /// The naming domain this barrier opens, when it is a sub-`SELECT`;
        /// `None` for an `OPTIONAL` body. Numbered from 1 in the builder's
        /// walk order; the scoper's `__d{n}` suffix is the same number.
        domain: Option<usize>,
    },
    Graph {
        input: NodeId,
        name: String,
    },
    Service {
        input: NodeId,
        name: String,
        silent: bool,
    },
    /// Rows of one class, with the existence checks the folded matches imply.
    ///
    /// Build one with [`scan_with_fanout`] rather than by hand: a scan yields
    /// one row per record, and a multivalued slot needs its [`PlanOp::Unnest`]
    /// in the same edit.
    Scan {
        star_var: String,
        class_uri: String,
        /// Every class whose records have `class_uri` among their `rdf:type`s
        /// under the inference of the plan's one data graph ([`Plan::data_inference`]; canonical
        /// IRIs, sorted, deduplicated, `class_uri` included): `type_family` of
        /// the class. Under [`TypeInference::ASSERTED`] that is `class_uri` alone.
        /// Under that inference `?s a class_uri` holds for every record of one of
        /// them. [`Plan::scan_classes_agree`] checks it against the schema.
        classes: Vec<String>,
        /// The variable bound to the record's direct type, read from the
        /// `asset_type` column, once a rule has folded
        /// `sesame:directType ?t` into the scan. `None` until then.
        direct_type: Option<String>,
        /// The classes the query fixed the record's *direct type* to
        /// (`?s sesame:directType <C>`), canonical IRIs sorted. Empty: no
        /// constraint. A record is read only when its `asset_type` is in
        /// here *and* in [`classes`](PlanOp::Scan::classes), so the lowering
        /// writes `asset_types = classes ∩ direct_type_in`
        /// ([`crate::sparql_ops::Op::Scan`]); `classes` itself stays
        /// `type_family` of the class, which is the invariant
        /// [`Plan::scan_classes_agree`] checks.
        direct_type_in: Vec<String>,
        slots: Vec<ScanSlot>,
        /// Values the query fixed the record's *identity* to.
        ///
        /// Not a slot and not a JSONB path: the identifier is the record's own
        /// URI, which lives in an indexed column, and the scoper's star
        /// decomposition carries it apart from `filters` for exactly that
        /// reason. A scan with one of these reads one record; a scan without
        /// reads the class.
        ///
        /// The writer emits *no triple* for the identifier -- it is the
        /// subject IRI -- and a constant here restricts the star's subject to
        /// that IRI, which is what the query's subject constant, `VALUES ?s`
        /// or `FILTER(?s = <iri>)` mean, so it does not stop a statement
        /// answering alone.
        identifier_values: Vec<String>,
    },
    /// One row per element of a multivalued slot, so row count matches
    /// solution count. Without it a record with three values counts once.
    Unnest {
        input: NodeId,
        star_var: String,
        slot_path: Vec<String>,
        /// The variable this element binds -- the one the folded `match` read
        /// the slot into.
        ///
        /// Without it, a condition above the unnest can only name the array,
        /// and `(?s, [trafficKinds])` then means the column to one reader and
        /// an element to another. With it, [`SlotReading::BoundElement`] has
        /// something to refer to and [`Plan::fanout_restored`] can check that
        /// the unnest restoring a slot's fan-out is the one binding that
        /// slot's variable.
        var: String,
        /// Whether the row survives a collection with no elements.
        ///
        /// [`SlotPresence::Required`] is a `CROSS JOIN LATERAL`: a record with
        /// an empty array supplies no rows, which is what a required read
        /// means. [`SlotPresence::Optional`] is a `LEFT JOIN LATERAL`: the
        /// record answers once with the variable unbound, which is what an
        /// `OPTIONAL` over a collection means -- and getting it wrong is a
        /// smaller count with nothing to say a record was dropped.
        ///
        /// Stated on the fan-out as well as on the slot it fans out, for the
        /// reason `reading` and `optional_side` are stated on a filter: a fact
        /// a renderer has to fetch from another node is a fact it can forget
        /// to fetch. The lowering refuses a plan where the two disagree.
        presence: SlotPresence,
    },
    /// Solutions to triples.
    Construct {
        input: NodeId,
        template: Vec<TriplePattern>,
    },
    /// The triples *about* the resources a solution names. The expansion rule
    /// is a separate question from the plan shape, so the node carries the
    /// variables and nothing else.
    Describe {
        input: NodeId,
        vars: Vec<String>,
    },
    /// Solutions to a boolean.
    Ask {
        input: NodeId,
    },
}

impl PlanOp {
    /// The inputs this node consumes, for a walk that does not match on the
    /// variant.
    pub fn inputs(&self) -> Vec<NodeId> {
        self.input_ids().collect()
    }

    /// [`PlanOp::inputs`] without the allocation, for the walks that ask it
    /// of every node on every step -- [`Plan::feeds`] and what is built on
    /// it. A node has at most two inputs, so the answer fits in a pair.
    pub fn input_ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        let (first, second): (Option<NodeId>, Option<NodeId>) = match self {
            Self::Unit | Self::Match { .. } | Self::Path { .. } | Self::Values { .. } => {
                (None, None)
            }
            Self::Scan { .. } => (None, None),
            Self::Join { left, right, .. }
            | Self::LeftJoin { left, right, .. }
            | Self::AntiJoin { left, right, .. }
            | Self::Union { left, right }
            | Self::Minus { left, right } => (Some(*left), Some(*right)),
            Self::Filter { input, .. }
            | Self::Bind { input, .. }
            | Self::Group { input, .. }
            | Self::Sort { input, .. }
            | Self::Number { input, .. }
            | Self::Distinct { input }
            | Self::Reduced { input }
            | Self::Slice { input, .. }
            | Self::Project { input, .. }
            | Self::SubSelect { input, .. }
            | Self::Graph { input, .. }
            | Self::Service { input, .. }
            | Self::Unnest { input, .. }
            | Self::Construct { input, .. }
            | Self::Describe { input, .. }
            | Self::Ask { input } => (Some(*input), None),
        };
        first.into_iter().chain(second)
    }

    /// Renumber this node's inputs. What a rule that drops or inserts a node
    /// has to do to every node above it, and the invariant
    /// [`Plan::well_formed`] exists to catch when it does not.
    pub fn map_inputs(&mut self, mut remap: impl FnMut(NodeId) -> NodeId) {
        match self {
            Self::Unit
            | Self::Match { .. }
            | Self::Path { .. }
            | Self::Values { .. }
            | Self::Scan { .. } => {}
            Self::Join { left, right, .. }
            | Self::LeftJoin { left, right, .. }
            | Self::AntiJoin { left, right, .. }
            | Self::Union { left, right }
            | Self::Minus { left, right } => {
                *left = remap(*left);
                *right = remap(*right);
            }
            Self::Filter { input, .. }
            | Self::Bind { input, .. }
            | Self::Group { input, .. }
            | Self::Sort { input, .. }
            | Self::Number { input, .. }
            | Self::Distinct { input }
            | Self::Reduced { input }
            | Self::Slice { input, .. }
            | Self::Project { input, .. }
            | Self::SubSelect { input, .. }
            | Self::Graph { input, .. }
            | Self::Service { input, .. }
            | Self::Unnest { input, .. }
            | Self::Construct { input, .. }
            | Self::Describe { input, .. }
            | Self::Ask { input } => *input = remap(*input),
        }
    }

    /// A short name, for a printout and for a rule that looks for its own
    /// shape.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Unit => "unit",
            Self::Match { .. } => "match",
            Self::Path { .. } => "path",
            Self::Values { .. } => "values",
            Self::Join { .. } => "join",
            Self::LeftJoin { .. } => "leftjoin",
            Self::AntiJoin { .. } => "antijoin",
            Self::Union { .. } => "union",
            Self::Minus { .. } => "minus",
            Self::Filter { .. } => "filter",
            Self::Bind { .. } => "bind",
            Self::Group { .. } => "group",
            Self::Sort { .. } => "sort",
            Self::Number { .. } => "number",
            Self::Distinct { .. } => "distinct",
            Self::Reduced { .. } => "reduced",
            Self::Slice { .. } => "slice",
            Self::Project { .. } => "project",
            Self::SubSelect { .. } => "subselect",
            Self::Graph { .. } => "graph",
            Self::Service { .. } => "service",
            Self::Scan { .. } => "scan",
            Self::Unnest { .. } => "unnest",
            Self::Construct { .. } => "construct",
            Self::Describe { .. } => "describe",
            Self::Ask { .. } => "ask",
        }
    }

    /// Whether this operator's result depends on how many rows it is given.
    ///
    /// The question the fifth invariant asks of a fan-out: a `COUNT` counts
    /// rows, a `DISTINCT` removes duplicate ones, a `SLICE` takes the first
    /// few. Restoring multiplicity *after* one of these has already read the
    /// rows is a wrong answer -- a count of records where the query counts
    /// solutions -- so the unnest has to be below them.
    ///
    /// A `Sort` is not here: it reorders rows without changing how many there
    /// are, so a fan-out on either side of one produces the same multiset.
    pub fn collapses_rows(&self) -> bool {
        matches!(
            self,
            Self::Group { .. } | Self::Distinct { .. } | Self::Reduced { .. } | Self::Slice { .. }
        )
    }

    /// What this operator produces, which is a property of the operator and
    /// not a choice, so a node's [`Node::output`] cannot disagree with its op.
    pub fn output_kind(&self) -> OutputKind {
        match self {
            Self::Construct { .. } | Self::Describe { .. } => OutputKind::Triples,
            Self::Ask { .. } => OutputKind::Boolean,
            _ => OutputKind::Solutions,
        }
    }
}

/// One node with its bookkeeping.
#[derive(Debug, Clone)]
pub struct Node {
    pub op: PlanOp,
    pub executor: Executor,
    /// The node's identity across rewrites. See [`NodeKey`].
    pub key: NodeKey,
    /// What this node produces. Redundant with
    /// [`PlanOp::output_kind`] and kept as a field because 28d asks every node
    /// to *declare* it; [`Plan::well_formed`] checks the two agree, so a hand
    /// built node cannot claim to emit triples from a filter.
    pub output: OutputKind,
    /// Obligations this node discharges.
    pub discharges: Vec<ObligationId>,
}

impl Node {
    /// An engine-executed node: what every node of a naive plan is.
    pub fn engine(op: PlanOp, discharges: Vec<ObligationId>) -> Self {
        Self {
            output: op.output_kind(),
            op,
            executor: Executor::Engine,
            key: NodeKey::UNASSIGNED,
            discharges,
        }
    }

    /// An SQL-executed node, for a rule that has pushed one down.
    pub fn sql(op: PlanOp, discharges: Vec<ObligationId>) -> Self {
        Self {
            output: op.output_kind(),
            op,
            executor: Executor::Sql,
            key: NodeKey::UNASSIGNED,
            discharges,
        }
    }
}

/// A scan and the unnests its multivalued slots demand, as one edit.
///
/// The precondition from 28d, made structural: a `match` on a multivalued slot
/// fans out -- one solution per value, which is what SPARQL means -- while a
/// scan yields one row per record. Folding one without its unnest silently
/// collapses multiplicity, so a record with three traffic kinds counts once
/// instead of three times. There is one way to build a scan for a plan, and it
/// is this function, which derives the unnests from the same slot list that
/// decides what the scan reads.
///
/// Returns the nodes bottom-up: the scan, then one unnest per multivalued
/// slot, each consuming the one before it. The caller appends them in order
/// and treats the last as the folded subtree's root.
pub fn scan_with_fanout(
    star_var: &str,
    class_uri: &str,
    // The classes the scan stands for under the plan's inference
    // (`scan_classes`): the caller has the schema, this function does not.
    classes: Vec<String>,
    slots: Vec<ScanSlot>,
    // `identifier_values`: the record's identity, when the query named it
    // rather than a variable. A constant subject scans one row, against the
    // indexed identifier column. Empty for a variable subject, whose identity
    // a rule folds later if the query constrains it.
    identifier_values: Vec<String>,
    at: NodeId,
    discharges: Vec<ObligationId>,
) -> Vec<Node> {
    // A slot that *binds* a variable owes a fan-out, whatever its presence: a
    // consumer counting solutions counts one per element. A delivered slot
    // exposes no binding above the scan, so nothing counts its values and
    // there is no multiplicity to restore -- fanning one out would multiply
    // rows for a read nobody reads.
    let fanning: Vec<(Vec<String>, String, SlotPresence)> = slots
        .iter()
        .filter(|slot| slot.multivalued)
        .filter_map(|slot| {
            slot.var
                .clone()
                .map(|var| (slot.path.clone(), var, slot.presence))
        })
        .collect();
    let mut out = vec![Node::sql(
        PlanOp::Scan {
            star_var: star_var.to_owned(),
            class_uri: class_uri.to_owned(),
            classes,
            direct_type: None,
            direct_type_in: Vec::new(),
            slots,
            identifier_values,
        },
        discharges,
    )];
    for (path, var, presence) in fanning {
        let input = at + out.len() - 1;
        out.push(Node::sql(
            PlanOp::Unnest {
                input,
                star_var: star_var.to_owned(),
                slot_path: path,
                var,
                presence,
            },
            Vec::new(),
        ));
    }
    out
}

// ---------------------------------------------------------------------------
// The plan
// ---------------------------------------------------------------------------

/// A query as a tree of nodes, with the root last.
#[derive(Debug, Clone)]
pub struct Plan {
    pub form: QueryForm,
    pub obligations: Vec<Obligation>,
    pub nodes: Vec<Node>,
    /// Obligations no node discharges. Empty in a naive plan, which is why a
    /// naive plan is already an answer.
    pub residual: Vec<ObligationId>,
    /// The next [`NodeKey`] to hand out. Keys are never reused.
    pub next_key: usize,
    /// Where each obligation was raised: the barrier of the scope the node
    /// that first claimed it was in, `None` for the outermost scope. What
    /// *obligations stay in their scope* checks a discharge against.
    pub origin: Vec<Option<NodeKey>>,
    /// Nodes a rule removed, each with the node that took its work over --
    /// the input a dropped unary node stood in for, the scan a folded match
    /// became -- or `None` when nothing did. What lets evidence recorded by
    /// key resolve after the node it named is gone. See [`Plan::retire`].
    pub retired: BTreeMap<NodeKey, Option<NodeKey>>,
    /// Obligations a rule moved out of the scope they were raised in, one
    /// step up, each with the node that now claims them: the record *an
    /// obligation stays in its scope* checks such a claim against. Only R1
    /// (`crate::sparql_lift`) writes one.
    pub transfers: Vec<ScopeTransfer>,
    /// What each lifting rule (R1–R3, `crate::sparql_lift`) did, with the
    /// facts it used, in the order it fired: the `rewrites` section of the
    /// printout, so the proof obligations of each match are on the page.
    pub rewrites: Vec<String>,
    /// Exports a lifting rule moved out of a barrier, with the node that
    /// produces the variable now: what the transition check *no demanded
    /// export is dropped* accepts in place of the export, because the
    /// consumer still sees the variable -- produced above the barrier
    /// instead of inside it.
    pub lifted_exports: Vec<LiftedExport>,
    /// The one inference the query reads its records under
    /// ([`crate::sparql_graph_clauses::single_data_graph`]): the inference every
    /// match of a data graph and every scan is under. What
    /// [`Plan::scan_classes_agree`] derives a scan's classes with.
    pub data_inference: TypeInference,
}

/// An export moved out of a barrier by a lifting rule (see
/// [`Plan::lifted_exports`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiftedExport {
    pub barrier: NodeKey,
    pub var: String,
    pub producer: NodeKey,
}

/// An obligation moved one scope up by a rule, with the node that now
/// claims it (see [`Plan::transfers`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeTransfer {
    pub obligation: ObligationId,
    /// The node that claims it now.
    pub via: NodeKey,
    pub rule: &'static str,
}

/// A plan that violates one of the invariants.
///
/// One variant per invariant, naming the nodes involved: "a rule broke
/// something" is not actionable, and the whole point of checking after every
/// application is to be told which rule and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanDefect {
    /// No nodes at all, so there is no root to match against the query form.
    Empty,
    Ledger(LedgerError),
    /// An input that does not precede its node -- what inserting a node
    /// without renumbering leaves behind, and what no type checks.
    IllFormed {
        node: NodeId,
        input: NodeId,
    },
    /// A node whose declared output kind is not what its operator produces.
    MislabelledOutput {
        node: NodeId,
    },
    /// An `Sql` node consuming an `Engine` node. SQL cannot read engine
    /// output, so the frontier has to be a cut.
    FrontierBreach {
        sql: NodeId,
        engine: NodeId,
    },
    /// The root produces something other than the query form.
    WrongOutput {
        form: QueryForm,
        root: OutputKind,
    },
    /// A scan folded a multivalued slot without the unnest that restores its
    /// multiplicity. Not one of 28d's four, and the only one that catches a
    /// *cardinality* error -- see the module docs.
    LostFanout {
        scan: NodeId,
        slot: String,
    },
    /// An `Unnest` for a slot no scan below it folded as multivalued -- the
    /// converse of `LostFanout`, and checkable only because the unnest names
    /// the variable it binds. See [`Plan::fanout_restored`].
    StrayFanout {
        unnest: NodeId,
    },
    /// A fan-out that happens after something already read the rows: a
    /// `COUNT`, a `DISTINCT` or a `SLICE` between the scan and its `Unnest`.
    /// The multiplicity is restored, and too late to be counted.
    FanoutAfterCollapse {
        unnest: NodeId,
        collapse: NodeId,
    },
    /// A join whose recorded [`ReferenceEdge`] is not what the scans below it
    /// say. Not one of 28d's, and the invariant that exists because the plan
    /// now records the direction rather than leaving it to be re-derived.
    MisrecordedJoin {
        join: NodeId,
    },
    /// A scan whose `classes` are not the type family of its `class_uri`
    /// under its `inference`. See [`Plan::scan_classes_agree`].
    MisrecordedScanClasses {
        scan: NodeId,
    },
    /// A scan whose classes cannot be derived at all, so the invariant cannot
    /// be checked: the schema's error, not a mismatch. See
    /// [`ScanClassesError`].
    ScanClassesUnavailable {
        scan: NodeId,
        error: String,
    },
    /// A rule's edit dropped an export a consumer demanded: the one check
    /// that relates two plans rather than inspecting one. See
    /// [`Plan::check_transition`].
    Transition {
        rule: &'static str,
        defect: crate::sparql_scopes::TransitionDefect,
    },
    /// One of the invariants a scope makes local. See
    /// [`crate::sparql_scopes::ScopeDefect`].
    Scope(crate::sparql_scopes::ScopeDefect),
    /// A boundary restriction whose chain of 3b arms does not hold. See
    /// [`Plan::restriction_chains_hold`].
    Chain(crate::sparql_restrict::ChainDefect),
}

impl fmt::Display for PlanDefect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("plan has no nodes, so it has no root"),
            Self::Ledger(error) => write!(f, "{error}"),
            Self::IllFormed { node, input } => {
                write!(f, "node n{node} reads n{input}, which does not precede it")
            }
            Self::MislabelledOutput { node } => write!(
                f,
                "node n{node} declares an output kind its operator does not produce"
            ),
            Self::FrontierBreach { sql, engine } => write!(
                f,
                "n{sql} runs in SQL but reads n{engine}, which runs in the engine"
            ),
            Self::WrongOutput { form, root } => write!(
                f,
                "a {} query must root in a node producing {}, not {root}",
                form.as_str(),
                form.expects()
            ),
            Self::LostFanout { scan, slot } => write!(
                f,
                "n{scan} folded the multivalued slot '{slot}' without the unnest \
                 that binds its variable, so a record with several values counts once"
            ),
            Self::MisrecordedScanClasses { scan } => write!(
                f,
                "n{scan}: a scan's classes are not the type family of its class under its inference"
            ),
            Self::ScanClassesUnavailable { scan, error } => write!(f, "n{scan}: {error}"),
            Self::MisrecordedJoin { join } => write!(
                f,
                "n{join} records a reference edge the scans below it do not support"
            ),
            Self::FanoutAfterCollapse { unnest, collapse } => write!(
                f,
                "n{collapse} reads rows the fan-out at n{unnest} has not produced yet, \
                 so it counts records where the query counts solutions"
            ),
            Self::StrayFanout { unnest } => write!(
                f,
                "n{unnest} fans out a slot no scan below it read as multivalued, \
                 so it multiplies rows nothing asked for"
            ),
            Self::Transition { rule, defect } => write!(f, "{rule}: {defect}"),
            Self::Scope(defect) => write!(f, "{defect}"),
            Self::Chain(defect) => write!(f, "{defect}"),
        }
    }
}

impl Plan {
    /// The root: the node every other node feeds.
    pub fn root(&self) -> Option<&Node> {
        self.nodes.last()
    }

    /// A plan over these nodes, keyed from scratch. For a builder or a test
    /// that assembles nodes by hand; a rule edits an existing plan through
    /// [`Plan::rebuild`].
    pub fn from_nodes(form: QueryForm, obligations: Vec<Obligation>, nodes: Vec<Node>) -> Self {
        let mut plan = Plan {
            form,
            obligations,
            nodes: Vec::new(),
            residual: Vec::new(),
            next_key: 1,
            origin: Vec::new(),
            retired: BTreeMap::new(),
            transfers: Vec::new(),
            rewrites: Vec::new(),
            lifted_exports: Vec::new(),
            data_inference: TypeInference::ASSERTED,
        };
        plan.install(nodes);
        plan.record_origins();
        plan
    }

    /// Record where each obligation was raised: the scope of the node that
    /// claims it now. Called once, on the plan as built.
    fn record_origins(&mut self) {
        let scopes = self.scopes();
        let mut origin: Vec<Option<NodeKey>> = vec![None; self.obligations.len()];
        for (id, node) in self.nodes.iter().enumerate() {
            for claim in &node.discharges {
                if let Some(slot) = origin.get_mut(*claim) {
                    *slot = scopes[id].map(|barrier| self.nodes[barrier].key);
                }
            }
        }
        self.origin = origin;
    }

    /// Install a node list, giving every unkeyed node a fresh key.
    fn install(&mut self, nodes: Vec<Node>) {
        self.nodes = nodes;
        for node in &mut self.nodes {
            if node.key == NodeKey::UNASSIGNED {
                node.key = NodeKey(self.next_key);
                self.next_key += 1;
            }
        }
    }

    /// The current position of a node, by key.
    ///
    /// `None` for a key that is retired or was never issued; a caller that
    /// wants the successor of a retired node asks [`Plan::resolve`].
    pub fn node(&self, key: NodeKey) -> Option<NodeId> {
        self.nodes.iter().position(|node| node.key == key)
    }

    /// The node a key stands for now: itself while it is live, or the node
    /// its work went to when it was retired, followed through any number of
    /// retirements. `None` when the chain ends in a retirement with no
    /// successor.
    pub fn resolve(&self, key: NodeKey) -> Option<NodeId> {
        let mut current = key;
        for _ in 0..=self.retired.len() {
            if let Some(id) = self.node(current) {
                return Some(id);
            }
            match self.retired.get(&current) {
                Some(Some(successor)) => current = *successor,
                _ => return None,
            }
        }
        None
    }

    /// The key at a position.
    pub fn key_of(&self, id: NodeId) -> NodeKey {
        self.nodes[id].key
    }

    /// **The one renumbering primitive.** Replace the node list with one a
    /// rule rebuilt, given where each old position went.
    ///
    /// `remap[old]` is the new position of the old node, or of the node that
    /// took its work over when the rule dropped it -- what every rule already
    /// computes to renumber the inputs above its edit. This reads that same
    /// table to keep the evidence straight: a node whose key is gone from the
    /// new list is *retired* to the key at `remap[old]`, a fresh node gets a
    /// key, and every join's `on` is recomputed from the bindings its sides
    /// now have ([`crate::sparql_rules::refresh_join_variables`]).
    ///
    /// The rules used to do the first and last of these by hand at nine
    /// sites, and none of them did the middle one, because nothing held a
    /// key. Now the ledger can name a node and still be right after the rule
    /// that removes it.
    pub fn rebuild(&mut self, nodes: Vec<Node>, remap: &[Option<NodeId>]) {
        let before = std::mem::take(&mut self.nodes);
        // Keys first, so a node the rule built can be a successor.
        self.install(nodes);
        let live: BTreeSet<NodeKey> = self.nodes.iter().map(|node| node.key).collect();
        for (old, node) in before.iter().enumerate() {
            if live.contains(&node.key) {
                continue;
            }
            let successor = remap
                .get(old)
                .copied()
                .flatten()
                .and_then(|new| self.nodes.get(new))
                .map(|node| node.key);
            self.retired.insert(node.key, successor);
        }
        crate::sparql_rules::refresh_join_variables(self);
    }

    /// Retire a key by hand, for a rule that removes a node without
    /// rebuilding the list. `successor` is the node that took its work over.
    pub fn retire(&mut self, key: NodeKey, successor: Option<NodeKey>) {
        self.retired.insert(key, successor);
    }

    /// All six invariants, in the order a reader of 28d expects them: its four,
    /// the fan-out one stage 1 added, and the join-agreement one stage 2 added
    /// with [`ReferenceEdge`].
    ///
    /// Cheap -- linear in the plan -- which is what makes checking after every
    /// single rule application affordable, and the difference between a rule
    /// chain that can be trusted and one that cannot.
    pub fn check(&self) -> Result<(), PlanDefect> {
        self.ledger_balances().map_err(PlanDefect::Ledger)?;
        self.well_formed()?;
        self.frontier_is_a_cut()?;
        self.root_matches_form()?;
        self.fanout_restored()?;
        self.reference_joins_agree()?;
        // The scope invariants (design, *The invariants that make it
        // local*): closure on producers, one consumer per exporting scope,
        // element reads fanned out, obligations in their scope, evidence
        // resolving. `join_keys_agree` needs the schema and is checked by
        // the driver that has one ([`Plan::check_with`]).
        self.scope_closure().map_err(PlanDefect::Scope)?;
        self.exporting_scope_has_one_consumer()
            .map_err(PlanDefect::Scope)?;
        self.bound_element_reads_have_their_unnest()
            .map_err(PlanDefect::Scope)?;
        self.obligations_stay_in_scope()
            .map_err(PlanDefect::Scope)?;
        self.evidence_resolves().map_err(PlanDefect::Scope)?;
        self.restriction_chains_hold().map_err(PlanDefect::Chain)
    }

    /// [`Plan::check`], plus the invariants that need the schema.
    pub fn check_with(&self, schema: &SchemaView) -> Result<(), PlanDefect> {
        self.check()?;
        self.scan_classes_agree(schema)?;
        self.join_keys_agree(schema).map_err(PlanDefect::Scope)
    }

    /// **Invariant 7.** A scan's `classes` are what the schema says they are.
    ///
    /// `classes` is a fact about the schema -- the classes whose records have
    /// `class_uri` among their `rdf:type`s under the scan's inference -- recorded
    /// on the scan so a renderer reads it instead of re-deriving it. What
    /// would otherwise be a silently wrong `asset_type` filter (a subclass
    /// dropped: rows missing; a stranger added: rows invented) is checked here
    /// by recomputing it with [`scan_classes`], the one function that builds
    /// it.
    pub(crate) fn scan_classes_agree(&self, schema: &SchemaView) -> Result<(), PlanDefect> {
        for (id, node) in self.nodes.iter().enumerate() {
            if let PlanOp::Scan {
                class_uri, classes, ..
            } = &node.op
            {
                let derived =
                    scan_classes(schema, class_uri, self.data_inference).map_err(|error| {
                        PlanDefect::ScanClassesUnavailable {
                            scan: id,
                            error: error.to_string(),
                        }
                    })?;
                if *classes != derived {
                    return Err(PlanDefect::MisrecordedScanClasses { scan: id });
                }
            }
        }
        Ok(())
    }

    /// **Invariant 1.** Every obligation appears exactly once, in a node or in
    /// the residual.
    pub fn ledger_balances(&self) -> Result<(), LedgerError> {
        let mut seen: Vec<usize> = vec![0; self.obligations.len()];
        for id in self
            .nodes
            .iter()
            .flat_map(|node| node.discharges.iter())
            .chain(self.residual.iter())
        {
            if let Some(slot) = seen.get_mut(*id) {
                *slot += 1;
            }
        }
        let missing = seen
            .iter()
            .enumerate()
            .filter(|(_, count)| **count == 0)
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        let duplicated = seen
            .iter()
            .enumerate()
            .filter(|(_, count)| **count > 1)
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        if missing.is_empty() && duplicated.is_empty() {
            Ok(())
        } else {
            Err(LedgerError {
                missing,
                duplicated,
            })
        }
    }

    /// **Invariant 2.** Every node's inputs exist and precede it, and every
    /// node's declared output kind is the one its operator produces.
    pub fn well_formed(&self) -> Result<(), PlanDefect> {
        for (index, node) in self.nodes.iter().enumerate() {
            for input in node.op.inputs() {
                if input >= index {
                    return Err(PlanDefect::IllFormed { node: index, input });
                }
            }
            if node.output != node.op.output_kind() {
                return Err(PlanDefect::MislabelledOutput { node: index });
            }
        }
        Ok(())
    }

    /// **Invariant 3.** No `Sql` node above an `Engine` node.
    ///
    /// Checking direct inputs is enough for the transitive claim: if an `Sql`
    /// node reads an `Sql` node that reads an `Engine` one, the breach is
    /// reported at the lower pair.
    pub fn frontier_is_a_cut(&self) -> Result<(), PlanDefect> {
        for (index, node) in self.nodes.iter().enumerate() {
            if node.executor != Executor::Sql {
                continue;
            }
            for input in node.op.inputs() {
                if self
                    .nodes
                    .get(input)
                    .is_some_and(|below| below.executor == Executor::Engine)
                {
                    return Err(PlanDefect::FrontierBreach {
                        sql: index,
                        engine: input,
                    });
                }
            }
        }
        Ok(())
    }

    /// **Invariant 4.** The root produces what the query form produces.
    pub fn root_matches_form(&self) -> Result<(), PlanDefect> {
        let Some(root) = self.root() else {
            return Err(PlanDefect::Empty);
        };
        if root.output == self.form.expects() {
            Ok(())
        } else {
            Err(PlanDefect::WrongOutput {
                form: self.form,
                root: root.output,
            })
        }
    }

    /// **Invariant 5.** Every multivalued slot a scan folded has its unnest
    /// above it.
    ///
    /// The one check that sees a cardinality error. The ledger cannot: the
    /// obligations are all still claimed exactly once, by the right nodes.
    pub fn fanout_restored(&self) -> Result<(), PlanDefect> {
        for (scan_id, node) in self.nodes.iter().enumerate() {
            let PlanOp::Scan {
                star_var, slots, ..
            } = &node.op
            else {
                continue;
            };
            // Any read that *binds* a multivalued slot owes a fan-out,
            // whatever its presence. An optional one needs the fan-out inside
            // the optional side, which is a `LEFT JOIN LATERAL` -- the
            // presence on the [`PlanOp::Unnest`] is what says so.
            for slot in slots
                .iter()
                .filter(|slot| slot.multivalued && slot.var.is_some())
            {
                let restored = self.nodes.iter().enumerate().find_map(|(id, above)| {
                    let matches = matches!(
                        &above.op,
                        PlanOp::Unnest {
                            star_var: unnest_star,
                            slot_path,
                            var,
                            ..
                        } if unnest_star == star_var
                            && slot_path == &slot.path
                            // The variable too, and not only the path. A
                            // condition above the unnest addresses the element
                            // *through* the name it bound
                            // ([`SlotReading::BoundElement`]), so an unnest
                            // that fans out the right slot under the wrong
                            // name leaves that condition naming an element
                            // nothing bound.
                            && Some(var) == slot.var.as_ref()
                    ) && self.feeds(scan_id, id);
                    matches.then_some(id)
                });
                let Some(unnest) = restored else {
                    return Err(PlanDefect::LostFanout {
                        scan: scan_id,
                        slot: slot.path.join("."),
                    });
                };
                // Restored, and restored *in time*. A fan-out below a scan
                // says nothing about where it sits relative to a `COUNT`: an
                // unnest above the grouping would count records where the
                // query counts solutions, and every other check would pass.
                //
                // Stated only once a plan could group. Written for stage 1 it
                // would have been unfalsifiable -- nothing collapsed rows --
                // and this is the shape the invariant was always meant to
                // catch.
                if let Some(collapse) = self.nodes.iter().enumerate().position(|(id, node)| {
                    node.op.collapses_rows() && self.feeds(scan_id, id) && !self.feeds(unnest, id)
                }) {
                    return Err(PlanDefect::FanoutAfterCollapse { unnest, collapse });
                }
            }
        }

        // The converse, which the invariant needs now that a reading refers to
        // an unnest: an unnest nothing folded multiplies rows by an array no
        // row set has, and a `BoundElement` condition above it would name an
        // element of a slot the scan never read.
        for (id, node) in self.nodes.iter().enumerate() {
            let PlanOp::Unnest {
                star_var,
                slot_path,
                var,
                ..
            } = &node.op
            else {
                continue;
            };
            let folded = self.nodes.iter().enumerate().any(|(scan_id, below)| {
                matches!(
                    &below.op,
                    PlanOp::Scan {
                        star_var: scan_star,
                        slots,
                        ..
                    } if scan_star == star_var
                        && slots.iter().any(|slot| {
                            slot.multivalued
                                && slot_path == &slot.path
                                && slot.var.as_ref() == Some(var)
                        })
                ) && self.feeds(scan_id, id)
            });
            if !folded {
                return Err(PlanDefect::StrayFanout { unnest: id });
            }
        }
        Ok(())
    }

    /// **Invariant 6.** A recorded reference edge says what the scans below
    /// say.
    ///
    /// The direction is a fact about the schema, so no invariant can tell that
    /// a *slot* is really a foreign key -- that is the pushing rule's job,
    /// asked of the same `SlotInlineMode::Reference` the star decomposition
    /// uses. What is checkable, and what would otherwise be a wrong join in a
    /// plan every invariant passed, is *agreement*: the referenced star is
    /// scanned on one side, the holder on the other, the recorded slot is the
    /// one that scan bound to the joined variable, and the join is on that
    /// variable and nothing else.
    pub fn reference_joins_agree(&self) -> Result<(), PlanDefect> {
        for (id, node) in self.nodes.iter().enumerate() {
            // Both join kinds: a left join records the same edge, and a
            // reversed one is the same wrong answer with the rows the
            // `OPTIONAL` keeps thrown in.
            let (left, right, on, edge) = match &node.op {
                PlanOp::Join {
                    left,
                    right,
                    on,
                    reference: Some(edge),
                    ..
                } => (left, right, Some(on), edge),
                PlanOp::LeftJoin {
                    left,
                    right,
                    reference: Some(edge),
                    ..
                } => (left, right, None, edge),
                _ => continue,
            };
            let scanned_on = |side: NodeId, star: &str| -> Option<&Vec<ScanSlot>> {
                self.nodes
                    .iter()
                    .enumerate()
                    .find_map(|(scan, below)| match &below.op {
                        PlanOp::Scan {
                            star_var, slots, ..
                        } if star_var == star && self.feeds(scan, side) => Some(slots),
                        _ => None,
                    })
            };
            let preserved = matches!(node.op, PlanOp::LeftJoin { .. });
            let holds_the_key = |side: NodeId| {
                scanned_on(side, &edge.holder).is_some_and(|slots| {
                    slots
                        .iter()
                        // A one-element path: a foreign key is a column of
                        // the record, and `JoinEdge::right_slot` is one name.
                        // A reference *inside* an inlined structure is not an
                        // edge this vocabulary can express.
                        .any(|slot| {
                            slot.path.as_slice()
                                == edge
                                    .path
                                    .iter()
                                    .cloned()
                                    .chain(std::iter::once(edge.slot.clone()))
                                    .collect::<Vec<_>>()
                                    .as_slice()
                                // A bound, required read is the key a join
                                // reads. A delivered read is not a binding --
                                // except on the *preserved* side of a left
                                // join, where the read sat inside the
                                // `OPTIONAL` and the join's `ON` clause is
                                // what binds the referenced star: the
                                // variable is that star's identity, and the
                                // column stays unbound on purpose
                                // (`AbsorbOptionalReference`). Optional or
                                // required: a required read (the query also
                                // reads the reference outside the `OPTIONAL`,
                                // say as a constant) delivers the same column,
                                // and the `ON` compares it the same way
                                // (#440 gap 2, pepibru GitLab).
                                && ((slot.var.as_deref() == Some(edge.referenced.as_str())
                                    && slot.presence == SlotPresence::Required)
                                    || (preserved && side == *left && slot.var.is_none()))
                                // A *collection* of identifiers is not a
                                // foreign key an equality can compare: the
                                // renderer would emit
                                // `object_data->>'slot' = uri`, compare the
                                // array's text, and match nothing. No rule
                                // pushes one — `foreign_key_on` filters
                                // `!multivalued` — and stating it here makes
                                // that a property of the plan rather than a
                                // promise made elsewhere, which is what lets
                                // the lowering record
                                // `right_multivalued: false` without asking
                                // the schema again.
                                && !slot.multivalued
                        })
                })
            };
            // A left join has no `on`: the variables the two sides share are
            // the query's business, and what the renderer needs is the edge.
            let joins_on_the_edge = on.is_none_or(|on| on.as_slice() == [edge.referenced.clone()]);
            let agrees = joins_on_the_edge
                && ((scanned_on(*left, &edge.referenced).is_some() && holds_the_key(*right))
                    || (scanned_on(*right, &edge.referenced).is_some() && holds_the_key(*left)));
            if !agrees {
                return Err(PlanDefect::MisrecordedJoin { join: id });
            }
        }
        Ok(())
    }

    /// The variables a node's solutions bind.
    ///
    /// Derived from the nodes rather than remembered from the query, because a
    /// rule changes it: folding a match into a scan moves a binding from one
    /// node to another, and collapsing a join removes the node that recorded
    /// which variables the two sides shared. See
    /// [`crate::sparql_rules::refresh_join_variables`].
    pub fn variables_of(&self, node: NodeId) -> BTreeSet<String> {
        let mut memo = vec![None; self.nodes.len()];
        self.variables_memo(node, &mut memo).clone()
    }

    /// [`Plan::variables_of`] for every node at once, for a caller that
    /// asks it of one node after another: a chain of `n` joins answered
    /// one node at a time is `n` walks of the chain, this is one.
    pub fn variables_table(&self) -> Vec<BTreeSet<String>> {
        let mut memo = vec![None; self.nodes.len()];
        for id in 0..self.nodes.len() {
            self.variables_memo(id, &mut memo);
        }
        memo.into_iter().map(Option::unwrap_or_default).collect()
    }

    /// The transfer function behind [`Plan::variables_of`], remembering each
    /// subtree's answer within one question so a join asks its sides once.
    fn variables_memo<'m>(
        &self,
        node: NodeId,
        memo: &'m mut Vec<Option<BTreeSet<String>>>,
    ) -> &'m BTreeSet<String> {
        // An index past the end has no node and binds nothing; the memo has
        // no slot for it either, so the empty answer lives here.
        static NOTHING: BTreeSet<String> = BTreeSet::new();
        if node >= self.nodes.len() {
            return &NOTHING;
        }
        if memo[node].is_some() {
            return memo[node].as_ref().expect("checked");
        }
        let id = node;
        let mut out = BTreeSet::new();
        let node = &self.nodes[id];
        match &node.op {
            PlanOp::Scan {
                star_var,
                slots,
                direct_type,
                ..
            } => {
                out.insert(star_var.clone());
                // The direct type is read from a column every record has.
                out.extend(direct_type.clone());
                // Every slot that *binds* a variable, whatever its presence:
                // an absorbed optional read binds a nullable column, and a
                // variable in scope and possibly unbound is still in scope
                // (which is what a join's `on` is drawn from). A delivered
                // read binds nothing -- its `var` is `None` -- and the
                // `match` that stayed above is what binds it.
                out.extend(slots.iter().filter_map(|slot| slot.var.clone()));
            }
            PlanOp::Match { pattern, .. } => {
                add_term_var(&pattern.subject, &mut out);
                if let NamedNodePattern::Variable(variable) = &pattern.predicate {
                    out.insert(variable.as_str().to_owned());
                }
                add_term_var(&pattern.object, &mut out);
            }
            PlanOp::Path {
                subject, object, ..
            } => {
                add_term_var(subject, &mut out);
                add_term_var(object, &mut out);
            }
            PlanOp::Values { variables, .. } => {
                out.extend(variables.iter().map(|v| v.as_str().to_owned()));
            }
            PlanOp::Group { keys, measures, .. } => {
                out.extend(keys.iter().cloned());
                out.extend(measures.iter().map(|measure| measure.var.clone()));
            }
            PlanOp::Project { vars, .. }
            | PlanOp::SubSelect { vars, .. }
            | PlanOp::Describe { vars, .. } => out.extend(vars.iter().cloned()),
            PlanOp::Bind { input, var, .. } => {
                out.extend(self.variables_memo(*input, memo).iter().cloned());
                out.insert(var.clone());
            }
            PlanOp::Minus { left, .. } => {
                out.extend(self.variables_memo(*left, memo).iter().cloned())
            }
            PlanOp::Number { input, var } => {
                out.extend(self.variables_memo(*input, memo).iter().cloned());
                out.insert(var.clone());
            }
            PlanOp::LeftJoin {
                left,
                right,
                witness,
                ..
            } => {
                out.extend(self.variables_memo(*left, memo).iter().cloned());
                out.extend(self.variables_memo(*right, memo).iter().cloned());
                out.extend(witness.iter().cloned());
            }
            other => {
                for input in other.input_ids() {
                    out.extend(self.variables_memo(input, memo).iter().cloned());
                }
            }
        }
        memo[id] = Some(out);
        memo[id].as_ref().expect("just stored")
    }

    /// The variables this node binds **in every solution it emits**.
    ///
    /// A subset of [`Plan::variables_of`], and the difference is the whole
    /// point. `variables_of` answers *which variables are in scope here* --
    /// the set a join key can be drawn from, the set a name resolves against.
    /// This answers *which variables a solution from here is guaranteed to
    /// have a value for*, which is the question a rule must ask before it
    /// moves an expression across a join.
    ///
    /// They differ wherever SPARQL lets a variable be in scope and unbound:
    /// a `VALUES` column holding `UNDEF`, an `OPTIONAL`'s right side, a
    /// `UNION` arm that does not mention it, a `BIND` whose expression
    /// errored. In every one of those the join above supplies the binding the
    /// side does not have, so a filter evaluated below the join sees an
    /// unbound variable -- an error, which excludes the solution -- where the
    /// same filter above the join sees a value. That is the lost-answer shape
    /// the asset360 review reproduced with
    /// `VALUES (?nm ?tag) { (UNDEF "wild") ("Shared" "specific") }`.
    ///
    /// **The default arm is empty, not the union of the inputs**, and that is
    /// the invariant that keeps this sound as node kinds are added: a node
    /// kind nobody has taught this function about guarantees nothing, so a
    /// rule keyed on it declines and the plan keeps the behaviour it had.
    /// `variables_of`'s default is the opposite, because being in scope *is*
    /// inherited from the inputs.
    pub fn definitely_bound_of(&self, node: NodeId) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let Some(node) = self.nodes.get(node) else {
            return out;
        };
        match &node.op {
            // A scan's star and its *required* slots: exactly what
            // `variables_of` already says, for the same reason -- a delivered
            // (`Optional`) read may come back null.
            PlanOp::Scan {
                star_var,
                slots,
                direct_type,
                ..
            } => {
                out.insert(star_var.clone());
                out.extend(direct_type.clone());
                out.extend(
                    slots
                        .iter()
                        .filter(|slot| slot.presence == SlotPresence::Required)
                        .filter_map(|slot| slot.var.clone()),
                );
            }
            // A triple pattern matches or it does not: every variable in it is
            // bound in every solution.
            PlanOp::Match { pattern, .. } => {
                add_term_var(&pattern.subject, &mut out);
                if let NamedNodePattern::Variable(variable) = &pattern.predicate {
                    out.insert(variable.as_str().to_owned());
                }
                add_term_var(&pattern.object, &mut out);
            }
            PlanOp::Path {
                subject, object, ..
            } => {
                add_term_var(subject, &mut out);
                add_term_var(object, &mut out);
            }
            // **The UNDEF case.** A column is guaranteed only when no row
            // leaves it empty. A relation with no rows emits no solutions, so
            // every column is vacuously guaranteed in all of them -- which is
            // sound, and is what lets empty-relation propagation stay an
            // optimisation rather than becoming a special case here.
            PlanOp::Values { variables, rows } => {
                for (column, variable) in variables.iter().enumerate() {
                    if rows
                        .iter()
                        .all(|row| row.get(column).is_some_and(Option::is_some))
                    {
                        out.insert(variable.as_str().to_owned());
                    }
                }
            }
            // A join's solutions are compatible merges, so each side's
            // guarantees hold and they add up.
            PlanOp::Join { left, right, .. } => {
                out.extend(self.definitely_bound_of(*left));
                out.extend(self.definitely_bound_of(*right));
            }
            // The right side is exactly what an `OPTIONAL` does not promise.
            PlanOp::LeftJoin { left, .. }
            | PlanOp::Minus { left, .. }
            | PlanOp::AntiJoin { left, .. } => out.extend(self.definitely_bound_of(*left)),
            // Only what *both* arms promise. An arm that never mentions the
            // variable leaves it unbound in that arm's solutions.
            PlanOp::Union { left, right } => {
                let right = self.definitely_bound_of(*right);
                out.extend(
                    self.definitely_bound_of(*left)
                        .into_iter()
                        .filter(|name| right.contains(name)),
                );
            }
            // Select, do not bind.
            PlanOp::Filter { input, .. }
            | PlanOp::Sort { input, .. }
            | PlanOp::Distinct { input, .. }
            | PlanOp::Reduced { input, .. }
            | PlanOp::Slice { input, .. }
            | PlanOp::Graph { input, .. } => out.extend(self.definitely_bound_of(*input)),
            // **A `BIND` does not promise its own variable.** SPARQL says an
            // expression that errors leaves the variable unbound rather than
            // failing the solution, so `BIND(1/0 AS ?x)` is in scope and never
            // bound. `variables_of` adds `var` here; this deliberately does
            // not.
            PlanOp::Bind { input, .. } => out.extend(self.definitely_bound_of(*input)),
            // The executor numbers every row.
            PlanOp::Number { input, var } => {
                out.extend(self.definitely_bound_of(*input));
                out.insert(var.clone());
            }
            // A grouping key is bound in the group when it was bound in the
            // rows -- `GROUP BY ?x` over solutions where `?x` is unbound puts
            // the unbound group in the output too. Measures are left out:
            // `SUM`/`AVG`/`MIN` over values that error is unbound, and `COUNT`
            // being the exception is not worth an arm a rule would then have
            // to trust.
            PlanOp::Group { input, keys, .. } => {
                let below = self.definitely_bound_of(*input);
                out.extend(keys.iter().filter(|key| below.contains(*key)).cloned());
            }
            // A projection can only keep a guarantee, never make one: naming a
            // variable in `SELECT` does not bind it.
            PlanOp::Project { input, vars } | PlanOp::SubSelect { input, vars, .. } => {
                let below = self.definitely_bound_of(*input);
                out.extend(vars.iter().filter(|var| below.contains(*var)).cloned());
            }
            // An unnest binds its element variable exactly when an empty
            // collection drops the row, which is what `Required` means; the
            // `Optional` form answers once with the variable unbound.
            PlanOp::Unnest {
                input,
                var,
                presence,
                ..
            } => {
                out.extend(self.definitely_bound_of(*input));
                if *presence == SlotPresence::Required {
                    out.insert(var.clone());
                }
            }
            // Everything else -- `Unit`, `Service`, `Construct`, `Describe`,
            // `Ask`, and whatever is added next -- promises nothing. See the
            // note above on why this arm is empty rather than inherited.
            _ => {}
        }
        out
    }

    /// Whether `lower`'s rows reach `upper`, following inputs.
    ///
    /// A walk down from `upper` that allocates nothing: it is the primitive
    /// every scope question is built on, and the planner asks it of every
    /// node for every barrier after every rule (pepibru GitLab issue #468,
    /// where a `Vec` per step made the tunnel row's plan take minutes).
    pub fn feeds(&self, lower: NodeId, upper: NodeId) -> bool {
        if lower == upper {
            return true;
        }
        let Some(node) = self.nodes.get(upper) else {
            return false;
        };
        node.op.input_ids().any(|input| self.feeds(lower, input))
    }

    /// Every node whose rows reach `upper`, `upper` included: one walk down,
    /// visiting each node once, for the questions that would otherwise ask
    /// [`Plan::feeds`] of every node in turn. Indexed by [`NodeId`].
    pub fn reaching(&self, upper: NodeId) -> Vec<bool> {
        let mut reaches = vec![false; self.nodes.len()];
        self.mark_reaching(upper, &mut reaches);
        reaches
    }

    fn mark_reaching(&self, upper: NodeId, reaches: &mut [bool]) {
        let Some(slot) = reaches.get_mut(upper) else {
            return;
        };
        if std::mem::replace(slot, true) {
            return;
        }
        for input in self.nodes[upper].op.input_ids() {
            self.mark_reaching(input, reaches);
        }
    }

    /// Nodes of one kind, for a rule that looks for its own shape.
    pub fn find(&self, kind: &str) -> Vec<NodeId> {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| node.op.kind() == kind)
            .map(|(id, _)| id)
            .collect()
    }
}

/// Human-readable, and complete: a node or an obligation that is not in this
/// string is not in the plan.
///
/// No frontier line, deliberately. 28d's printouts draw one because its
/// worked examples happen to put every `Sql` node below every `Engine` one,
/// but the frontier is a *cut* and not a prefix: two stars, one folded and one
/// not, interleave `[S]` and `[E]` in index order and no single line separates
/// them. The per-node tag says the same thing without lying about the shape.
impl Plan {
    /// A log line with every [`NodeKey::reference`] in it replaced by the
    /// node's current position, `n{id}` -- or its key, when it is retired
    /// with no successor.
    pub fn render_node_refs(&self, text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(start) = rest.find('⟦') {
            out.push_str(&rest[..start]);
            let after = &rest[start + '⟦'.len_utf8()..];
            let Some(end) = after.find('⟧') else {
                out.push_str(&rest[start..]);
                return out;
            };
            match after[..end].parse::<usize>() {
                Ok(key) => match self.node(NodeKey(key)) {
                    Some(id) => out.push_str(&format!("n{id}")),
                    None => out.push_str(&format!("k{key}")),
                },
                Err(_) => out.push_str(&rest[start..start + '⟦'.len_utf8() + end + '⟧'.len_utf8()]),
            }
            rest = &after[end + '⟧'.len_utf8()..];
        }
        out.push_str(rest);
        out
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Plan ({} → {})", self.form.as_str(), self.form.expects())?;
        // The nodes a printed `GRAPH` is above: what explains a match that
        // reads no data graph.
        let mut under_graph = vec![false; self.nodes.len()];
        for (id, node) in self.nodes.iter().enumerate() {
            if matches!(node.op, PlanOp::Graph { .. }) {
                let mut stack = vec![id];
                while let Some(at) = stack.pop() {
                    for input in self.nodes[at].op.input_ids() {
                        if !under_graph[input] {
                            under_graph[input] = true;
                            stack.push(input);
                        }
                    }
                }
            }
        }
        for (id, node) in self.nodes.iter().enumerate() {
            let claims = if node.discharges.is_empty() {
                String::new()
            } else {
                format!(
                    "  claims {}",
                    node.discharges
                        .iter()
                        .map(|id| format!("o{id}"))
                        .collect::<Vec<_>>()
                        .join(" ")
                )
            };
            let mut describe = node.op.describe_with(InferenceContext::Plan {
                data: self.data_inference,
                under_graph: under_graph[id],
            });
            if let Some(note) = crate::sparql_constant::lowered_note(self, id) {
                describe = format!("{describe}  {note}");
            }
            writeln!(
                f,
                "  n{id:<3} {:<9} {:<44} {}{claims}",
                node.op.kind(),
                describe,
                node.executor.tag()
            )?;
        }
        if self.residual.is_empty() {
            writeln!(f, "  residual  (empty)")?;
        } else {
            writeln!(f, "  residual")?;
            for id in &self.residual {
                if let Some(obligation) = self.obligations.get(*id) {
                    writeln!(f, "      o{id}  {obligation}")?;
                }
            }
        }
        if !self.rewrites.is_empty() {
            writeln!(f, "  rewrites")?;
            for rewrite in &self.rewrites {
                writeln!(f, "      {}", self.render_node_refs(rewrite))?;
            }
        }
        writeln!(f, "\nobligations")?;
        for (id, obligation) in self.obligations.iter().enumerate() {
            writeln!(f, "  o{id}  {obligation}")?;
        }
        Ok(())
    }
}

impl PlanOp {
    /// The part of a node a reader needs beyond its kind.
    ///
    /// A method rather than a private helper of the printout because a rule --
    /// and a test asserting which nodes a rule pushed -- needs to say what a
    /// node *is* without re-deriving it from the operator. Two orderings of
    /// the same filters produce the same pushed nodes at different indices, so
    /// "the same plan" has to be stated in terms of node descriptions rather
    /// than of `n3`.
    pub fn describe(&self) -> String {
        self.describe_with(InferenceContext::Bare)
    }

    /// [`PlanOp::describe`] in the plan's own context, for renderings of a
    /// plan that carry the same tags the plan's printout does (review Opus 5):
    /// the inference the query reads its records under, and whether a printed
    /// `GRAPH` above the node explains a match that reads no data graph.
    pub(crate) fn describe_in_plan(plan: &Plan, id: NodeId) -> String {
        // The nodes a printed `GRAPH` is above: what explains a match that
        // reads no data graph. The same walk the plan's printout does.
        let mut under_graph = vec![false; plan.nodes.len()];
        for (at, node) in plan.nodes.iter().enumerate() {
            if matches!(node.op, PlanOp::Graph { .. }) {
                let mut stack = vec![at];
                while let Some(from) = stack.pop() {
                    for input in plan.nodes[from].op.input_ids() {
                        if !under_graph[input] {
                            under_graph[input] = true;
                            stack.push(input);
                        }
                    }
                }
            }
        }
        plan.nodes[id].op.describe_with(InferenceContext::Plan {
            data: plan.data_inference,
            under_graph: under_graph[id],
        })
    }

    /// [`PlanOp::describe`] with the context the plan's printout has, so a
    /// match reading no data graph and one reading the asserted graph are
    /// told apart (see [`inference_tag`]).
    fn describe_with(&self, context: InferenceContext) -> String {
        match self {
            PlanOp::Unit => "{}".to_owned(),
            PlanOp::Match { pattern, reads } => match reads_tag(*reads, context) {
                Some(label) => format!("{} [{label}]", triple_text(pattern)),
                None => triple_text(pattern),
            },
            PlanOp::Path {
                subject,
                path,
                object,
            } => format!("{subject} {path} {object}"),
            PlanOp::Values { variables, rows } => format!(
                "{} × {} row(s)",
                variables
                    .iter()
                    .map(|variable| variable.to_string())
                    .collect::<Vec<_>>()
                    .join(" "),
                rows.len()
            ),
            PlanOp::Join {
                left,
                right,
                on,
                reference,
                key,
            } => format!(
                "n{left}, n{right}  on {}{}{}",
                on.iter()
                    .map(|var| format!("?{var}"))
                    .collect::<Vec<_>>()
                    .join(" "),
                match reference {
                    Some(edge) => format!("  via ?{}.{}", edge.holder, edge.slot),
                    None => String::new(),
                },
                match key {
                    Some(key) => format!("  by {key}"),
                    None => String::new(),
                }
            ),
            PlanOp::LeftJoin {
                left,
                right,
                reference,
                key,
                condition,
                witness,
            } => {
                let edge = match (reference, key) {
                    (Some(edge), _) => format!("  via ?{}.{}", edge.holder, edge.slot),
                    (None, Some(key)) => format!("  by {key}"),
                    (None, None) => String::new(),
                };
                let witness = match witness {
                    Some(witness) => format!("  witness ?{witness}"),
                    None => String::new(),
                };
                match condition {
                    Some(condition) => {
                        format!("n{left}, n{right}{edge}{witness}  if {condition}")
                    }
                    None => format!("n{left}, n{right}{edge}{witness}"),
                }
            }
            PlanOp::AntiJoin {
                left,
                right,
                reference,
            } => {
                let edge = match reference {
                    Some(edge) => format!("  via ?{}.{}", edge.holder, edge.slot),
                    None => String::new(),
                };
                format!("n{left} without n{right}{edge}")
            }
            PlanOp::Union { left, right } | PlanOp::Minus { left, right } => {
                format!("n{left}, n{right}")
            }
            PlanOp::Filter { condition, .. } => condition.to_string(),
            PlanOp::Bind { var, expr, .. } => format!("?{var} ← {expr}"),
            PlanOp::Group {
                keys,
                measures,
                having,
                ..
            } => format!(
                "keys=[{}] measures=[{}]{}",
                keys.iter()
                    .map(|key| format!("?{key}"))
                    .collect::<Vec<_>>()
                    .join(" "),
                measures
                    .iter()
                    .map(|measure| format!("?{} ← {}", measure.var, measure.aggregate))
                    .collect::<Vec<_>>()
                    .join(", "),
                if having.is_empty() {
                    String::new()
                } else {
                    format!(
                        " having=[{}]",
                        having
                            .iter()
                            .map(|condition| condition.to_string())
                            .collect::<Vec<_>>()
                            .join(" && ")
                    )
                }
            ),
            PlanOp::Sort { terms, origin, .. } => format!(
                "{}{}",
                terms
                    .iter()
                    .map(|term| format!(
                        "{}{}",
                        term.expr,
                        if term.desc { " desc" } else { " asc" }
                    ))
                    .collect::<Vec<_>>()
                    .join(", "),
                match origin {
                    SortOrigin::Query => "",
                    SortOrigin::Ordinal => "  origin ordinal",
                }
            ),
            PlanOp::Number { var, .. } => format!("?{var}"),
            PlanOp::Distinct { .. } | PlanOp::Reduced { .. } | PlanOp::Ask { .. } => String::new(),
            PlanOp::Slice { limit, offset, .. } => match limit {
                Some(limit) => format!("limit {limit} offset {offset}"),
                None => format!("offset {offset}"),
            },
            PlanOp::Project { vars, .. } | PlanOp::Describe { vars, .. } => vars
                .iter()
                .map(|var| format!("?{var}"))
                .collect::<Vec<_>>()
                .join(" "),
            PlanOp::SubSelect { vars, domain, .. } => format!(
                "{}{}",
                vars.iter()
                    .map(|var| format!("?{var}"))
                    .collect::<Vec<_>>()
                    .join(" "),
                match domain {
                    Some(domain) => format!("  domain {domain}"),
                    None => String::new(),
                }
            ),
            PlanOp::Graph { name, .. } => name.clone(),
            PlanOp::Service { name, silent, .. } => {
                format!("{name}{}", if *silent { " silent" } else { "" })
            }
            PlanOp::Scan {
                star_var,
                class_uri,
                classes,
                slots,
                identifier_values,
                direct_type,
                direct_type_in,
                ..
            } => format!(
                "{}{}{} as ?{star_var}{}{}{}, requires [{}]",
                shorten(class_uri),
                scan_inference_tag(context)
                    .map(|label| format!(" [{label}]"))
                    .unwrap_or_default(),
                {
                    let others: Vec<String> = classes
                        .iter()
                        .filter(|class| *class != class_uri)
                        .map(|class| shorten(class))
                        .collect();
                    if others.is_empty() {
                        String::new()
                    } else {
                        format!(" (+ {})", others.join(", "))
                    }
                },
                if identifier_values.is_empty() {
                    String::new()
                } else {
                    format!(" is {}", identifier_values.join(", "))
                },
                if direct_type_in.is_empty() {
                    String::new()
                } else {
                    format!(
                        ", type in {{{}}}",
                        direct_type_in
                            .iter()
                            .map(|class| shorten(class))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                },
                match direct_type {
                    Some(var) => format!(", type→?{var}"),
                    None => String::new(),
                },
                slots
                    .iter()
                    .map(|slot| format!(
                        "{}{}{}{}",
                        slot.path.join("."),
                        match &slot.var {
                            Some(var) => format!("→?{var}"),
                            None => String::new(),
                        },
                        if slot.multivalued { "[]" } else { "" },
                        if slot.presence == SlotPresence::Optional {
                            "?"
                        } else {
                            ""
                        }
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            PlanOp::Unnest {
                star_var,
                slot_path,
                var,
                ..
            } => format!("?{star_var}.{} → ?{var}", slot_path.join(".")),
            PlanOp::Construct { template, .. } => format!("{} triple(s)", template.len()),
        }
    }
}

/// A triple pattern as a plan reads it: `?s a asset360:Signal`, with the
/// prefixes a reader of a plan already has in their head.
fn triple_text(pattern: &TriplePattern) -> String {
    let predicate = match &pattern.predicate {
        NamedNodePattern::NamedNode(node) if node.as_str() == crate::sparql_scoper::RDF_TYPE => {
            "a".to_owned()
        }
        NamedNodePattern::NamedNode(node) => shorten(node.as_str()),
        NamedNodePattern::Variable(variable) => variable.to_string(),
    };
    format!(
        "{} {predicate} {}",
        term_text(&pattern.subject),
        term_text(&pattern.object)
    )
}

fn term_text(term: &TermPattern) -> String {
    match term {
        TermPattern::NamedNode(node) => shorten(node.as_str()),
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------
// The naive builder
// ---------------------------------------------------------------------------

/// Why a naive plan could not be built.
#[derive(Debug)]
pub enum RefineError {
    /// The query could not be parsed, or enumerating its obligations refused
    /// it. `UNION`, `MINUS` and property paths arrive here: see the note on
    /// [`naive_plan`].
    Scope(ScopeError),
    /// The plan came out violating an invariant, which means the builder and
    /// [`crate::sparql_plan::obligations_of`] disagree about the query.
    Defect(PlanDefect),
}

impl fmt::Display for RefineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scope(error) => write!(f, "{error}"),
            Self::Defect(defect) => write!(f, "naive plan is not sound: {defect}"),
        }
    }
}

impl From<ScopeError> for RefineError {
    fn from(error: ScopeError) -> Self {
        Self::Scope(error)
    }
}

/// The query, faithfully, with every node engine-executed and nothing folded.
///
/// The obligations are [`crate::sparql_plan::obligations_of`]'s, unchanged, so
/// a naive plan and an [`crate::sparql_plan::ExecutionPlan`] for the same
/// query account for the same question. Every one of them is claimed by the
/// node that came from the same piece of algebra, and the residual is empty --
/// which is another way of saying this plan is already correct: it is what the
/// endpoint does when nothing is pushed.
///
/// One consequence of reusing that enumeration, and it is its property rather
/// than this builder's: `UNION`, `MINUS`, property paths, and `LATERAL` are
/// refused, because `tag_triples_by_depth` refuses them. [`PlanOp::Union`],
/// [`PlanOp::Minus`] and [`PlanOp::Path`] exist so that lifting the refusal is
/// a change to obligation enumeration and not a change to the plan shape, but
/// no query reaches them through this function yet. `LATERAL` differs from
/// the other three: there is no `PlanOp::Lateral` placeholder, because it is
/// refused permanently rather than pending support.
///
/// The plan is checked before it is returned, in every build rather than
/// behind a debug assertion. The builder's one assumption is that the
/// obligation list is ordered the way it walks the algebra; checking turns a
/// broken assumption into an error instead of a plan that answers a different
/// question.
///
/// Each triple is matched under the type inference of the graph it reads, under
/// `dataset`:
///
/// * outside any `GRAPH`: the dataset's default inference, or -- when the query
///   writes a `FROM` -- the inference of the union of the graphs it names, and
///   none when that union is no data (a schema graph, an unknown IRI);
/// * inside `GRAPH <data graph>`: that graph's inference, and the `GRAPH` node is
///   not in the plan -- it said which graph the patterns read, which each
///   `Match` now says itself;
/// * inside any other `GRAPH` (the schema graph, a variable, a graph the
///   endpoint does not serve): no inference, under a [`PlanOp::Graph`] that
///   stays, so no data rule folds what is not the data graph.
///
/// The caller's dataset decides all of it.
pub(crate) fn naive_plan(query: &Query, dataset: &DatasetSpec) -> Result<Plan, RefineError> {
    let graphs = QueryGraphs::new(dataset, query).map_err(ScopeError::from)?;
    let default_reads = graphs.default_reads();

    let data_inference = graphs.inference();
    let obligations = crate::sparql_plan::obligations_of(query)?;
    let form = QueryForm::of(query);
    let pattern = match query {
        Query::Select { pattern, .. }
        | Query::Construct { pattern, .. }
        | Query::Describe { pattern, .. }
        | Query::Ask { pattern, .. } => pattern,
    };

    // Where the modifier obligations start: `obligations_of` emits every
    // triple first, in the order `tag_triples_by_depth` produced.
    let triple_count = obligations
        .iter()
        .take_while(|obligation| {
            matches!(
                obligation,
                Obligation::Type { .. } | Obligation::Triple { .. }
            )
        })
        .count();

    let mut builder = Builder {
        obligations: &obligations,
        nodes: Vec::new(),
        vars: Vec::new(),
        next_triple: 0,
        next_modifier: triple_count,
        domains_opened: 0,
        graphs,
        reads: default_reads,
        inside_graph_node: false,
    };
    let mut root = builder.pattern(pattern, true);

    // The shaping nodes sit above everything, so none of them disturbs the
    // frontier below.
    match query {
        Query::Select { .. } => {}
        Query::Construct { template, .. } => {
            root = builder.push(
                PlanOp::Construct {
                    input: root,
                    template: template.clone(),
                },
                Vec::new(),
                BTreeSet::new(),
            );
        }
        Query::Describe { .. } => {
            // The described resources are the ones the solution names, which
            // is the projection below. `DESCRIBE <iri>` names none.
            let vars = match &builder.nodes[root].op {
                PlanOp::Project { vars, .. } => vars.clone(),
                _ => Vec::new(),
            };
            root = builder.push(
                PlanOp::Describe { input: root, vars },
                Vec::new(),
                BTreeSet::new(),
            );
        }
        Query::Ask { .. } => {
            root = builder.push(PlanOp::Ask { input: root }, Vec::new(), BTreeSet::new());
        }
    }
    debug_assert_eq!(root, builder.nodes.len() - 1, "the root is the last node");

    let nodes = builder.nodes;
    let mut plan = Plan::from_nodes(form, obligations, nodes);
    plan.data_inference = data_inference;
    plan.check().map_err(RefineError::Defect)?;
    Ok(plan)
}

/// How a node's inference is told in plan text. The plan's printout knows its one
/// data inference and which nodes sit under a printed `GRAPH`; the context-free
/// [`PlanOp::describe`] does not and keeps the short spelling.
#[derive(Debug, Clone, Copy)]
enum InferenceContext {
    /// No plan around: no inference is told.
    Bare,
    /// Printed as part of a plan.
    Plan {
        /// The inference of the plan's one data graph: what its scans and its data matches
        /// read under.
        data: TypeInference,
        under_graph: bool,
    },
}

/// The tag the plan's data inference carries in plan text: its `Display`
/// spelling, so the plan and the inference's own name never drift. Asserted is
/// bare: a match that reads no data graph says so itself ([`reads_tag`]).
fn inference_tag(inference: TypeInference) -> Option<String> {
    (inference != TypeInference::ASSERTED).then(|| inference.to_string())
}

/// The tag a scan carries in plan text: the plan's data inference. A scan printed
/// outside a plan has no inference to tell.
fn scan_inference_tag(context: InferenceContext) -> Option<String> {
    match context {
        InferenceContext::Plan { data, .. } => inference_tag(data),
        InferenceContext::Bare => None,
    }
}

/// The tag a match carries in plan text: the plan's inference when it reads the
/// data graph; otherwise what it reads, unless a printed `GRAPH` above it is
/// the explanation. A match that reads no data graph and no graph a printed
/// `GRAPH` names is told apart from one reading the asserted graph.
fn reads_tag(reads: GraphReads, context: InferenceContext) -> Option<String> {
    match (reads, context) {
        (GraphReads::Data, _) => scan_inference_tag(context),
        (
            other,
            InferenceContext::Plan {
                under_graph: false, ..
            },
        ) => Some(
            match other {
                GraphReads::Schema => "schema graph",
                GraphReads::Empty => "empty graph",
                _ => "no data graph",
            }
            .to_owned(),
        ),
        _ => None,
    }
}

/// `T`: `(class, type)` for every class of `classes` and every type its
/// records carry under `inference` (canonical IRIs). `None` when a class is
/// unknown to the schema.
pub(crate) fn type_table(
    schema: &SchemaView,
    classes: &[String],
    inference: TypeInference,
) -> Option<Vec<(String, String)>> {
    let mut rows = Vec::new();
    for class in classes {
        let view = schema.get_class_by_uri(class).ok().flatten()?;
        for ty in linkml_runtime::schema_rdf::rdf_types(&view, inference).ok()? {
            rows.push((class.clone(), ty.canonical_uri().to_string()));
        }
    }
    Some(rows)
}

/// The classes a scan of `class_uri` stands for under `inference`: every class
/// whose records have `class_uri` among their `rdf:type`s (canonical IRIs,
/// sorted, deduplicated, `class_uri` included).
///
/// The one place this is computed, and [`Plan::scan_classes_agree`] recomputes
/// it through here. A class the schema does not know stands for itself.
///
/// **An error is an error.** The schema view fails when it cannot resolve a
/// class this walks through: `class_uri` itself, or a class below it whose
/// `is_a` names a class that does not exist. The answer is then
/// [`ScanClassesError`] and not a shorter list: a scan standing for fewer
/// classes than its records belong to returns fewer rows, with nothing to say
/// so. (A cycle in `is_a` and a mixin that does not resolve are no errors: the
/// traversal is cycle-safe and skips an unresolved mixin.)
pub(crate) fn scan_classes(
    schema: &SchemaView,
    class_uri: &str,
    inference: TypeInference,
) -> Result<Vec<String>, ScanClassesError> {
    let failed = |message: String| ScanClassesError {
        class_uri: class_uri.to_owned(),
        inference,
        message,
    };
    let mut classes: Vec<String> = match schema
        .get_class_by_uri(class_uri)
        .map_err(|e| failed(e.to_string()))?
    {
        Some(class) => type_family(&class, inference)
            .map_err(|e| failed(e.to_string()))?
            .iter()
            .map(|class| class.canonical_uri().to_string())
            .collect(),
        // A class the schema does not know stands for itself.
        None => Vec::new(),
    };
    classes.push(class_uri.to_owned());
    classes.sort();
    classes.dedup();
    Ok(classes)
}

/// The schema could not say which classes a scan stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) struct ScanClassesError {
    class_uri: String,
    inference: TypeInference,
    /// The schema's own error.
    message: String,
}

#[cfg(test)]
impl ScanClassesError {
    /// The class the scan was of.
    pub(crate) fn class_uri(&self) -> &str {
        &self.class_uri
    }

    /// The inference its family was asked for under.
    pub(crate) fn inference(&self) -> TypeInference {
        self.inference
    }

    /// The schema's own error.
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ScanClassesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the classes a scan of <{}> stands for ({}) cannot be derived from the schema: {}",
            self.class_uri, self.inference, self.message
        )
    }
}

impl std::error::Error for ScanClassesError {}

/// Walks the algebra once, in the same order the obligation enumeration walks
/// it, so a node can claim the obligation that came from the same place.
struct Builder<'o> {
    obligations: &'o [Obligation],
    nodes: Vec<Node>,
    /// The variables each node binds, parallel to `nodes`. Needed only to
    /// give a join the variables it joins on, so it stays here rather than on
    /// the plan.
    vars: Vec<BTreeSet<String>>,
    next_triple: usize,
    next_modifier: usize,
    /// Naming domains opened so far: each off-spine sub-`SELECT` gets the
    /// next one, in walk order. The scoper counts the same way.
    domains_opened: usize,
    /// The dataset, and the `FROM` clause the query put over it.
    graphs: QueryGraphs<'o>,
    /// What the graph the walk is in holds: what a triple matched here
    /// reads. Anything but a data graph (the schema graph, a variable, a
    /// graph the endpoint does not serve) is one no data rule may fold. The
    /// empty graph (the default graph of a query with `FROM NAMED` and no
    /// `FROM`) has no solution for a triple pattern, so one matched there is
    /// planned as the empty relation, not as a match for some rule or the
    /// engine to find out about.
    reads: GraphReads,
    /// Whether the walk is inside a `GRAPH` that stays in the plan as a node.
    inside_graph_node: bool,
}

impl Builder<'_> {
    fn push(
        &mut self,
        op: PlanOp,
        discharges: Vec<ObligationId>,
        vars: BTreeSet<String>,
    ) -> NodeId {
        self.nodes.push(Node::engine(op, discharges));
        self.vars.push(vars);
        self.nodes.len() - 1
    }

    /// The id of the obligation this triple pattern raised.
    ///
    /// Compared by content rather than trusted by position: if the
    /// enumeration order ever changes, this claims nothing and the ledger
    /// check reports the unclaimed obligation, instead of a node claiming a
    /// filter because it happened to sit at the same index.
    fn claim_triple(&mut self, pattern: &TriplePattern) -> Vec<ObligationId> {
        let id = self.next_triple;
        match self.obligations.get(id) {
            Some(obligation) if *obligation == obligation_of_triple(pattern) => {
                self.next_triple += 1;
                vec![id]
            }
            _ => Vec::new(),
        }
    }

    /// The id of the next modifier obligation, when it is the kind this node
    /// raises. Same contract as [`Self::claim_triple`]: a mismatch claims
    /// nothing and fails the ledger.
    fn claim_modifier(&mut self, expected: impl Fn(&Obligation) -> bool) -> Vec<ObligationId> {
        let id = self.next_modifier;
        match self.obligations.get(id) {
            Some(obligation) if expected(obligation) => {
                self.next_modifier += 1;
                vec![id]
            }
            _ => Vec::new(),
        }
    }

    /// Build one graph pattern and return its node.
    ///
    /// `on_spine` says whether this pattern is still on the path from the root
    /// through solution modifiers only. A `Project` there is the query's own
    /// projection; anywhere else it is a sub-`SELECT`, which is a barrier
    /// rather than a projection.
    fn pattern(&mut self, pattern: &GraphPattern, on_spine: bool) -> NodeId {
        // A modifier met off the spine is the top of a sub-query: spargebra
        // emits `Slice`/`Distinct`/`Reduced`/`Project` at a query's top and
        // nowhere else. The whole of it is built on a spine of its own --
        // its `Project` a `Project` node, its modifiers where the algebra
        // puts them -- and wrapped in one barrier, so the barrier is the
        // scope root and the direct input of whatever combines the sub-query
        // with the outside. See [`PlanOp::SubSelect`].
        if !on_spine
            && matches!(
                pattern,
                GraphPattern::Slice { .. }
                    | GraphPattern::Distinct { .. }
                    | GraphPattern::Reduced { .. }
                    | GraphPattern::Project { .. }
            )
        {
            self.domains_opened += 1;
            let domain = self.domains_opened;
            let input = self.pattern(pattern, true);
            let vars: Vec<String> = self.vars[input].iter().cloned().collect();
            let bound = self.vars[input].clone();
            return self.push(
                PlanOp::SubSelect {
                    input,
                    vars,
                    domain: Some(domain),
                },
                Vec::new(),
                bound,
            );
        }
        match pattern {
            GraphPattern::Bgp { patterns } => self.bgp(patterns),
            GraphPattern::Path {
                subject,
                path,
                object,
            } => {
                let mut vars = BTreeSet::new();
                add_term_var(subject, &mut vars);
                add_term_var(object, &mut vars);
                self.push(
                    PlanOp::Path {
                        subject: subject.clone(),
                        path: Box::new(path.clone()),
                        object: object.clone(),
                    },
                    Vec::new(),
                    vars,
                )
            }
            GraphPattern::Join { left, right } => {
                let left = self.pattern(left, false);
                let right = self.pattern(right, false);
                self.join(left, right)
            }
            GraphPattern::LeftJoin {
                left,
                right,
                expression,
            } => {
                // The lifted condition is enumerated per conjunct like any
                // other filter, and claimed here rather than on a node of its
                // own: it decides whether the optional side *matched*, which
                // is a property of the join and not a filter above it.
                let condition = expression.as_ref().map(Expr::from);
                let mut claims = Vec::new();
                let conjuncts = condition.clone().map(conjuncts_of).unwrap_or_default();
                for _ in &conjuncts {
                    claims.extend(self.claim_modifier(|obligation| {
                        matches!(obligation, Obligation::Filter { .. })
                    }));
                }
                let left = self.pattern(left, false);
                let right = self.pattern(right, false);
                let right = self.enclose(right);
                let vars: BTreeSet<String> =
                    self.vars[left].union(&self.vars[right]).cloned().collect();
                let node = self.push(
                    PlanOp::LeftJoin {
                        left,
                        right,
                        reference: None,
                        key: None,
                        condition,
                        witness: None,
                    },
                    claims,
                    vars,
                );
                // An `EXISTS` in the lifted condition reads records too, and
                // the order — left, right, then the condition — is the one
                // the obligation enumeration walks.
                match expression {
                    Some(expression) => self.read_exists_blocks(expression, node),
                    None => node,
                }
            }
            GraphPattern::Union { left, right } => {
                let left = self.pattern(left, false);
                let right = self.pattern(right, false);
                let vars: BTreeSet<String> =
                    self.vars[left].union(&self.vars[right]).cloned().collect();
                self.push(PlanOp::Union { left, right }, Vec::new(), vars)
            }
            // Refused during obligation enumeration, by
            // `tag_triples_by_depth` — the same thing that keeps the `Union`
            // arm above unreached. There is deliberately no `PlanOp::Lateral`:
            // the placeholder variants exist for constructs we mean to support
            // later, and LATERAL is not one. If this ever fires, the refusal
            // and this builder have stopped agreeing about the query, which is
            // a defect to fix rather than a plan to build.
            GraphPattern::Lateral { .. } => unreachable!(
                "LATERAL reached the plan builder; tag_triples_by_depth must refuse it first"
            ),
            GraphPattern::Minus { left, right } => {
                let left = self.pattern(left, false);
                let right = self.pattern(right, false);
                let vars = self.vars[left].clone();
                self.push(PlanOp::Minus { left, right }, Vec::new(), vars)
            }
            GraphPattern::Filter { expr, inner } => {
                // One node per top-level conjunct, chained, each claiming its
                // own obligation. That is what makes pushing one of them a
                // decision about a node: `FILTER(?name > "A" && REGEX(?name,
                // "^A"))` becomes a comparison a rule can push and a regex it
                // declines, and the claim moves with the node instead of
                // having to be split.
                // Conjuncts as spargebra wrote them, because one of them may be
                // a `NOT EXISTS` and that is a *pattern* rather than a value
                // test: the block it negates becomes nodes, so the same
                // flattening has to serve both. It is
                // `sparql_plan::flatten_conjunction`, the one the enumeration
                // counts obligations with, for the reason `conjuncts_of`
                // documents — a disagreement about how many conjuncts a filter
                // has leaves an obligation unclaimed.
                let conjuncts = crate::sparql_plan::flatten_conjunction_of(expr);
                // Claimed before descending, because that is the order the
                // enumeration pushes them: a filter's obligations come before
                // anything under it.
                let mut claims = Vec::with_capacity(conjuncts.len());
                for _ in &conjuncts {
                    claims.push(self.claim_modifier(|obligation| {
                        matches!(obligation, Obligation::Filter { .. })
                    }));
                }
                let mut input = self.pattern(inner, on_spine);
                // First conjunct nearest the input, so the plan reads in the
                // order the query wrote it.
                for (conjunct, claim) in conjuncts.into_iter().zip(claims) {
                    input = match negated_exists(conjunct) {
                        // The negation as a node: an anti-join over the block,
                        // which a rule can push into the statement. The block
                        // is built first, so its triples are claimed in the
                        // order the enumeration walked them.
                        Some(block) => {
                            let right = self.pattern(block, false);
                            // An anti-join binds nothing new: `NOT EXISTS`
                            // tests the left row and drops it or keeps it.
                            let vars = self.vars[input].clone();
                            self.push(
                                PlanOp::AntiJoin {
                                    left: input,
                                    right,
                                    reference: None,
                                },
                                claim,
                                vars,
                            )
                        }
                        None => {
                            let input = self.read_exists_blocks(conjunct, input);
                            let vars = self.vars[input].clone();
                            self.push(
                                PlanOp::Filter {
                                    input,
                                    condition: Expr::from(conjunct),
                                },
                                claim,
                                vars,
                            )
                        }
                    };
                }
                input
            }
            GraphPattern::Extend {
                inner,
                variable,
                expression,
            } => {
                let input = self.pattern(inner, on_spine);
                let input = self.read_exists_blocks(expression, input);
                let mut vars = self.vars[input].clone();
                vars.insert(variable.as_str().to_owned());
                self.push(
                    PlanOp::Bind {
                        input,
                        var: variable.as_str().to_owned(),
                        expr: Expr::from(expression),
                    },
                    Vec::new(),
                    vars,
                )
            }
            GraphPattern::Group {
                inner,
                variables,
                aggregates,
            } => {
                // The enumeration emits the grouping only when there are
                // keys -- a bare aggregate groups nothing -- then one
                // obligation per aggregate, in order.
                let mut claims = Vec::new();
                if !variables.is_empty() {
                    claims.extend(self.claim_modifier(|obligation| {
                        matches!(obligation, Obligation::Group { .. })
                    }));
                }
                for _ in aggregates {
                    claims.extend(self.claim_modifier(|obligation| {
                        matches!(obligation, Obligation::Aggregate { .. })
                    }));
                }
                let input = self.pattern(inner, on_spine);
                let keys: Vec<String> = variables
                    .iter()
                    .map(|variable| variable.as_str().to_owned())
                    .collect();
                let measures: Vec<Measure> = aggregates
                    .iter()
                    .map(|(variable, aggregate)| Measure {
                        var: variable.as_str().to_owned(),
                        aggregate: aggregate.clone(),
                    })
                    .collect();
                // A grouping collapses rows: only its keys and measures
                // survive it, which is what makes it the boundary the engine
                // cannot finish a query past.
                let mut vars: BTreeSet<String> = keys.iter().cloned().collect();
                vars.extend(measures.iter().map(|measure| measure.var.clone()));
                self.push(
                    PlanOp::Group {
                        input,
                        keys,
                        measures,
                        having: Vec::new(),
                    },
                    claims,
                    vars,
                )
            }
            GraphPattern::OrderBy { inner, expression } => {
                let claims = self
                    .claim_modifier(|obligation| matches!(obligation, Obligation::Order { .. }));
                let input = self.pattern(inner, on_spine);
                let vars = self.vars[input].clone();
                let terms = expression
                    .iter()
                    .map(|term| match term {
                        OrderExpression::Asc(expr) => SortTerm {
                            expr: Expr::from(expr),
                            desc: false,
                        },
                        OrderExpression::Desc(expr) => SortTerm {
                            expr: Expr::from(expr),
                            desc: true,
                        },
                    })
                    .collect();
                self.push(
                    PlanOp::Sort {
                        input,
                        terms,
                        origin: SortOrigin::Query,
                    },
                    claims,
                    vars,
                )
            }
            GraphPattern::Distinct { inner } => {
                let claims =
                    self.claim_modifier(|obligation| matches!(obligation, Obligation::Distinct));
                let input = self.pattern(inner, on_spine);
                let vars = self.vars[input].clone();
                self.push(PlanOp::Distinct { input }, claims, vars)
            }
            GraphPattern::Reduced { inner } => {
                let input = self.pattern(inner, on_spine);
                let vars = self.vars[input].clone();
                self.push(PlanOp::Reduced { input }, Vec::new(), vars)
            }
            GraphPattern::Slice {
                inner,
                start,
                length,
            } => {
                let claims = self
                    .claim_modifier(|obligation| matches!(obligation, Obligation::Slice { .. }));
                let input = self.pattern(inner, on_spine);
                let vars = self.vars[input].clone();
                self.push(
                    PlanOp::Slice {
                        input,
                        limit: *length,
                        offset: *start,
                    },
                    claims,
                    vars,
                )
            }
            GraphPattern::Project { inner, variables } => {
                // Past a projection nothing below is the query's own: a
                // second one is a sub-query, and the check at the top of
                // this function wraps it whole. So this arm only ever builds
                // the projection of the spine it is on.
                let input = self.pattern(inner, false);
                let vars: Vec<String> = variables
                    .iter()
                    .map(|variable| variable.as_str().to_owned())
                    .collect();
                let bound: BTreeSet<String> = vars.iter().cloned().collect();
                self.push(PlanOp::Project { input, vars }, Vec::new(), bound)
            }
            GraphPattern::Graph { name, inner } => {
                let reads = match name {
                    NamedNodePattern::NamedNode(graph) => self.graphs.graph_reads(graph.as_str()),
                    // May bind a data graph or the schema graph; which one is
                    // the engine's to say.
                    NamedNodePattern::Variable(_) => GraphReads::Other,
                };
                // A data graph inside a `GRAPH` that stays is the engine's: an
                // inner `GRAPH` switches graph, whatever encloses it, but a
                // `Match` under a kept `Graph` node is read by the rules as
                // that graph's.
                let reads = match reads {
                    GraphReads::Data if self.inside_graph_node => GraphReads::Other,
                    other => other,
                };
                // A data graph holds the records every `Match` reads, so the
                // `GRAPH` says nothing the matches do not. No node for it,
                // hence none of the rules that treat a `Graph` as opaque has
                // anything to decline.
                let dissolves = matches!(reads, GraphReads::Data);
                // A named graph is never the empty default graph.
                let outer = std::mem::replace(&mut self.reads, reads);
                let outer_inside = self.inside_graph_node;
                self.inside_graph_node |= !dissolves;
                let input = self.pattern(inner, on_spine);
                self.reads = outer;
                self.inside_graph_node = outer_inside;
                if dissolves {
                    return input;
                }
                let vars = self.vars[input].clone();
                self.push(
                    PlanOp::Graph {
                        input,
                        name: name.to_string(),
                    },
                    Vec::new(),
                    vars,
                )
            }
            GraphPattern::Service {
                name,
                inner,
                silent,
            } => {
                let input = self.pattern(inner, on_spine);
                let vars = self.vars[input].clone();
                self.push(
                    PlanOp::Service {
                        input,
                        name: name.to_string(),
                        silent: *silent,
                    },
                    Vec::new(),
                    vars,
                )
            }
            GraphPattern::Values {
                variables,
                bindings,
            } => {
                let vars: BTreeSet<String> = variables
                    .iter()
                    .map(|variable| variable.as_str().to_owned())
                    .collect();
                let claims = self
                    .claim_modifier(|obligation| matches!(obligation, Obligation::Values { .. }));
                self.push(
                    PlanOp::Values {
                        variables: variables.clone(),
                        rows: bindings.clone(),
                    },
                    claims,
                    vars,
                )
            }
        }
    }

    /// One match per triple pattern, joined left-deep.
    /// Build every `EXISTS` block a condition holds, as a left-join side.
    ///
    /// The condition itself stays where it is — an opaque expression the
    /// engine evaluates — and this is only about the records it reads: they
    /// have to be in the fetch, or the engine evaluates `NOT EXISTS` against
    /// a class with nothing in it and reports every row as lacking. A *left*
    /// join because the block is not a constraint on the rows the query
    /// selects: `NOT EXISTS` keeps exactly the rows it does not match.
    ///
    /// The blocks come from [`crate::sparql_scoper::exists_patterns_of`], the
    /// same walk in the same order the obligation enumeration used, so each
    /// triple inside is claimed by the `Match` node built from it.
    fn read_exists_blocks(&mut self, expr: &Expression, input: NodeId) -> NodeId {
        let mut blocks = Vec::new();
        crate::sparql_scoper::exists_patterns_of(expr, &mut blocks);
        let mut current = input;
        for block in blocks {
            let right = self.pattern(block, false);
            let right = self.enclose(right);
            let vars: BTreeSet<String> = self.vars[current]
                .union(&self.vars[right])
                .cloned()
                .collect();
            current = self.push(
                PlanOp::LeftJoin {
                    left: current,
                    right,
                    reference: None,
                    key: None,
                    condition: None,
                    witness: None,
                },
                Vec::new(),
                vars,
            );
        }
        current
    }

    /// Wrap a left join's right side in its barrier: the identity projection
    /// of everything the body binds (op 1). A sub-query is its own barrier
    /// already and is not wrapped twice.
    fn enclose(&mut self, body: NodeId) -> NodeId {
        if matches!(self.nodes[body].op, PlanOp::SubSelect { .. }) {
            return body;
        }
        let vars: Vec<String> = self.vars[body].iter().cloned().collect();
        let bound = self.vars[body].clone();
        self.push(
            PlanOp::SubSelect {
                input: body,
                vars,
                domain: None,
            },
            Vec::new(),
            bound,
        )
    }

    fn bgp(&mut self, patterns: &[TriplePattern]) -> NodeId {
        let mut current: Option<NodeId> = None;
        for pattern in patterns {
            let claims = self.claim_triple(pattern);
            let mut vars = BTreeSet::new();
            add_term_var(&pattern.subject, &mut vars);
            if let NamedNodePattern::Variable(variable) = &pattern.predicate {
                vars.insert(variable.as_str().to_owned());
            }
            add_term_var(&pattern.object, &mut vars);
            let op = if self.reads == GraphReads::Empty {
                PlanOp::Values {
                    variables: vars
                        .iter()
                        .map(|name| spargebra::term::Variable::new_unchecked(name.as_str()))
                        .collect(),
                    rows: Vec::new(),
                }
            } else {
                PlanOp::Match {
                    pattern: Box::new(pattern.clone()),
                    reads: self.reads,
                }
            };
            let node = self.push(op, claims, vars);
            current = Some(match current {
                Some(left) => self.join(left, node),
                None => node,
            });
        }
        // An empty group graph pattern matches the single empty solution, and
        // a join needs that identity to build on.
        current.unwrap_or_else(|| self.push(PlanOp::Unit, Vec::new(), BTreeSet::new()))
    }

    fn join(&mut self, left: NodeId, right: NodeId) -> NodeId {
        let on: Vec<String> = self.vars[left]
            .intersection(&self.vars[right])
            .cloned()
            .collect();
        let vars: BTreeSet<String> = self.vars[left].union(&self.vars[right]).cloned().collect();
        self.push(
            PlanOp::Join {
                left,
                right,
                on,
                reference: None,
                key: None,
            },
            Vec::new(),
            vars,
        )
    }
}

/// The block a conjunct negates, when the conjunct is exactly `NOT EXISTS`.
///
/// Exactly: `!EXISTS { ... }` and nothing else. `!(EXISTS { ... } && ?x > 3)`
/// is a negated conjunction whose rows are not the anti-join's, and
/// `EXISTS { ... }` on its own is the positive form, which does not push (see
/// [`PlanOp::AntiJoin`]). Both keep the opaque-filter path, which is correct
/// and slower.
fn negated_exists(expr: &Expression) -> Option<&GraphPattern> {
    match expr {
        Expression::Not(inner) => match inner.as_ref() {
            Expression::Exists(block) => Some(block),
            _ => None,
        },
        _ => None,
    }
}

/// The top-level conjuncts of a condition, in the order the query wrote them.
///
/// [`Expr::from`] already flattens a nest of `And`s into one node, so this is
/// the one place that decides how many obligations a `FILTER` raises here --
/// and it has to agree with `obligations_of`, which flattens the spargebra
/// expression the same way. A disagreement leaves an obligation unclaimed and
/// fails the ledger rather than passing quietly.
fn conjuncts_of(condition: Expr) -> Vec<Expr> {
    match condition {
        Expr::And(parts) => parts,
        other => vec![other],
    }
}

fn add_term_var(term: &TermPattern, out: &mut BTreeSet<String>) {
    if let TermPattern::Variable(variable) = term {
        out.insert(variable.as_str().to_owned());
    }
}

/// The variable a triple pattern's subject binds, when it is one.
pub fn subject_variable(pattern: &TriplePattern) -> Option<&str> {
    match &pattern.subject {
        TermPattern::Variable(variable) => Some(variable.as_str()),
        _ => None,
    }
}

/// The IRI a triple pattern's subject names, when the query named a record
/// rather than a variable.
///
/// `<uri> a asset360:Signal ; asset360:name ?nm` is the canonical way to ask
/// about one asset, and it is the spelling the form configurations should be
/// moving *to* -- so a planner that reads it as "every Signal, narrowed later"
/// is a planner nobody should migrate onto.
pub fn subject_iri(pattern: &TriplePattern) -> Option<&str> {
    match &pattern.subject {
        TermPattern::NamedNode(node) => Some(node.as_str()),
        _ => None,
    }
}

/// The variable a triple pattern's object binds, when it is one.
pub fn object_variable(pattern: &TriplePattern) -> Option<&str> {
    match &pattern.object {
        TermPattern::Variable(variable) => Some(variable.as_str()),
        _ => None,
    }
}

/// The IRI a triple pattern's predicate names, when it is constant.
pub fn predicate_iri(pattern: &TriplePattern) -> Option<&str> {
    match &pattern.predicate {
        NamedNodePattern::NamedNode(node) => Some(node.as_str()),
        NamedNodePattern::Variable(_) => None,
    }
}

/// The class IRI a triple pattern scopes its subject to, when it is an
/// `rdf:type` against a constant.
pub fn type_class_iri(pattern: &TriplePattern) -> Option<&str> {
    if predicate_iri(pattern)? != crate::sparql_scoper::RDF_TYPE {
        return None;
    }
    match &pattern.object {
        TermPattern::NamedNode(node) => Some(node.as_str()),
        _ => None,
    }
}

/// Whether a triple pattern's predicate is `rdf:type`, whatever its object.
pub fn is_type_pattern(pattern: &TriplePattern) -> bool {
    predicate_iri(pattern) == Some(crate::sparql_scoper::RDF_TYPE)
}

/// Which nodes are connected to which by plain joins only.
///
/// A rule that folds matches together has to know they are joined
/// *mandatorily*: two matches in different arms of a `UNION`, or one on the
/// preserved side of a `LEFT JOIN` and one inside it, are not the same row
/// set, and folding them into one scan with an existence check would drop rows
/// the query keeps.
pub fn inner_join_groups(plan: &Plan) -> Vec<usize> {
    let mut group: Vec<usize> = (0..plan.nodes.len()).collect();
    fn root_of(group: &mut [usize], mut id: usize) -> usize {
        while group[id] != id {
            let parent = group[id];
            group[id] = group[parent];
            id = group[id];
        }
        id
    }
    let unite = |group: &mut [usize], left: usize, right: usize| {
        let (left, right) = (root_of(group, left), root_of(group, right));
        if left != right {
            group[right] = left;
        }
    };
    for (id, node) in plan.nodes.iter().enumerate() {
        // Everything but a plain join is a boundary on purpose: only a join
        // makes two node sets one mandatory row set -- and a boundary
        // restriction (op 3a), which is a row test on the same row set and
        // the type the fold reads when it reaches the matches.
        match &node.op {
            PlanOp::Join { left, right, .. } => {
                unite(&mut group, id, *left);
                unite(&mut group, id, *right);
            }
            PlanOp::Filter { input, .. } if plan.is_restriction_filter(id) => {
                unite(&mut group, id, *input)
            }
            _ => {}
        }
    }
    (0..plan.nodes.len())
        .map(|id| root_of(&mut group, id))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use spargebra::term::{Literal, NamedNode};

    const PREFIX: &str = "PREFIX asset360: <https://data.infrabel.be/asset360/> ";

    fn plan_of(query: &str) -> Plan {
        naive_plan(
            &crate::sparql_scoper::parse_query(&format!("{PREFIX}{query}"), None).unwrap(),
            crate::sparql_dataset::default_dataset(),
        )
        .expect("should build a naive plan")
    }

    /// The shapes a naive plan has to hold, and the ledger balancing on every
    /// one of them. The invariant is only worth stating if it is checked on
    /// plans the builder produced rather than on hand-built ones.
    #[test]
    fn every_naive_plan_balances_its_ledger() {
        for query in [
            "SELECT ?s WHERE { ?s a asset360:Signal }",
            "SELECT * WHERE { }",
            "SELECT (COUNT(*) AS ?n) WHERE { ?s a asset360:Signal }",
            "SELECT ?kind (COUNT(*) AS ?n) WHERE { ?s a asset360:Signal ; \
             asset360:kind ?kind } GROUP BY ?kind ORDER BY DESC(?n) LIMIT 10 OFFSET 5",
            "SELECT DISTINCT ?nm WHERE { ?s a asset360:Signal ; asset360:name ?nm . \
             FILTER(REGEX(?nm, \"^A\")) FILTER(?nm > \"A\") }",
            "SELECT ?s ?nm WHERE { ?s a asset360:Signal . \
             OPTIONAL { ?s asset360:name ?nm } }",
            "SELECT ?s ?nm WHERE { ?s a asset360:Signal . \
             OPTIONAL { ?s asset360:name ?nm . FILTER(?nm > \"A\" && ?nm < \"B\") } }",
            "SELECT ?s ?len WHERE { ?s a asset360:Signal ; asset360:length ?len . \
             FILTER(?len >= 10 && ?len < 100) }",
            "SELECT ?s ?doubled WHERE { ?s a asset360:Signal ; asset360:length ?len . \
             BIND(?len * 2 AS ?doubled) }",
            "SELECT ?tn WHERE { ?s a asset360:Signal ; asset360:locatedOnTrack ?t . \
             ?t a asset360:Track ; asset360:hasName ?tn }",
            "SELECT ?s WHERE { ?s a asset360:Signal . FILTER EXISTS { \
             ?s asset360:name ?nm } }",
            "SELECT ?s WHERE { { SELECT ?s WHERE { ?s a asset360:Signal } LIMIT 3 } }",
            "SELECT ?s WHERE { VALUES ?s { \"a\" \"b\" } }",
            "ASK WHERE { ?s a asset360:Signal }",
            "CONSTRUCT { ?s asset360:name ?nm } WHERE { ?s a asset360:Signal ; \
             asset360:name ?nm }",
            "DESCRIBE ?s WHERE { ?s a asset360:Signal }",
        ] {
            let plan = plan_of(query);
            plan.check()
                .unwrap_or_else(|defect| panic!("{defect} for {query}\n{plan}"));
            assert!(
                plan.residual.is_empty(),
                "a naive plan answers the whole question: {query}\n{plan}"
            );
            assert!(
                plan.nodes
                    .iter()
                    .all(|node| node.executor == Executor::Engine),
                "nothing is pushed in a naive plan: {query}\n{plan}"
            );
        }
    }

    /// There is no scan in a naive plan: a scan is already a pushdown
    /// decision, so each triple pattern is a match and the joins between them
    /// are nodes too.
    #[test]
    fn the_naive_plan_is_matches_and_joins() {
        let plan = plan_of(
            "SELECT ?kind (COUNT(*) AS ?n) WHERE { \
             ?s a asset360:TunnelComplex ; asset360:hasName ?nm ; \
             asset360:trafficKinds ?kind . FILTER(?nm > \"A\") \
             FILTER(REGEX(?nm, \"^A\")) } GROUP BY ?kind ORDER BY DESC(?n) LIMIT 10",
        );
        assert!(plan.find("scan").is_empty(), "{plan}");
        assert_eq!(plan.find("match").len(), 3, "{plan}");
        assert_eq!(plan.find("join").len(), 2, "{plan}");
        // Two filter nodes for two `FILTER`s, even though spargebra conjoins
        // them into a single `Filter { And(..) }` before anyone sees them.
        // The split is per top-level conjunct precisely so that
        // `FILTER(a) FILTER(b)` and `FILTER(a && b)` account identically --
        // they are the same query -- and so that pushing the comparison while
        // leaving the regex above is a decision about a node rather than a
        // claim that has to be split in two.
        assert_eq!(plan.find("filter").len(), 2, "{plan}");
        let filters: Vec<String> = plan
            .nodes
            .iter()
            .filter_map(|node| match &node.op {
                PlanOp::Filter { condition, .. } => Some(condition.to_string()),
                _ => None,
            })
            .collect();
        assert!(filters[0].contains('>'), "{filters:?}");
        assert!(filters[1].contains("REGEX"), "{filters:?}");
        assert!(
            plan.nodes
                .iter()
                .filter(|node| node.op.kind() == "filter")
                .all(|node| node.discharges.len() == 1),
            "each conjunct claims its own obligation:\n{plan}"
        );
        assert_eq!(plan.find("group").len(), 1, "{plan}");
        assert_eq!(plan.find("sort").len(), 1, "{plan}");
        assert_eq!(plan.find("slice").len(), 1, "{plan}");
        assert_eq!(plan.find("project").len(), 1, "{plan}");

        // Every obligation of the query is claimed by the node that came from
        // the same piece of algebra, which is what makes the naive plan an
        // answer rather than a sketch.
        for (id, obligation) in plan.obligations.iter().enumerate() {
            let claimant = plan
                .nodes
                .iter()
                .find(|node| node.discharges.contains(&id))
                .unwrap_or_else(|| panic!("o{id} ({obligation}) unclaimed\n{plan}"));
            let expected = match obligation {
                Obligation::Type { .. } | Obligation::Triple { .. } => "match",
                Obligation::Filter { .. } => "filter",
                Obligation::Group { .. } | Obligation::Aggregate { .. } => "group",
                Obligation::Order { .. } => "sort",
                Obligation::Slice { .. } => "slice",
                Obligation::Distinct => "distinct",
                Obligation::Values { .. } => "values",
                // Never in a naive plan: raised by a rule.
                Obligation::Boundary(_) => "filter",
            };
            assert_eq!(claimant.op.kind(), expected, "o{id} ({obligation})\n{plan}");
        }
        println!("{plan}");
    }

    /// The two constraints that used to have no obligation at all, claimed by
    /// the nodes that hold them. An `OPTIONAL`'s lifted condition belongs to
    /// the join (it decides whether the optional side matched), and a `VALUES`
    /// block belongs to the inline table itself -- not to a filter above it,
    /// which is what modelling it as one would have implied.
    #[test]
    fn the_optional_condition_and_the_values_block_are_claimed() {
        let plan = plan_of(
            "SELECT ?s ?nm WHERE { ?s a asset360:Signal . \
             OPTIONAL { ?s asset360:name ?nm . FILTER(?nm > \"A\" && ?nm < \"B\") } }",
        );
        let leftjoin = plan.find("leftjoin");
        assert_eq!(leftjoin.len(), 1, "{plan}");
        assert_eq!(
            plan.nodes[leftjoin[0]].discharges.len(),
            2,
            "one claim per conjunct of the lifted condition:\n{plan}"
        );
        assert!(
            plan.find("filter").is_empty(),
            "the lifted condition is the join's, not a filter above it:\n{plan}"
        );
        plan.check().unwrap();

        let plan = plan_of("SELECT ?s WHERE { VALUES ?s { \"a\" \"b\" } }");
        let values = plan.find("values");
        assert_eq!(values.len(), 1, "{plan}");
        assert!(
            matches!(
                plan.obligations[plan.nodes[values[0]].discharges[0]],
                Obligation::Values { rows: 2, .. }
            ),
            "{plan}"
        );
        println!("{plan}");
    }

    /// The query forms are representable, and the fourth invariant is what
    /// keeps them honest as more are added.
    #[test]
    fn the_query_forms_root_in_their_own_output_kind() {
        for (query, form, kind) in [
            (
                "SELECT ?s WHERE { ?s a asset360:Signal }",
                QueryForm::Select,
                OutputKind::Solutions,
            ),
            (
                "ASK WHERE { ?s a asset360:Signal }",
                QueryForm::Ask,
                OutputKind::Boolean,
            ),
            (
                "CONSTRUCT { ?s asset360:name ?nm } WHERE { ?s a asset360:Signal ; \
                 asset360:name ?nm }",
                QueryForm::Construct,
                OutputKind::Triples,
            ),
            (
                "DESCRIBE ?s WHERE { ?s a asset360:Signal }",
                QueryForm::Describe,
                OutputKind::Triples,
            ),
        ] {
            let plan = plan_of(query);
            assert_eq!(plan.form, form, "{plan}");
            assert_eq!(plan.root().unwrap().output, kind, "{plan}");
            plan.root_matches_form().unwrap();
        }
    }

    /// **The boundary wraps the sub-query** (design, test 9): a sub-select
    /// is built on a spine of its own and enclosed *whole* in one barrier,
    /// so the barrier is the scope root and the direct input of whatever
    /// combines the sub-query with the outside, with every modifier beneath
    /// it in the algebra's order. Pinned as golden printouts, one per
    /// modifier shape, so the claim is a test rather than a sentence.
    #[test]
    fn the_barrier_wraps_the_complete_sub_query() {
        let printed = |query: &str| -> Vec<String> {
            let plan = plan_of(query);
            plan.check()
                .unwrap_or_else(|defect| panic!("{defect}\n{plan}"));
            plan.nodes
                .iter()
                .map(|node| format!("{} {}", node.op.kind(), node.op.describe()))
                .collect()
        };
        // A typed top-N: the barrier over the slice over the projection over
        // the sort.
        assert_eq!(
            printed(
                "SELECT ?s ?n WHERE { ?s asset360:name ?n . \
                 { SELECT ?s WHERE { ?s a asset360:Signal } ORDER BY ?s LIMIT 3 } }"
            ),
            vec![
                "match ?s asset360:name ?n",
                "match ?s a asset360:Signal",
                "sort ?s asc",
                "project ?s",
                "slice limit 3 offset 0",
                "subselect ?s  domain 1",
                "join n0, n5  on ?s",
                "project ?s ?n",
            ]
        );
        // A grouped sub-query with `HAVING`: the filter sits between the
        // grouping and the projection, as spargebra puts it, and the barrier
        // is above them all. The measure carries spargebra's internal name
        // until the grouping rule renames it, so the kinds are what is
        // pinned.
        let kinds: Vec<String> = printed(
            "SELECT ?s ?n WHERE { { SELECT ?s (COUNT(*) AS ?n) WHERE { ?s a asset360:Signal ; \
             asset360:trafficKinds ?k } GROUP BY ?s HAVING (COUNT(*) > 1) } }",
        )
        .iter()
        .map(|line| line.split(' ').next().unwrap().to_owned())
        .collect();
        assert_eq!(
            kinds,
            vec![
                "match",
                "match",
                "join",
                "group",
                "filter",
                "bind",
                "project",
                "subselect",
                "project"
            ]
        );
        // `DISTINCT` and `OFFSET`, each beneath the barrier and above the
        // projection.
        assert_eq!(
            printed("SELECT ?s WHERE { { SELECT DISTINCT ?s WHERE { ?s a asset360:Signal } } }"),
            vec![
                "match ?s a asset360:Signal",
                "project ?s",
                "distinct ",
                "subselect ?s  domain 1",
                "project ?s",
            ]
        );
        assert_eq!(
            printed("SELECT ?s WHERE { { SELECT ?s WHERE { ?s a asset360:Signal } OFFSET 2 } }"),
            vec![
                "match ?s a asset360:Signal",
                "project ?s",
                "slice offset 2",
                "subselect ?s  domain 1",
                "project ?s",
            ]
        );
        // And for each, the barrier's one consumer is the node that combines
        // it with the outside.
        for query in [
            "SELECT ?s ?n WHERE { ?s asset360:name ?n . \
             { SELECT ?s WHERE { ?s a asset360:Signal } ORDER BY ?s LIMIT 3 } }",
            "SELECT ?s WHERE { { SELECT DISTINCT ?s WHERE { ?s a asset360:Signal } } }",
        ] {
            let plan = plan_of(query);
            let barrier = plan.find("subselect")[0];
            let consumers: Vec<NodeId> = plan
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, node)| node.op.inputs().contains(&barrier))
                .map(|(id, _)| id)
                .collect();
            assert_eq!(consumers.len(), 1, "{plan}");
            assert!(
                matches!(
                    plan.nodes[consumers[0]].op,
                    PlanOp::Join { .. } | PlanOp::Project { .. }
                ),
                "{plan}"
            );
        }
        // An `OPTIONAL` body is enclosed too (op 1, applied by the builder),
        // opening no naming domain: its `?s` is the outer `?s`.
        assert_eq!(
            printed(
                "SELECT ?s ?nm WHERE { ?s a asset360:Signal . OPTIONAL { ?s asset360:name ?nm } }"
            ),
            vec![
                "match ?s a asset360:Signal",
                "match ?s asset360:name ?nm",
                "subselect ?nm ?s",
                "leftjoin n0, n2",
                "project ?s ?nm",
            ]
        );
    }

    /// A `UNION` plans: obligation enumeration accepts it, both arms claim
    /// their own triples, and the node joins them.
    #[test]
    fn a_union_plans_with_both_arms_claiming_their_own_triples() {
        let plan =
            plan_of("SELECT ?s WHERE { { ?s a asset360:Signal } UNION { ?s a asset360:Track } }");
        assert_eq!(plan.find("union").len(), 1, "{plan}");
        assert_eq!(plan.find("match").len(), 2, "{plan}");
        plan.check().expect("the ledger balances");
    }

    /// `MINUS` and property paths have nodes, and no query reaches them:
    /// obligation enumeration refuses those constructs, so a naive plan for
    /// one would have nothing to claim. Pinned as a test because the
    /// difference between "representable" and "reachable" is exactly what a
    /// reader of the node list would otherwise get wrong. `UNION` was on this
    /// list until it was lifted -- see the test above.
    #[test]
    fn the_constructs_obligations_refuse_do_not_plan_yet() {
        for query in [
            "SELECT ?s WHERE { ?s a asset360:Signal MINUS { ?s asset360:name ?nm } }",
            "SELECT ?nm WHERE { ?s asset360:locatedOnTrack+/asset360:hasName ?nm }",
        ] {
            let error = naive_plan(
                &crate::sparql_scoper::parse_query(&format!("{PREFIX}{query}"), None).unwrap(),
                crate::sparql_dataset::default_dataset(),
            )
            .expect_err("obligation enumeration refuses this");
            assert!(
                matches!(error, RefineError::Scope(_)),
                "refused for the enumeration's reason, not a defect: {error} for {query}"
            );
        }
    }

    /// Each invariant fails on a plan that violates it, and passes on the one
    /// it was derived from. Deliberately hand-built: a check nothing can fail
    /// is not a check.
    #[test]
    fn each_invariant_catches_its_own_violation() {
        let sound = plan_of("SELECT ?s WHERE { ?s a asset360:Signal }");
        sound.check().unwrap();

        // 1. The ledger: a node stops claiming what it discharged.
        let mut unbalanced = sound.clone();
        unbalanced.nodes[0].discharges.clear();
        assert_eq!(
            unbalanced.check(),
            Err(PlanDefect::Ledger(LedgerError {
                missing: vec![0],
                duplicated: Vec::new(),
            })),
        );
        // ...and the same obligation claimed twice, which is how a filter gets
        // applied in two places and its rows counted once too often.
        let mut doubled = sound.clone();
        doubled.nodes[1].discharges.push(0);
        assert_eq!(
            doubled.check(),
            Err(PlanDefect::Ledger(LedgerError {
                missing: Vec::new(),
                duplicated: vec![0],
            })),
        );

        // 2. Well-formedness: an input that does not precede its node, which
        // is what inserting a node without renumbering leaves behind.
        let mut ill_formed = sound.clone();
        if let PlanOp::Project { input, .. } = &mut ill_formed.nodes[1].op {
            *input = 1;
        }
        assert_eq!(
            ill_formed.check(),
            Err(PlanDefect::IllFormed { node: 1, input: 1 })
        );

        // ...and a node whose declared output kind is not its operator's.
        let mut mislabelled = sound.clone();
        mislabelled.nodes[1].output = OutputKind::Triples;
        assert_eq!(
            mislabelled.check(),
            Err(PlanDefect::MislabelledOutput { node: 1 })
        );

        // 3. The frontier is a cut: SQL cannot consume engine output.
        let mut breached = sound.clone();
        breached.nodes[1].executor = Executor::Sql;
        assert_eq!(
            breached.check(),
            Err(PlanDefect::FrontierBreach { sql: 1, engine: 0 })
        );
        // The other direction is legal, and has to be: an engine node reading
        // an SQL one is the whole point of a frontier.
        let mut pushed = sound.clone();
        pushed.nodes[0].executor = Executor::Sql;
        pushed.check().unwrap();

        // 4. The root's output kind is the query form's.
        let mut wrong_form = sound.clone();
        wrong_form.form = QueryForm::Ask;
        assert_eq!(
            wrong_form.check(),
            Err(PlanDefect::WrongOutput {
                form: QueryForm::Ask,
                root: OutputKind::Solutions,
            })
        );
        let empty = Plan::from_nodes(QueryForm::Select, Vec::new(), Vec::new());
        assert_eq!(empty.check(), Err(PlanDefect::Empty));

        // 5. A scan that folded a multivalued slot without its unnest. The
        // ledger, well-formedness and the frontier all hold here -- this is
        // the plan 28d says nothing catches.
        let mut lost_fanout = sound.clone();
        lost_fanout.nodes[0] = Node::sql(
            PlanOp::Scan {
                star_var: "s".to_owned(),
                class_uri: "https://data.infrabel.be/asset360/Signal".to_owned(),
                classes: vec!["https://data.infrabel.be/asset360/Signal".to_owned()],
                direct_type: None,
                direct_type_in: Vec::new(),
                identifier_values: Vec::new(),
                slots: vec![ScanSlot {
                    path: vec!["trafficKinds".to_owned()],
                    var: Some("kind".to_owned()),
                    multivalued: true,
                    presence: SlotPresence::Required,
                }],
            },
            vec![0],
        );
        lost_fanout.ledger_balances().unwrap();
        lost_fanout.well_formed().unwrap();
        lost_fanout.frontier_is_a_cut().unwrap();
        lost_fanout.root_matches_form().unwrap();
        assert_eq!(
            lost_fanout.check(),
            Err(PlanDefect::LostFanout {
                scan: 0,
                slot: "trafficKinds".to_owned(),
            })
        );
    }

    /// A scan cannot be built without the unnests its multivalued slots
    /// demand, because the same list decides both.
    #[test]
    fn a_scan_comes_with_its_fanout() {
        let slots = vec![
            ScanSlot {
                path: vec!["hasName".to_owned()],
                var: Some("nm".to_owned()),
                multivalued: false,
                presence: SlotPresence::Required,
            },
            ScanSlot {
                path: vec!["trafficKinds".to_owned()],
                var: Some("kind".to_owned()),
                multivalued: true,
                presence: SlotPresence::Required,
            },
        ];
        let nodes = scan_with_fanout(
            "s",
            "https://data.infrabel.be/asset360/TunnelComplex",
            vec!["https://data.infrabel.be/asset360/TunnelComplex".to_owned()],
            slots,
            Vec::new(),
            0,
            vec![0],
        );
        let kinds: Vec<&str> = nodes.iter().map(|node| node.op.kind()).collect();
        assert_eq!(kinds, vec!["scan", "unnest"]);
        assert!(
            nodes.iter().all(|node| node.executor == Executor::Sql),
            "a folded subtree runs in SQL"
        );
    }

    /// The dataset decides which graph each pattern reads: `FROM`, a `GRAPH`
    /// naming a data graph (which dissolves -- each `Match` says its graph),
    /// and the schema graph (which stays, reading no inference). A query reads
    /// **one** data inference: a read of two is refused, by the one function both
    /// routes use.
    #[test]
    fn the_dataset_decides_each_patterns_inference() {
        const A: &str = "urn:graph:asserted";
        const I: &str = "urn:graph:inferred";
        const S: &str = "urn:graph:schema";
        let sv = crate::sparql_scoper::tests::test_schema_view_plus(
            "  ShuntSignal:\n    class_uri: asset360:ShuntSignal\n    is_a: Signal\n",
        );
        let dataset = crate::sparql_dataset::dataset_with(
            TypeInference::ASSERTED,
            &[
                (A, TypeInference::ASSERTED),
                (I, TypeInference::IS_A),
                ("urn:graph:mixins", TypeInference::IS_A_AND_MIXINS),
            ],
            &[(S, TypeInference::IS_A)],
        );
        let try_plan = |query: &str| {
            let parsed =
                crate::sparql_scoper::parse_query(&format!("{PREFIX}{query}"), Some(&sv)).unwrap();
            naive_plan(&parsed, &dataset)
        };
        let plan = |query: &str| try_plan(query).unwrap();
        let refused = |query: &str| {
            let message = try_plan(query).expect_err(query).to_string();
            assert!(
                message.starts_with(
                    "cross_data_graph: a query can read one data graph; \
                                     rewrite it per graph"
                ),
                "{query}: {message}"
            );
            message
        };
        // `(has a Graph node above it, inference)` per match, in node order.
        let matches = |plan: &Plan| -> Vec<(String, Option<TypeInference>)> {
            plan.nodes
                .iter()
                .filter_map(|node| match &node.op {
                    PlanOp::Match { pattern, reads } => Some((
                        triple_text(pattern),
                        reads.is_data().then_some(plan.data_inference),
                    )),
                    _ => None,
                })
                .collect()
        };
        let inferences = |plan: &Plan| -> Vec<Option<TypeInference>> {
            matches(plan)
                .into_iter()
                .map(|(_, inference)| inference)
                .collect()
        };
        let graph_nodes = |plan: &Plan| {
            plan.nodes
                .iter()
                .filter(|node| matches!(node.op, PlanOp::Graph { .. }))
                .count()
        };

        // No `FROM`: the dataset's default inference. `FROM <A>` / `FROM <I>`:
        // that graph's.
        let body = "{ ?s a asset360:Signal ; asset360:name ?n }";
        assert_eq!(
            inferences(&plan(&format!("SELECT ?s WHERE {body}"))),
            vec![Some(TypeInference::ASSERTED); 2]
        );
        assert_eq!(
            inferences(&plan(&format!("SELECT ?s FROM <{A}> WHERE {body}"))),
            vec![Some(TypeInference::ASSERTED); 2]
        );
        assert_eq!(
            inferences(&plan(&format!("SELECT ?s FROM <{I}> WHERE {body}"))),
            vec![Some(TypeInference::IS_A); 2]
        );
        // The same graph twice is one graph.
        assert_eq!(
            inferences(&plan(&format!(
                "SELECT ?s FROM <{I}> FROM <{I}> WHERE {body}"
            ))),
            vec![Some(TypeInference::IS_A); 2]
        );
        // A `FROM` that is no data -- a schema graph, an unknown IRI -- reads
        // no inference, and the engine answers.
        for graph in [S, "urn:unknown"] {
            assert_eq!(
                inferences(&plan(&format!("SELECT ?s FROM <{graph}> WHERE {body}"))),
                vec![None; 2],
                "{graph}"
            );
        }

        // `GRAPH <data graph>` dissolves; the matches carry its inference.
        let in_inferred = plan(&format!("SELECT ?s WHERE {{ GRAPH <{I}> {body} }}"));
        assert_eq!(inferences(&in_inferred), vec![Some(TypeInference::IS_A); 2]);
        assert_eq!(graph_nodes(&in_inferred), 0, "{in_inferred}");
        // A plan that reads the inference of another graph than the dataset's
        // default says so in its text.
        assert!(in_inferred.to_string().contains("[is_a]"), "{in_inferred}");
        // A `FROM` alone leaves no named graph (it parses as an empty
        // `FROM NAMED` list, SPARQL 1.1 13.2): `GRAPH <I>` reads nothing the
        // plan can name, and is the engine's to say so.
        let from_and_graph = plan(&format!(
            "SELECT ?s FROM <{A}> WHERE {{ GRAPH <{I}> {body} }}"
        ));
        assert_eq!(inferences(&from_and_graph), vec![None; 2]);
        assert_eq!(graph_nodes(&from_and_graph), 1);
        // The schema graph stays, and reads no inference.
        let kept = plan(&format!("SELECT ?s WHERE {{ GRAPH <{S}> {body} }}"));
        assert_eq!(inferences(&kept), vec![None; 2]);
        assert_eq!(graph_nodes(&kept), 1, "{kept}");
        // A data graph beside the schema graph is one data inference.
        let beside = plan(&format!(
            "SELECT ?s WHERE {{ GRAPH <{I}> {{ ?s a asset360:Signal }} \
             GRAPH <{S}> {{ ?c a asset360:Signal }} }}"
        ));
        assert_eq!(inferences(&beside), vec![Some(TypeInference::IS_A), None]);
        // A data graph inside the schema graph is read as the data graph (an
        // inner `GRAPH` switches graph), but never by the rules: it stays under
        // both `Graph` nodes, so no rule takes it for a read of the datamodel
        // (a schema-only region) or folds it into a scan.
        let nested = plan(&format!(
            "SELECT ?s WHERE {{ GRAPH <{S}> {{ GRAPH <{I}> {body} }} }}"
        ));
        assert_eq!(inferences(&nested), vec![None; 2]);
        assert_eq!(graph_nodes(&nested), 2, "{nested}");
        // Under `FROM NAMED` a graph outside the set matches nothing: kept as
        // a `GRAPH` for the engine to say so.
        let outside = plan(&format!(
            "SELECT ?s FROM NAMED <{S}> WHERE {{ GRAPH <{I}> {body} }}"
        ));
        assert_eq!(inferences(&outside), vec![None; 2]);
        assert_eq!(graph_nodes(&outside), 1);

        // `FROM NAMED` and no `FROM`: the default graph is the empty graph
        // (SPARQL 1.1 13.2). A pattern outside any `GRAPH` is the empty
        // relation -- no match left for anything to find out about.
        let empty_default = plan(&format!("SELECT ?s FROM NAMED <{S}> WHERE {body}"));
        assert!(matches(&empty_default).is_empty(), "{empty_default}");
        let empty_rows = empty_default
            .nodes
            .iter()
            .filter(|node| matches!(&node.op, PlanOp::Values { rows, .. } if rows.is_empty()))
            .count();
        assert_eq!(empty_rows, 2, "{empty_default}");

        // **The refusals**: every read of a second data inference, or of a graph
        // that can be one.
        // Data graphs of different inferences in one `FROM`.
        let message = refused(&format!("SELECT ?s FROM <{A}> FROM <{I}> WHERE {body}"));
        assert!(message.contains(A) && message.contains(I), "{message}");
        // Two `GRAPH` blocks over data graphs of different inferences.
        refused(&format!(
            "SELECT ?s WHERE {{ GRAPH <{A}> {{ ?s a asset360:Signal }} \
             GRAPH <{I}> {{ ?s a asset360:ShuntSignal }} }}"
        ));
        // A `GRAPH` over a data graph whose inference differs from the default
        // graph's, which the query also reads.
        let message = refused(&format!(
            "SELECT ?s ?n WHERE {{ ?s a asset360:Signal GRAPH <{I}> {{ ?s asset360:name ?n }} }}"
        ));
        assert!(
            message.contains("the default graph") && message.contains(I),
            "{message}"
        );
        // `GRAPH ?g` while the dataset serves data graphs.
        let message = refused(&format!("SELECT ?s WHERE {{ GRAPH ?g {body} }}"));
        assert!(message.contains("GRAPH ?g"), "{message}");
        // `FROM NAMED` of two data graphs, which `GRAPH ?g` ranges over.
        refused(&format!(
            "SELECT ?s FROM NAMED <{A}> FROM NAMED <{I}> WHERE {{ GRAPH ?g {body} }}"
        ));
        // A data graph in `FROM NAMED` is read only through a `GRAPH`: that one
        // is the query's data graph, and a listed graph nothing reads is none.
        let named = plan(&format!(
            "SELECT ?s FROM NAMED <{I}> WHERE {{ GRAPH <{I}> {body} }}"
        ));
        assert_eq!(inferences(&named), vec![Some(TypeInference::IS_A); 2]);
        let listed = plan(&format!(
            "SELECT ?s FROM <{A}> FROM NAMED <{I}> WHERE {body}"
        ));
        assert_eq!(inferences(&listed), vec![Some(TypeInference::ASSERTED); 2]);
        // The default graph beside a named data graph is refused even when
        // that graph has the default inference (asserted): a query uses the
        // default graph or names its data graph, never both.
        let message = refused(&format!(
            "SELECT ?s ?n WHERE {{ ?s a asset360:Signal GRAPH <{A}> {{ ?s asset360:name ?n }} }}"
        ));
        assert!(
            message.contains("the default graph") && message.contains(A),
            "{message}"
        );
    }

    /// Review F9: the text tells a match that reads no data graph from one
    /// that reads the asserted graph. Asserted is bare only when it is the
    /// plan's own default; under another default it is said (`[asserted]`),
    /// and a match outside a printed `GRAPH` that reads no inference says so.
    #[test]
    fn the_plan_text_tells_no_data_graph_from_the_asserted_one() {
        const A: &str = "urn:graph:asserted";
        const S: &str = "urn:graph:schema";
        let sv = crate::sparql_scoper::tests::test_schema_view();
        let text = |default: TypeInference, query: &str| {
            let dataset = crate::sparql_dataset::dataset_with(
                default,
                &[(A, TypeInference::ASSERTED)],
                &[(S, TypeInference::IS_A)],
            );
            let parsed =
                crate::sparql_scoper::parse_query(&format!("{PREFIX}{query}"), Some(&sv)).unwrap();
            naive_plan(&parsed, &dataset).unwrap().to_string()
        };
        let body = "?s asset360:name ?n";
        // The default inference, asserted: as it always printed.
        let plain = text(
            TypeInference::ASSERTED,
            &format!("SELECT ?s WHERE {{ {body} }}"),
        );
        assert!(
            !plain.contains("[asserted]") && !plain.contains("[no data"),
            "{plain}"
        );
        // A query reads one data graph, and the plan's inference is its: asserted
        // under `A` is bare whatever the dataset's default inference is.
        let in_a = text(
            TypeInference::IS_A,
            &format!("SELECT ?s WHERE {{ GRAPH <{A}> {{ {body} }} }}"),
        );
        assert!(!in_a.contains("[asserted]"), "{in_a}");
        // No data graph, outside any printed GRAPH: said, and not the same
        // text as the asserted match.
        let nowhere = text(
            TypeInference::ASSERTED,
            &format!("SELECT ?s FROM <urn:unknown> WHERE {{ {body} }}"),
        );
        assert!(nowhere.contains("[no data graph]"), "{nowhere}");
        // Under a printed GRAPH the graph is the explanation: no tag.
        let under_graph = text(
            TypeInference::ASSERTED,
            &format!("SELECT ?s WHERE {{ GRAPH <{S}> {{ {body} }} }}"),
        );
        assert!(
            under_graph.contains("graph ") && !under_graph.contains("[no data"),
            "{under_graph}"
        );
    }

    /// A class whose family the schema cannot derive is an error, not a scan
    /// that quietly stands for fewer classes (and so returns fewer rows).
    #[test]
    fn a_family_the_schema_cannot_derive_is_an_error_not_a_shorter_scan() {
        let sv = crate::sparql_scoper::tests::test_schema_view_plus(
            "  Broken:\n    class_uri: asset360:Broken\n    is_a: nosuchprefix:Thing\n",
        );
        let signal = "https://data.infrabel.be/asset360/Signal";
        // Under `asserted` a family is the class alone: nothing to derive.
        assert_eq!(
            scan_classes(&sv, signal, TypeInference::ASSERTED).unwrap(),
            vec![signal.to_owned()]
        );
        // Under `is_a` the family is read off every class, `Broken` included.
        let error = scan_classes(&sv, signal, TypeInference::IS_A)
            .expect_err("the schema cannot say what the family is");
        assert_eq!(error.class_uri(), signal);
        assert_eq!(error.inference(), TypeInference::IS_A);
        assert!(!error.message().is_empty());

        // The planner surfaces it to the caller instead of planning a scan
        // that reads only `Signal`.
        let dataset = crate::sparql_dataset::dataset_with(TypeInference::IS_A, &[], &[]);
        let query =
            format!("{PREFIX}SELECT ?s WHERE {{ ?s a asset360:Signal ; asset360:name ?n }}");
        let planned = crate::sparql_plan::plan_of(&query, &sv, &dataset)
            .expect_err("a planning error, not a plan");
        assert!(
            matches!(planned, crate::sparql_scoper::ScopeError::SchemaError(_)),
            "{planned}"
        );
    }

    /// A match says what graph it reads, not only whether it is a data graph:
    /// the data graph (under its inference), the schema graph, and a graph the
    /// endpoint does not serve or one only a variable names are four answers,
    /// and the plan text keeps them apart.
    #[test]
    fn a_match_says_which_kind_of_graph_it_reads() {
        const A: &str = "urn:graph:asserted";
        const S: &str = "urn:graph:schema";
        let sv = crate::sparql_scoper::tests::test_schema_view();
        let dataset = crate::sparql_dataset::dataset_with(
            TypeInference::ASSERTED,
            &[(A, TypeInference::IS_A)],
            &[(S, TypeInference::IS_A)],
        );
        let body = "?s asset360:name ?n";
        let reads_of = |query: &str| -> (Vec<GraphReads>, String) {
            let parsed =
                crate::sparql_scoper::parse_query(&format!("{PREFIX}{query}"), Some(&sv)).unwrap();
            let plan = naive_plan(&parsed, &dataset).unwrap();
            let reads = plan
                .nodes
                .iter()
                .filter_map(|node| match &node.op {
                    PlanOp::Match { reads, .. } => Some(*reads),
                    _ => None,
                })
                .collect();
            (reads, plan.to_string())
        };

        let (reads, _) = reads_of(&format!("SELECT ?s WHERE {{ GRAPH <{A}> {{ {body} }} }}"));
        assert_eq!(reads, vec![GraphReads::Data]);
        let (reads, _) = reads_of(&format!("SELECT ?s WHERE {{ GRAPH <{S}> {{ {body} }} }}"));
        assert_eq!(reads, vec![GraphReads::Schema]);
        let (reads, _) = reads_of(&format!(
            "SELECT ?s WHERE {{ GRAPH <urn:unknown> {{ {body} }} }}"
        ));
        assert_eq!(reads, vec![GraphReads::Other]);
        // `GRAPH ?g` reads whatever graph it binds: only the engine can say
        // which. (Over a dataset that serves a data graph it is refused: it
        // could read several; with exactly one it is that one.)
        let schema_only = crate::sparql_dataset::schema_dataset(S);
        let parsed = crate::sparql_scoper::parse_query(
            &format!("{PREFIX}SELECT ?s WHERE {{ GRAPH ?g {{ {body} }} }}"),
            Some(&sv),
        )
        .unwrap();
        let variable = naive_plan(&parsed, &schema_only).unwrap();
        assert!(
            variable.nodes.iter().any(|node| matches!(
                &node.op,
                PlanOp::Match {
                    reads: GraphReads::Other,
                    ..
                }
            )),
            "{variable}"
        );
        assert!(naive_plan(&parsed, &dataset).is_ok(), "one data graph");
        let two = crate::sparql_dataset::dataset_with(
            TypeInference::ASSERTED,
            &[
                (A, TypeInference::IS_A),
                ("urn:graph:other", TypeInference::ASSERTED),
            ],
            &[(S, TypeInference::IS_A)],
        );
        assert!(naive_plan(&parsed, &two).is_err());
        // Outside any `GRAPH`, a `FROM` that names the schema graph reads it,
        // and the printout says so rather than "no data graph".
        let (reads, text) = reads_of(&format!("SELECT ?s FROM <{S}> WHERE {{ {body} }}"));
        assert_eq!(reads, vec![GraphReads::Schema]);
        assert!(text.contains("[schema graph]"), "{text}");
        let (reads, text) = reads_of(&format!("SELECT ?s FROM <urn:unknown> WHERE {{ {body} }}"));
        assert_eq!(reads, vec![GraphReads::Other]);
        assert!(text.contains("[no data graph]"), "{text}");
        // Only the data graph answers the one-line question the rules ask.
        assert!(GraphReads::Data.is_data());
        for other in [GraphReads::Schema, GraphReads::Other, GraphReads::Empty] {
            assert!(!other.is_data());
        }
    }

    /// An inference is on every matched triple and every scan: a triple outside
    /// `GRAPH` carries the dataset's, one inside carries none; a scan under
    /// `is_a` lists the subclasses it reads, in the plan text and in
    /// `classes`; and an asserted plan prints as it always did.
    #[test]
    fn a_inference_reaches_every_match_and_scan() {
        // A subclass of `Signal`, so an inference other than `asserted` has a
        // family to list: under `is_a` a scan of `Signal` also reads these.
        let sv = crate::sparql_scoper::tests::test_schema_view_plus(
            "  ShuntSignal:\n    class_uri: asset360:ShuntSignal\n    is_a: Signal\n",
        );
        let signal = "https://data.infrabel.be/asset360/Signal".to_owned();
        let shunt = "https://data.infrabel.be/asset360/ShuntSignal".to_owned();
        let query = format!(
            "{PREFIX}SELECT ?s ?g WHERE {{ ?s a asset360:Signal ; asset360:name ?nm . \
             GRAPH <https://example.org/g> {{ ?g a asset360:Signal }} }}"
        );
        let parsed = crate::sparql_scoper::parse_query(&query, Some(&sv)).unwrap();
        let inferences = |plan: &Plan| -> Vec<(String, Option<TypeInference>)> {
            plan.nodes
                .iter()
                .filter_map(|node| match &node.op {
                    PlanOp::Match { pattern, reads } => Some((
                        triple_text(pattern),
                        reads.is_data().then_some(plan.data_inference),
                    )),
                    _ => None,
                })
                .collect()
        };

        let asserted = naive_plan(
            &parsed,
            &crate::sparql_dataset::dataset_with(TypeInference::ASSERTED, &[], &[]),
        )
        .unwrap();
        let in_graph = |inferences: &[(String, Option<TypeInference>)]| {
            inferences
                .iter()
                .map(|(text, inference)| (text.contains("?g"), *inference))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            in_graph(&inferences(&asserted)),
            vec![
                (false, Some(TypeInference::ASSERTED)),
                (false, Some(TypeInference::ASSERTED)),
                (true, None),
            ]
        );
        // Asserted plan text carries no inference label, on a match or a scan.
        assert!(!asserted.to_string().contains("[is_a"), "{asserted}");

        let is_a = naive_plan(
            &parsed,
            &crate::sparql_dataset::dataset_with(TypeInference::IS_A, &[], &[]),
        )
        .unwrap();
        assert_eq!(
            in_graph(&inferences(&is_a)),
            vec![
                (false, Some(TypeInference::IS_A)),
                (false, Some(TypeInference::IS_A)),
                (true, None),
            ]
        );
        assert!(is_a.to_string().contains("[is_a]"), "{is_a}");

        // Folded under `is_a`: the scan of `Signal` reads `ShuntSignal` too.
        // The match under `GRAPH` is nobody's to fold and stays a match.
        for (plan, expected) in [
            (&asserted, vec![signal.clone()]),
            (&is_a, vec![shunt.clone(), signal.clone()]),
        ] {
            let rules =
                crate::sparql_rules::tier_one_rules(&sv, crate::sparql_dataset::default_dataset());
            let borrowed: Vec<&dyn crate::sparql_rules::Rule> =
                rules.iter().map(|rule| rule.as_ref()).collect();
            let mut plan = plan.clone();
            crate::sparql_rules::refine(&mut plan, &borrowed).expect("every invariant holds");
            plan.check_with(&sv).unwrap();
            let scans: Vec<&Vec<String>> = plan
                .nodes
                .iter()
                .filter_map(|node| match &node.op {
                    PlanOp::Scan { classes, .. } => Some(classes),
                    _ => None,
                })
                .collect();
            assert_eq!(scans, vec![&expected], "{plan}");
            assert_eq!(
                plan.to_string().contains("(+ asset360:ShuntSignal)"),
                expected.len() > 1,
                "{plan}"
            );
            assert!(
                plan.nodes.iter().any(
                    |node| matches!(&node.op, PlanOp::Match { reads, .. } if !reads.is_data())
                ),
                "{plan}"
            );
        }

        // The invariant: a scan that lists the wrong family is refused.
        let mut refined = is_a.clone();
        let rules =
            crate::sparql_rules::tier_one_rules(&sv, crate::sparql_dataset::default_dataset());
        let borrowed: Vec<&dyn crate::sparql_rules::Rule> =
            rules.iter().map(|rule| rule.as_ref()).collect();
        crate::sparql_rules::refine(&mut refined, &borrowed).unwrap();
        let scan = refined
            .nodes
            .iter()
            .position(|node| matches!(node.op, PlanOp::Scan { .. }))
            .unwrap();
        if let PlanOp::Scan { classes, .. } = &mut refined.nodes[scan].op {
            classes.retain(|class| *class != shunt);
        }
        assert_eq!(
            refined.scan_classes_agree(&sv),
            Err(PlanDefect::MisrecordedScanClasses { scan })
        );
    }

    /// The classes the stars of these tests were scanned as.
    fn tunnel_star() -> HashMap<String, String> {
        HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/TunnelComplex".to_owned(),
        )])
    }

    /// The rendering half is partial in two directions, and both are the
    /// point: by construct, and by whether a rule has yet resolved the
    /// variable to a column.
    #[test]
    fn the_sql_shape_declines_what_sql_cannot_express() {
        let slot = Expr::Slot {
            star_var: "s".to_owned(),
            slot_path: vec!["hasName".to_owned()],
            reading: SlotReading::Column,
            presence: SlotPresence::Required,
        };
        let value = Expr::Literal(Literal::new_simple_literal("A").into());

        let pushable = Expr::Compare {
            op: CompareOp::Gt,
            left: Box::new(slot.clone()),
            right: Box::new(value.clone()),
        };
        assert_eq!(
            pushable.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["hasName".to_owned()],
                condition: FilterCondition::Cmp {
                    op: crate::sparql_scoper::CmpOp::Gt,
                    value: "A".to_owned(),
                },
                reading: SlotReading::Column,
            }])
        );

        // A conjunction of pushable comparisons is the conditions of both.
        let conjunction = Expr::And(vec![pushable.clone(), pushable.clone()]);
        assert_eq!(
            conjunction
                .sql_shape_unchecked(
                    &crate::sparql_scoper::tests::test_schema_view(),
                    &tunnel_star()
                )
                .map(|c| c.len()),
            Some(2)
        );

        // A variable is not a column: until a rule has rewritten it into a
        // slot, nothing about this filter can be rendered.
        let unresolved = Expr::Compare {
            op: CompareOp::Gt,
            left: Box::new(Expr::Var("nm".to_owned())),
            right: Box::new(value.clone()),
        };
        assert_eq!(
            unresolved.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            None
        );

        // `!=` maps to `Ne`, which renders as its own condition -- the extra
        // `IS NOT NULL` `Ne` needs (SPARQL's inequality is false for an
        // unbound variable where SQL's `<>` on NULL is unknown) is the
        // renderer's obligation, not this shape check's; see
        // `CompareOp::as_condition`.
        let inequality = Expr::Compare {
            op: CompareOp::Ne,
            left: Box::new(slot.clone()),
            right: Box::new(value.clone()),
        };
        assert_eq!(
            inequality.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["hasName".to_owned()],
                condition: FilterCondition::Ne("A".to_owned()),
                reading: SlotReading::Column,
            }])
        );

        // REGEX is held whole and declines -- unlike `!=`, nothing renders
        // it as a condition.
        let regex = Expr::Function {
            name: "REGEX".to_owned(),
            args: vec![slot.clone(), value.clone()],
        };
        assert_eq!(
            regex.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            None
        );

        // And a whole conjunction declines when one conjunct does: pushing
        // the half that renders moves who claims the obligation, which is a
        // rule's decision and not a rendering detail.
        let half = Expr::And(vec![pushable, regex.clone()]);
        assert_eq!(
            half.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            None
        );

        // Arithmetic and a disjunction are also held whole and decline.
        assert_eq!(
            Expr::Or(vec![regex.clone()]).sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            None
        );
        assert_eq!(
            Expr::Function {
                name: "+".to_owned(),
                args: vec![slot, value]
            }
            .sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            None
        );

        // Membership does render: SQL has `IN`, and it is the condition the
        // renderer already speaks.
        let members = Expr::In {
            value: Box::new(Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["hasName".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            candidates: vec![
                Expr::Literal(Literal::new_simple_literal("A").into()),
                Expr::Literal(Literal::new_simple_literal("B").into()),
            ],
        };
        assert_eq!(
            members.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            ),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["hasName".to_owned()],
                condition: FilterCondition::In(vec!["A".to_owned(), "B".to_owned()]),
                reading: SlotReading::Column,
            }])
        );
        // ...and the public entry agrees, because these constants are the
        // terms a string column's values render as.
        let schema = crate::sparql_scoper::tests::test_schema_view();
        assert!(members.to_sql(&schema, &tunnel_star()).is_some());
    }

    /// The class scanned as `s` in these tests carries a slot the registry
    /// claims a broken-out geometry column for: `PostalCode.hasGeometry ->
    /// Geometry.asWKT`. Same fixture the scoper's own
    /// `sf_intersects_lifts_on_a_geometry_slot` uses.
    fn postal_code_star() -> HashMap<String, String> {
        HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/PostalCode".to_owned(),
        )])
    }

    fn geometry_slot() -> Expr {
        Expr::Slot {
            star_var: "s".to_owned(),
            slot_path: vec!["hasGeometry".to_owned(), "asWKT".to_owned()],
            reading: SlotReading::Column,
            presence: SlotPresence::Required,
        }
    }

    fn sf_intersects(literal: Literal) -> Expr {
        Expr::Function {
            name: "<http://www.opengis.net/def/function/geosparql/sfIntersects>".to_owned(),
            args: vec![geometry_slot(), Expr::Literal(literal.into())],
        }
    }

    fn wkt_literal_datatype() -> NamedNode {
        NamedNode::new_unchecked(crate::sparql_scoper::WKT_LITERAL_IRI)
    }

    fn geojson_literal_datatype() -> NamedNode {
        NamedNode::new_unchecked("http://www.opengis.net/ont/geosparql#geoJSONLiteral")
    }

    /// `geof:sfIntersects` on a slot the registry claims lifts, through the
    /// statement route (`to_sql`), not just `sql_shape_unchecked` --
    /// Finding F1 from earlier tasks: the two are independent, and a
    /// pushdown that only reaches the fetch-side lift never reaches a
    /// statement.
    #[test]
    fn sf_intersects_lifts_through_to_sql() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let box_wkt = "POLYGON((4 50, 5 50, 5 51, 4 51, 4 50))";
        let expr = sf_intersects(Literal::new_typed_literal(box_wkt, wkt_literal_datatype()));
        assert_eq!(
            expr.to_sql(&schema, &postal_code_star()),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["hasGeometry".to_owned(), "asWKT".to_owned()],
                condition: FilterCondition::Intersects {
                    wkt: box_wkt.to_owned()
                },
                reading: SlotReading::Column,
            }])
        );
        // A CRS84 prefix is accepted and stripped -- the SQL side takes a
        // bare WKT, same as the scoper's fetch-side lift.
        let prefixed = format!("<http://www.opengis.net/def/crs/OGC/1.3/CRS84> {box_wkt}");
        let expr = sf_intersects(Literal::new_typed_literal(prefixed, wkt_literal_datatype()));
        assert_eq!(
            expr.to_sql(&schema, &postal_code_star()),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["hasGeometry".to_owned(), "asWKT".to_owned()],
                condition: FilterCondition::Intersects {
                    wkt: box_wkt.to_owned()
                },
                reading: SlotReading::Column,
            }])
        );
    }

    /// The three refusals, through `to_sql`: a plain string, a
    /// `geoJSONLiteral`, and a non-CRS84 prefix all decline -- each because
    /// lifting it would have the statement answer rows the engine leg
    /// answers none for (see `FilterCondition::Intersects`'s doc comment).
    #[test]
    fn sf_intersects_declines_through_to_sql() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let box_wkt = "POLYGON((4 50, 5 50, 5 51, 4 51, 4 50))";

        let plain_string = sf_intersects(Literal::new_simple_literal(box_wkt));
        assert_eq!(plain_string.to_sql(&schema, &postal_code_star()), None);

        let geojson = sf_intersects(Literal::new_typed_literal(
            r#"{"type":"Point","coordinates":[1,2]}"#,
            geojson_literal_datatype(),
        ));
        assert_eq!(geojson.to_sql(&schema, &postal_code_star()), None);

        let other_crs = sf_intersects(Literal::new_typed_literal(
            format!("<http://www.opengis.net/def/crs/EPSG/0/31370> {box_wkt}"),
            wkt_literal_datatype(),
        ));
        assert_eq!(other_crs.to_sql(&schema, &postal_code_star()), None);
    }

    /// The registry gate, isolated from the literal gates the test above
    /// isolates: the same function, over the *same valid* `wktLiteral`
    /// constant, does not lift when the slot is an ordinary string the
    /// registry claims no column for (`TunnelComplex.hasName`).
    ///
    /// This is also the gate-bypass evidence for `constants_are_the_columns_terms`'s
    /// own `is_sf_intersects` arm: `sql_shape_unchecked` alone (no schema, no
    /// registry) *would* build a condition here -- it only checks the
    /// literal, not whether the slot has a column at all -- so `to_sql`
    /// disagreeing with it pins that the registry gate is actually being
    /// asked, not skipped.
    #[test]
    fn sf_intersects_on_a_slot_the_registry_does_not_claim_does_not_lift_via_to_sql() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let expr = Expr::Function {
            name: "<http://www.opengis.net/def/function/geosparql/sfIntersects>".to_owned(),
            args: vec![
                Expr::Slot {
                    star_var: "s".to_owned(),
                    slot_path: vec!["hasName".to_owned()],
                    reading: SlotReading::Column,
                    presence: SlotPresence::Required,
                },
                Expr::Literal(
                    Literal::new_typed_literal("POINT(1 2)", wkt_literal_datatype()).into(),
                ),
            ],
        };
        assert_eq!(expr.to_sql(&schema, &tunnel_star()), None);
        // The refusal is the *registry's*, not the literal check's: the same
        // call on a star resolved to a class whose slot the registry does
        // claim lifts, so what changed is the column and nothing else. There
        // is one place this can be decided now -- the shape itself -- which
        // is why there is no second, gate-bypassing call here any more.
    }

    // -----------------------------------------------------------------------
    // `to_sql_tree`: the within-star disjunction
    // -----------------------------------------------------------------------

    fn signal_star() -> HashMap<String, String> {
        HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )])
    }

    /// An equality on one slot of `?s`, as a rule would have resolved it.
    fn slot_equals(star_var: &str, slot: &str, value: &str) -> Expr {
        Expr::Compare {
            op: CompareOp::Eq,
            left: Box::new(Expr::Slot {
                star_var: star_var.to_owned(),
                slot_path: vec![slot.to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            right: Box::new(Expr::Literal(Literal::new_simple_literal(value).into())),
        }
    }

    /// `Any([])` is `FALSE`, and a pushed condition selecting *nothing* is the
    /// one direction a pushed condition is not free in: the engine re-runs the
    /// query over no records and answers empty to a query that has an answer.
    ///
    /// Not reachable from a parsed query -- `flatten_or` builds at least two
    /// branches -- so the expression is built by hand, which is also the
    /// point: the shape is a legal value of the type and the refusal is the
    /// type's, not the parser's.
    ///
    /// The **nested** case is the one only this gate catches. An empty
    /// disjunction at the top has no leaves at all, so
    /// [`ConditionTree::star`] declines it as well; one buried in a
    /// conjunction leaves the other branch's leaf naming a perfectly good
    /// star, and a tree that passes every other check while selecting nothing
    /// is exactly the empty answer to an answerable query.
    #[test]
    fn to_sql_tree_declines_an_empty_disjunction() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        assert_eq!(
            Expr::And(vec![
                slot_equals("s", "name", "BX517"),
                Expr::Or(Vec::new()),
            ])
            .to_sql_tree(&schema, &signal_star()),
            None,
            "a nested FALSE makes the whole conjunction select nothing"
        );
        assert_eq!(
            Expr::Or(Vec::new()).to_sql_tree(&schema, &signal_star()),
            None
        );
        // And the emptiness is what it declined, not the shape: the same
        // disjunction with two pushable branches lifts.
        assert!(
            Expr::Or(vec![
                slot_equals("s", "name", "BX517"),
                slot_equals("s", "name", "BX518"),
            ])
            .to_sql_tree(&schema, &signal_star())
            .is_some()
        );
    }

    /// A pure conjunction stays on the [`Expr::to_sql`] fast path: the tree
    /// entry point declines it outright.
    ///
    /// Asked of the function rather than of a query because the fast path is
    /// protected twice over -- `lower_refined` and `PushComparisonFilter` both
    /// ask `to_sql` *first*, so a route change would need this gate and that
    /// ordering to fail together. This is the half that can be isolated: with
    /// no `Or` anywhere there is nothing a tree says that a list of conjuncts
    /// does not, and `filters` is read by the fetch narrowing and by star-data
    /// as well as by the statement renderer -- every one of which would have
    /// to learn the tree for nothing gained.
    #[test]
    fn to_sql_tree_declines_a_pure_conjunction() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let above = Expr::Compare {
            op: CompareOp::Gt,
            left: Box::new(Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["name".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            right: Box::new(Expr::Literal(Literal::new_simple_literal("A").into())),
        };
        let conjunction = Expr::And(vec![slot_equals("s", "name", "BX517"), above]);
        assert_eq!(
            conjunction
                .to_sql(&schema, &signal_star())
                .map(|conditions| conditions.len()),
            Some(2),
            "the fast path renders it as two conditions"
        );
        assert_eq!(conjunction.to_sql_tree(&schema, &signal_star()), None);
    }

    /// A `geof:sfIntersects` leaf flows through `to_sql_tree`'s disjunction
    /// walk exactly like any other leaf shape: `tree_shape_unchecked`'s
    /// non-connective arm calls the same `sql_shape_unchecked` the fast path
    /// uses (Task 5's doc comment on that arm says a new `Expr` shape is a
    /// compile error there, not a silent skip -- confirmed here, not just
    /// read), and the `numeric` flag it computes from `numeric_at_path`
    /// correctly reads `false`: WKT text is not a numeric column, so the
    /// leaf renders as a plain text comparison, not a cast one.
    #[test]
    fn a_geometry_leaf_flows_through_the_condition_tree_walk() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let box_wkt = "POLYGON((4 50, 5 50, 5 51, 4 51, 4 50))";
        let intersects = sf_intersects(Literal::new_typed_literal(box_wkt, wkt_literal_datatype()));
        // A different leaf on the same star -- a plain text equality on the
        // same slot's own path, not a geometry predicate -- so the tree has
        // two distinct, independently pushable leaves to walk.
        let other = Expr::Compare {
            op: CompareOp::Eq,
            left: Box::new(geometry_slot()),
            right: Box::new(Expr::Literal(Literal::new_simple_literal("ignored").into())),
        };
        let tree = Expr::Or(vec![intersects, other])
            .to_sql_tree(&schema, &postal_code_star())
            .expect("a disjunction of two pushable leaves on one star lifts");
        let leaves = tree.leaves();
        assert_eq!(leaves.len(), 2);
        let geometry_leaf = leaves
            .iter()
            .find(|leaf| matches!(leaf.condition.condition, FilterCondition::Intersects { .. }))
            .expect("the geometry leaf is present, not silently dropped");
        assert!(
            !geometry_leaf.numeric,
            "a WKT string is not a numeric column"
        );
        assert_eq!(
            geometry_leaf.condition.slot_path,
            vec!["hasGeometry".to_owned(), "asWKT".to_owned()]
        );
        // Resolved against `postal_code_star()`'s real class URI, at the same
        // point and from the same map `numeric` above is resolved from.
        assert_eq!(
            geometry_leaf.broken_out_column,
            Some(crate::sparql_columns::BrokenOutColumn::Geometry)
        );
    }

    /// A star the lowering cannot resolve to a class produces no condition at
    /// all -- not a condition with a missing column, and not a condition built
    /// against a different star's class.
    ///
    /// This used to be a weaker claim. The registry lookup
    /// (`crate::sparql_columns::broken_out_column`) needs the *class*, and a
    /// version of this code that passed `star_var` where `class_uri` belongs
    /// would resolve a column here anyway -- the registry's own gate checks
    /// only non-emptiness (`sparql_columns.rs`'s module doc). That bug used to
    /// be caught one layer up, by a gate in front of the shape; the shape now
    /// asks the class for every constant it renders, so an unresolved star
    /// cannot reach the registry at all. The stronger property is the one
    /// worth pinning, and it is also what the union lowering wants: a variable
    /// two arms disagree about is simply absent from the map, and absent must
    /// mean *refuse*, never *guess*.
    #[test]
    fn a_leaf_s_broken_out_column_is_none_when_its_star_is_unresolved() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let box_wkt = "POLYGON((4 50, 5 50, 5 51, 4 51, 4 50))";
        let intersects = sf_intersects(Literal::new_typed_literal(box_wkt, wkt_literal_datatype()));
        let other = Expr::Compare {
            op: CompareOp::Eq,
            left: Box::new(Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["hasName".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            right: Box::new(Expr::Literal(Literal::new_simple_literal("BX517").into())),
        };
        let disjunction = Expr::Or(vec![intersects, other]);

        let unresolved: HashMap<String, String> = HashMap::new();
        assert_eq!(
            disjunction.tree_shape_unchecked(&schema, &unresolved),
            None,
            "an unresolved star must produce no leaf, not a leaf without a column"
        );

        // And with the star resolved, the same disjunction does shape -- so
        // the refusal above is the missing class and nothing else.
        assert!(
            disjunction
                .tree_shape_unchecked(&schema, &tunnel_star())
                .is_some()
        );
    }

    /// **`Not` is representable and never produced**, and the walks must still
    /// descend into one.
    ///
    /// The reasons `to_sql_tree` does not build a `Not` are on
    /// [`ConditionTree`]: SQL's three-valued logic makes a negated subtree
    /// *unknown* rather than true over a NULL column, and the reading
    /// weakening a narrowing pass applies is only sound under monotone
    /// connectives. So this tree cannot be manufactured from a query today and
    /// is built by hand -- what it pins is that a leaf under a `Not` is not
    /// invisible: [`ConditionTree::leaves`] is the walk every per-leaf check
    /// uses, so a blind spot here would be a blind spot in the same-star gate
    /// and in `claims_are_backed_by_rendered_work` at once.
    #[test]
    fn a_leaf_under_a_negation_is_still_walked() {
        let leaf = |star_var: &str, slot: &str| {
            ConditionTree::Leaf(ConditionLeaf {
                condition: SqlCondition {
                    star_var: star_var.to_owned(),
                    slot_path: vec![slot.to_owned()],
                    condition: FilterCondition::Eq("BX517".to_owned()),
                    reading: SlotReading::Column,
                },
                numeric: false,
                broken_out_column: None,
            })
        };
        let negated = |inner: ConditionTree| ConditionTree::Not(Box::new(inner));

        let one_star = ConditionTree::Any(vec![leaf("s", "name"), negated(leaf("s", "length"))]);
        assert_eq!(
            one_star.leaves().len(),
            2,
            "the negated branch is a leaf too"
        );
        assert_eq!(one_star.star(), Some("s"));

        // A second star hidden under a negation is still a second star.
        let two_stars = ConditionTree::Any(vec![leaf("s", "name"), negated(leaf("c", "hasName"))]);
        assert_eq!(two_stars.star(), None);
    }

    /// The other half of the public entry, and the reason it is the only one:
    /// a condition with the right *shape* can still be the wrong question.
    ///
    /// `sql_shape_unchecked` accepts every one of these -- they are a slot
    /// against a constant -- and `to_sql` declines them, because the stored
    /// text is not what the query wrote. A pushed condition that matches
    /// nothing is not a narrowing: the engine leg re-runs the query over no
    /// instances and answers nothing.
    #[test]
    fn to_sql_declines_a_constant_the_column_never_spells() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let compare = |slot: &str, term: Term| Expr::Compare {
            op: CompareOp::Eq,
            left: Box::new(Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec![slot.to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            right: Box::new(Expr::Literal(term)),
        };

        for (expr, why) in [
            (
                // `GSA` carries a `meaning`, so a record storing it renders as
                // `eul:GSA` and none answers the plain literal.
                compare("kind", Literal::new_simple_literal("GSA").into()),
                "an enum code is not the term it renders as",
            ),
            (
                compare(
                    "name",
                    Literal::new_language_tagged_literal_unchecked("BX", "en").into(),
                ),
                "a tagged literal is a different term from the plain one",
            ),
            (
                compare(
                    "length",
                    Literal::new_typed_literal(
                        "003",
                        NamedNode::new_unchecked("http://www.w3.org/2001/XMLSchema#integer"),
                    )
                    .into(),
                ),
                "the stored text does not spell three as 003",
            ),
        ] {
            // One call, one answer. The shape *is* the term question now --
            // `stored_texts_equal_to` is what turns a term into the texts a
            // column holds, and a term it has no texts for is a condition
            // that cannot be written rather than one written and then vetoed.
            // The sibling test below pushes a canonical constant on the same
            // column, which is what says this refusal is about the term and
            // not about the operator.
            assert_eq!(expr.to_sql(&schema, &signal), None, "{why}");
        }

        // A star the map does not name is an address nobody can resolve, so
        // even a faithful constant declines.
        assert_eq!(
            compare("name", Literal::new_simple_literal("BX").into())
                .to_sql(&schema, &HashMap::new()),
            None
        );
        // ...and with the class, it pushes.
        assert!(
            compare("name", Literal::new_simple_literal("BX").into())
                .to_sql(&schema, &signal)
                .is_some()
        );
    }

    /// The direction that *does* have an answer, and the one this crate used
    /// to decline with a comment saying the translation "is a rule of its
    /// own". It is not a rule: an enum column's values render as concept IRIs,
    /// so an IRI constant names some of them, and
    /// [`stored_texts_equal_to`] says which -- in the same function, and by
    /// the same question, that answers it for a plain literal and an IRI
    /// column.
    ///
    /// Beside the test above, this is the whole of the enum asymmetry: the
    /// code the client writes is not a term any record carries, and the IRI
    /// is.
    #[test]
    fn to_sql_translates_an_enum_iri_to_the_codes_it_names() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let expr = Expr::Compare {
            op: CompareOp::Eq,
            left: Box::new(Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["kind".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }),
            right: Box::new(Expr::Literal(
                NamedNode::new_unchecked("http://ontorail.org/src/Eulynx/GSA").into(),
            )),
        };
        assert_eq!(
            expr.to_sql(&schema, &signal),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["kind".to_owned()],
                condition: FilterCondition::Eq("GSA".to_owned()),
                reading: SlotReading::Column,
            }])
        );
    }

    /// The inverse map is checked, not claimed.
    ///
    /// `Expr` exists so a rule can reason about an expression; writing one
    /// back as SPARQL is what lets a schema-only subplan be *evaluated*
    /// (see `crate::sparql_materialise`). A silent gap in the inverse would
    /// mean a subplan quietly evaluated as a different question, which is the
    /// failure mode this engine keeps producing -- so every shape goes there
    /// and back and has to come out identical.
    ///
    /// Round-tripped through `Display` rather than through `PartialEq`, since
    /// the forward map flattens `And`/`Or` and spells `!=` as `Not(Equal)`:
    /// two expressions that print the same ask the same question, which is the
    /// property that matters.
    #[cfg(feature = "sparql-endpoint")]
    #[test]
    fn every_expression_survives_the_round_trip() {
        for text in [
            "?a = \"x\"",
            "?a != \"x\"",
            "?a > 1 && ?b <= 2",
            "?a < 1 || ?b >= 2",
            "!(?a = ?b)",
            "?a IN (1, 2, 3)",
            "?a + 1 - 2 * 3 / 4 = 0",
            "-?a = +?b",
            "BOUND(?a)",
            "IF(?a, 1, 2) = 1",
            "COALESCE(?a, ?b) = 1",
            "sameTerm(?a, ?b)",
            "REGEX(?a, \"^x\", \"i\")",
            "CONTAINS(?a, \"x\") && STRSTARTS(?b, \"y\") && STRENDS(?c, \"z\")",
            "LCASE(UCASE(STR(?a))) = \"x\"",
            "STRLEN(?a) > 3",
            "LANGMATCHES(LANG(?a), \"en\")",
            "DATATYPE(?a) = xsd:string",
            "isIRI(?a) || isBLANK(?b) || isLITERAL(?c) || isNUMERIC(?d)",
            "SUBSTR(?a, 1, 2) = \"x\"",
            "REPLACE(?a, \"x\", \"y\") = \"z\"",
            "ABS(?a) + CEIL(?b) + FLOOR(?c) + ROUND(?d) = 0",
            "CONCAT(?a, ?b) = \"xy\"",
            "ENCODE_FOR_URI(STR(?a)) = \"x\"",
            "STRBEFORE(?a, \"x\") = STRAFTER(?b, \"y\")",
            "YEAR(?a) + MONTH(?a) + DAY(?a) + HOURS(?a) + MINUTES(?a) + SECONDS(?a) = 0",
            "TIMEZONE(?a) = ?b && TZ(?a) = \"Z\"",
            "MD5(?a) = SHA1(?b)",
            "BNODE(?a) = ?b && IRI(?a) = ?c",
            "SHA256(?a) = SHA384(?b) && SHA512(?c) = \"x\"",
            "STRLANG(?a, \"en\") = STRDT(?b, xsd:string)",
            "STRUUID() = \"x\" && UUID() = ?a && NOW() = ?b && RAND() > 0",
            "<http://example.org/f>(?a, ?b) = 1",
        ] {
            let query = format!(
                "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> \
                 SELECT ?a WHERE {{ ?a ?p ?o FILTER({text}) }}"
            );
            let expression = filter_expression_of(&query);
            let round_tripped = Expr::from(&expression)
                .try_as_expression()
                .unwrap_or_else(|| panic!("no inverse for {text}"));
            assert_eq!(
                round_tripped.to_string(),
                expression.to_string(),
                "round trip changed {text}"
            );
        }
    }

    /// The two shapes with no inverse, each for a reason that is the
    /// representation's and not a query shape's: an `EXISTS` survives only as
    /// its rendering, and a slot is not something a query can contain at all.
    #[cfg(feature = "sparql-endpoint")]
    #[test]
    fn the_inverse_is_partial_only_where_the_representation_is() {
        let exists =
            filter_expression_of("SELECT ?a WHERE { ?a ?p ?o FILTER(EXISTS { ?a ?q ?r }) }");
        assert!(matches!(Expr::from(&exists), Expr::Opaque(_)));
        assert_eq!(Expr::from(&exists).try_as_expression(), None);

        let slot = Expr::Slot {
            star_var: "s".to_owned(),
            slot_path: vec!["hasName".to_owned()],
            reading: SlotReading::Column,
            presence: SlotPresence::Required,
        };
        assert_eq!(slot.try_as_expression(), None);
    }

    /// The expression of the one `FILTER` in a query.
    fn filter_expression_of(query: &str) -> Expression {
        fn find(pattern: &GraphPattern) -> Option<Expression> {
            match pattern {
                GraphPattern::Filter { expr, .. } => Some(expr.clone()),
                GraphPattern::Project { inner, .. }
                | GraphPattern::Distinct { inner }
                | GraphPattern::Reduced { inner }
                | GraphPattern::Slice { inner, .. }
                | GraphPattern::OrderBy { inner, .. } => find(inner),
                _ => None,
            }
        }
        let parsed = crate::sparql_scoper::parse_query(query, None)
            .unwrap_or_else(|err| panic!("{query}: {err}"));
        let Query::Select { pattern, .. } = &parsed else {
            unreachable!("a SELECT")
        };
        find(pattern).expect("the query has a FILTER")
    }

    /// Anything spargebra parses reaches a node, so a naive plan is the query
    /// and not a subset of it. The failure this prevents: an expression the
    /// tree cannot hold, which would have to be dropped, which is the silent
    /// loss the whole ledger exists to make loud.
    #[test]
    fn the_expression_tree_holds_what_spargebra_parsed() {
        let plan = plan_of(
            "SELECT ?s WHERE { ?s a asset360:Signal ; asset360:length ?len ; \
             asset360:name ?nm . \
             FILTER(?len + 1 > 10 || !BOUND(?nm)) \
             FILTER(REGEX(?nm, \"^A\", \"i\")) \
             FILTER(?nm IN (\"A\", \"B\")) \
             FILTER(EXISTS { ?s asset360:kind ?k }) }",
        );
        let conditions: Vec<String> = plan
            .nodes
            .iter()
            .filter_map(|node| match &node.op {
                PlanOp::Filter { condition, .. } => Some(condition.to_string()),
                _ => None,
            })
            .collect();
        // Four nodes: spargebra conjoins the four `FILTER`s of one group, and
        // the plan splits the conjunction back into the constraints the query
        // wrote.
        assert_eq!(conditions.len(), 4, "{plan}");
        let all = conditions.join(" | ");
        for expected in ["||", "BOUND", "REGEX", "IN", "EXISTS"] {
            assert!(all.contains(expected), "{expected} missing from {all}");
        }
        // Every one of them declines even on shape alone: a naive filter has
        // variables, not columns.
        for node in &plan.nodes {
            if let PlanOp::Filter { condition, .. } = &node.op {
                assert_eq!(
                    condition.sql_shape_unchecked(
                        &crate::sparql_scoper::tests::test_schema_view(),
                        &tunnel_star()
                    ),
                    None,
                    "{condition}"
                );
            }
        }
    }

    /// The printout is complete: an obligation or a node that is not in the
    /// string is not in the plan, so a reviewer reads a corpus of plans
    /// instead of the builder.
    #[test]
    fn the_plan_prints_every_node_and_obligation() {
        let plan = plan_of(
            "SELECT ?kind (COUNT(*) AS ?n) WHERE { ?s a asset360:TunnelComplex ; \
             asset360:trafficKinds ?kind } GROUP BY ?kind LIMIT 10",
        );
        let printed = plan.to_string();
        for id in 0..plan.obligations.len() {
            assert!(printed.contains(&format!("o{id}")), "o{id}\n{printed}");
        }
        for id in 0..plan.nodes.len() {
            assert!(printed.contains(&format!("n{id}")), "n{id}\n{printed}");
        }
        assert!(printed.contains("[E]"), "{printed}");
        assert!(printed.contains("asset360:TunnelComplex"), "{printed}");
        assert!(printed.contains("residual  (empty)"), "{printed}");
        println!("{printed}");
    }

    /// Only a plain join makes two matches one mandatory row set. A rule that
    /// folds them together has to be able to tell, or an `OPTIONAL` becomes an
    /// existence check and drops the rows it exists to keep.
    #[test]
    fn inner_join_groups_stop_at_an_optional() {
        let plan = plan_of(
            "SELECT ?s ?nm ?k WHERE { ?s a asset360:Signal ; asset360:kind ?k . \
             OPTIONAL { ?s asset360:name ?nm } }",
        );
        let groups = inner_join_groups(&plan);
        let matches = plan.find("match");
        assert_eq!(matches.len(), 3, "{plan}");

        // The type and the mandatory slot are joined; the optional one is not
        // in their group.
        let inside_optional = plan
            .nodes
            .iter()
            .enumerate()
            .find(|(_, node)| match &node.op {
                PlanOp::Match { pattern, .. } => {
                    predicate_iri(pattern) == Some("https://data.infrabel.be/asset360/name")
                }
                _ => false,
            })
            .map(|(id, _)| id)
            .expect("the optional match is a node");
        let type_match = plan
            .nodes
            .iter()
            .enumerate()
            .find(|(_, node)| matches!(&node.op, PlanOp::Match { pattern, .. } if is_type_pattern(pattern)))
            .map(|(id, _)| id)
            .expect("the type match is a node");
        let mandatory = matches
            .iter()
            .copied()
            .find(|id| *id != type_match && *id != inside_optional)
            .expect("the mandatory slot match is a node");

        assert_eq!(groups[type_match], groups[mandatory], "{plan}");
        assert_ne!(groups[type_match], groups[inside_optional], "{plan}");
    }

    /// A refined plan, to fixpoint. Mirrors `sparql_ops::tests::refined_plan`
    /// -- kept local rather than shared because that one is private to its
    /// own module's `mod tests`.
    fn refined_plan(query: &str, sv: &SchemaView) -> Plan {
        let rules =
            crate::sparql_rules::tier_one_rules(sv, crate::sparql_dataset::default_dataset());
        let borrowed: Vec<&dyn crate::sparql_rules::Rule> =
            rules.iter().map(|rule| rule.as_ref()).collect();
        let mut plan = plan_of(query);
        crate::sparql_rules::refine(&mut plan, &borrowed).expect("every invariant holds");
        plan
    }

    /// The class each star variable was scanned as, the way
    /// `claims_are_backed_by_rendered_work` derives it from a lowered
    /// `OpTree` -- lifted here because `Expr::to_sql` needs the same map but
    /// this test works with a `Plan`, not the tree that comes after it.
    fn class_of_star(plan: &Plan) -> HashMap<String, String> {
        plan.nodes
            .iter()
            .filter_map(|node| match &node.op {
                PlanOp::Scan {
                    star_var,
                    class_uri,
                    ..
                } => Some((star_var.clone(), class_uri.clone())),
                _ => None,
            })
            .collect()
    }

    /// The refined route lifts what the scoper lifts.
    ///
    /// Two derivations of "what can SQL ask" and only one taught the new
    /// operators means the fetch narrows and the statement does not -- the
    /// difference between a query that answers and one that hits the triple
    /// limit.
    #[test]
    fn the_refined_route_lifts_the_new_operators() {
        let sv = crate::sparql_scoper::tests::test_schema_view();
        let conditions = |query: &str| -> Vec<FilterCondition> {
            let plan = refined_plan(query, &sv);
            plan.nodes
                .iter()
                .filter(|node| node.executor == Executor::Sql)
                .filter_map(|node| match &node.op {
                    PlanOp::Filter { condition, .. } => Some(condition.clone()),
                    _ => None,
                })
                .flat_map(|expr| expr.to_sql(&sv, &class_of_star(&plan)).unwrap_or_default())
                .map(|sql| sql.condition)
                .collect()
        };

        assert_eq!(
            conditions(
                "SELECT ?s WHERE { ?s a asset360:Signal ; asset360:name ?nm . \
                 FILTER(STRSTARTS(LCASE(?nm), \"bx\")) }"
            ),
            vec![FilterCondition::Like {
                value: "bx".to_owned(),
                anchor: LikeAnchor::Prefix,
                case_insensitive: true,
            }],
        );
        assert_eq!(
            conditions(
                "SELECT ?s WHERE { ?s a asset360:Signal ; asset360:name ?nm . \
                 FILTER(?nm != \"BX517\") }"
            ),
            vec![FilterCondition::Ne("BX517".to_owned())],
        );
        // `!bound` on a genuinely optional one-hop slot is the one case this
        // route actually reaches from a real parsed query: the fold-tests
        // below (`not_bound_declines_on_a_required_slot`,
        // `not_bound_declines_on_a_multi_hop_path`) had to be built by hand
        // because a *declining* filter never gets its `Var` substituted to a
        // `Slot` (see `to_sql_declines_a_substring_against_an_enum_column`'s
        // doc comment for why), but this one pushes, so pulling it from a
        // real refined plan demonstrates the whole path end to end.
        assert_eq!(
            conditions(
                "SELECT ?s WHERE { ?s a asset360:Signal . \
                 OPTIONAL { ?s asset360:name ?nm } FILTER(!BOUND(?nm)) }"
            ),
            vec![FilterCondition::NotBound],
        );
    }

    /// `!bound` on a *required* slot does not lift, on the refined route the
    /// same way it does not on the scoper's (see
    /// `sparql_scoper::tests::unbound_on_a_required_slot_does_not_lift`).
    ///
    /// The scan already carries an existence check for it, so the query
    /// selects nothing -- and "nothing" is not a condition `to_sql` can
    /// state. Built by hand rather than pulled from a refined plan, for the
    /// same reason `to_sql_declines_a_substring_against_an_enum_column` is:
    /// a query written as `?s asset360:name ?nm . FILTER(!BOUND(?nm))` never
    /// gets `?nm` substituted to a `Slot` at all (`PushComparisonFilter`
    /// only commits the rewrite together with a successful push), so pulling
    /// the filter out of that plan would decline for the unrelated "variable
    /// is not a column" reason and not isolate this gate.
    #[test]
    fn not_bound_declines_on_a_required_slot() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let expr = Expr::Not(Box::new(Expr::Function {
            name: "BOUND".to_owned(),
            args: vec![Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["name".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Required,
            }],
        }));
        assert_eq!(expr.to_sql(&schema, &signal), None, "{expr}");

        // Load-bearing: with only the presence check in place (one hop,
        // required), the shape is otherwise exactly the one that lifts --
        // see `not_bound_lifts_on_an_optional_one_hop_slot` below for the
        // `Optional` counterpart of this same expression.
        assert!(
            expr.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            )
            .is_none(),
            "the presence gate itself must refuse this, not just the shape: {expr}"
        );
    }

    /// `!bound` on a *multi-hop* path does not lift, regardless of whether
    /// the slot is optional -- mirroring
    /// `sparql_scoper::tests::unbound_on_a_two_hop_path_does_not_lift`, whose
    /// own comment records that its query-derived example cannot isolate the
    /// one-hop gate from the optional gate (a mandatory root cannot carry an
    /// optional two-hop leaf in that schema, so both gates would decline it
    /// there regardless).
    ///
    /// Built by hand rather than pulled from a plan, for two independent
    /// reasons: the general one (a declining filter never gets substituted,
    /// as above), and a second, refined-route-specific one found while
    /// writing this test -- a `FILTER(!BOUND(?lon))` over a nested
    /// `OPTIONAL { ?s asset360:location ?loc . ?loc asset360:longitude ?lon }`
    /// does not even fold into a `PlanOp::Scan` on this route today (checked
    /// empirically: the plan keeps `?s asset360:location ?loc` and `?loc
    /// asset360:longitude ?lon` as two separate `Engine` matches under a
    /// `leftjoin`, never a scan slot), so `?lon` stays unresolved and there
    /// is no query this route can parse today that reaches a two-hop
    /// `Expr::Slot` with `presence: Optional` at all. Building the shape by
    /// hand is not fabricating unreachable state to fake precision: the gate
    /// itself is exercised on the same `Expr::Slot` shape a future rule could
    /// legitimately produce (nothing in `Expr::Slot`'s own definition forbids
    /// a multi-hop, optional address), only today's rule set does not reach
    /// it from a query yet.
    #[test]
    fn not_bound_declines_on_a_multi_hop_path() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let expr = Expr::Not(Box::new(Expr::Function {
            name: "BOUND".to_owned(),
            args: vec![Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["location".to_owned(), "longitude".to_owned()],
                reading: SlotReading::Column,
                // Optional on purpose: with the one-hop gate the only one
                // that can refuse this, a failure to refuse would prove the
                // gate un-isolated from the presence check rather than
                // merely untested.
                presence: SlotPresence::Optional,
            }],
        }));
        assert_eq!(expr.to_sql(&schema, &signal), None, "{expr}");
        assert!(
            expr.sql_shape_unchecked(
                &crate::sparql_scoper::tests::test_schema_view(),
                &tunnel_star()
            )
            .is_none(),
            "the one-hop gate itself must refuse this, not just the shape: {expr}"
        );
    }

    /// The `Optional` counterpart of `not_bound_declines_on_a_required_slot`:
    /// the identical one-hop shape, differing only in `presence`, lifts.
    /// Read the two together -- each changes exactly one gate from the
    /// other, so between them they show the presence check is neither always
    /// satisfied nor always refused by this shape.
    #[test]
    fn not_bound_lifts_on_an_optional_one_hop_slot() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let expr = Expr::Not(Box::new(Expr::Function {
            name: "BOUND".to_owned(),
            args: vec![Expr::Slot {
                star_var: "s".to_owned(),
                slot_path: vec!["name".to_owned()],
                reading: SlotReading::Column,
                presence: SlotPresence::Optional,
            }],
        }));
        assert_eq!(
            expr.to_sql(&schema, &signal),
            Some(vec![SqlCondition {
                star_var: "s".to_owned(),
                slot_path: vec!["name".to_owned()],
                condition: FilterCondition::NotBound,
                reading: SlotReading::Column,
            }]),
            "{expr}"
        );
    }

    /// The enum-column term gate, walked through
    /// `constants_are_the_columns_terms`'s new `Function` arm rather than
    /// just `sql_shape_unchecked`'s new shape.
    ///
    /// `kind` on `asset360:Signal` is the same enum slot
    /// `sparql_scoper::tests::substring_does_not_lift_onto_an_enum_column` (the
    /// scoper's identical gate test) uses. Built by hand, the way
    /// `to_sql_declines_a_constant_the_column_never_spells` above does,
    /// rather than pulled from a refined plan: `PushComparisonFilter` only
    /// commits the `Var` -> `Slot` rewrite together with a successful push,
    /// so a filter node that `to_sql` declined still holds the query's
    /// original `Expr::Var` -- which would decline for an unrelated reason
    /// (a variable is not a column) and not isolate this gate at all.
    #[test]
    fn to_sql_declines_a_substring_against_an_enum_column() {
        let schema = crate::sparql_scoper::tests::test_schema_view();
        let signal = HashMap::from([(
            "s".to_owned(),
            "https://data.infrabel.be/asset360/Signal".to_owned(),
        )]);
        let expr = Expr::Function {
            name: "CONTAINS".to_owned(),
            args: vec![
                Expr::Slot {
                    star_var: "s".to_owned(),
                    slot_path: vec!["kind".to_owned()],
                    reading: SlotReading::Column,
                    presence: SlotPresence::Required,
                },
                Expr::Literal(Literal::new_simple_literal("GS").into()),
            ],
        };
        assert_eq!(expr.to_sql(&schema, &signal), None, "{expr}");

        // And it is the *column* that refuses, not `CONTAINS`: the same
        // substring test on a plain-literal column of the same class lifts.
        // `kind` stores `GSA`/`KSS` and never a label, so
        // `object_data->>'kind' LIKE '%GS%'` would select nothing for a query
        // that has an answer -- which is why `stored_text_of` answers `None`
        // for an enum and `Some` here.
        let on_a_plain_column = Expr::Function {
            name: "CONTAINS".to_owned(),
            args: vec![
                Expr::Slot {
                    star_var: "s".to_owned(),
                    slot_path: vec!["name".to_owned()],
                    reading: SlotReading::Column,
                    presence: SlotPresence::Required,
                },
                Expr::Literal(Literal::new_simple_literal("GS").into()),
            ],
        };
        assert!(
            on_a_plain_column.to_sql(&schema, &signal).is_some(),
            "{on_a_plain_column}"
        );
    }
}
