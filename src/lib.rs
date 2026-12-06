#[cfg(feature = "python-bindings")]
use pyo3::prelude::*;
#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
use pyo3_stub_gen::{
    define_stub_info_gatherer,
    derive::{gen_stub_pyclass, gen_stub_pyclass_enum, gen_stub_pyfunction, gen_stub_pymethods},
};

#[cfg(feature = "python-bindings")]
use std::collections::HashMap;

#[cfg(feature = "python-bindings")]
use linkml_meta::Annotation;
#[cfg(feature = "python-bindings")]
use linkml_runtime::{LinkMLInstance, NodeId, diff::Delta};
#[cfg(feature = "python-bindings")]
use linkml_runtime_python::{
    PyClassView, PyDelta, PyLinkMLInstance, PySchemaView, PyValidationResult, node_map_into_pydict,
};
#[cfg(feature = "python-bindings")]
use linkml_schemaview::classview::ClassView;
#[cfg(feature = "python-bindings")]
use linkml_schemaview::{Converter, identifier::Identifier, schemaview::SchemaView};
#[cfg(feature = "python-bindings")]
use pyo3::Bound;
#[cfg(feature = "python-bindings")]
use pyo3::types::{PyDict, PyModule};

#[cfg(feature = "python-bindings")]
use crate::blame::{Asset360ChangeMeta, ChangeStage};

pub mod backward_solver;
pub mod blame;
pub mod constraint_set;
pub mod foreign_references;
pub mod forward_eval;
pub mod predicate;
pub mod scope_predicate;
pub mod shacl_ast;

pub mod sparql_algebra;
pub mod sparql_alias;
pub mod sparql_columns;
pub mod sparql_constant;
pub mod sparql_dataset;
pub mod sparql_domains;
#[cfg(feature = "sparql-endpoint")]
pub mod sparql_executor;
pub mod sparql_graph_clauses;
pub(crate) mod sparql_inline_type;
pub mod sparql_lift;
#[cfg(feature = "sparql-endpoint")]
pub mod sparql_materialise;
pub mod sparql_ops;
pub mod sparql_optional_binding;
pub mod sparql_oracle;
pub(crate) mod sparql_paths;
pub mod sparql_plan;
pub(crate) mod sparql_plan_pretty;
pub mod sparql_pushdown;
pub mod sparql_refine;
pub mod sparql_restrict;
pub mod sparql_rules;
pub mod sparql_schema_graph;
pub mod sparql_schema_labels;
pub mod sparql_scope_rules;
pub mod sparql_scoper;
pub mod sparql_scopes;
pub(crate) mod sparql_slot_family;
pub(crate) mod sparql_string_bind;
pub mod sparql_terms;
pub(crate) mod sparql_typed_subjects;

#[cfg(feature = "shacl-parser")]
pub mod shacl_parser;

#[cfg(feature = "wasm-bindings")]
pub mod wasm;

#[cfg(feature = "python-bindings")]
/// Python bindings entrypoint mirroring the dependency's module.
/// Name is different to avoid symbol clashes with the dependency.
#[cfg(feature = "python-bindings")]
#[pymodule(name = "_native2")]
pub fn runtime_module(m: &Bound<'_, PyModule>) -> PyResult<()> {
    linkml_runtime_python::runtime_module(m)?;
    m.add_class::<PyAsset360ChangeMeta>()?;
    m.add_class::<PyChangeStage>()?;
    {
        let py = m.py();
        let meta_type = py.get_type::<PyAsset360ChangeMeta>();
        meta_type.setattr("__asset360_original_name__", "Asset360ChangeMeta")?;
        let hint = "Asset360ChangeMeta (use Asset360ChangeMeta.to_dict() before JSON encoding)";
        meta_type.setattr("__name__", hint)?;
        meta_type.setattr("__qualname__", hint)?;
    }
    m.add_function(wrap_pyfunction!(
        get_all_classes_by_type_designator_and_schema,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(apply_deltas_py, m)?)?;
    m.add_function(wrap_pyfunction!(compute_history_py, m)?)?;
    m.add_function(wrap_pyfunction!(blame_map_to_path_stage_map, m)?)?;
    m.add_function(wrap_pyfunction!(format_blame_map_py, m)?)?;
    m.add_function(wrap_pyfunction!(get_blame_info_py, m)?)?;
    m.add_function(wrap_pyfunction!(get_foreign_references_py, m)?)?;
    m.add_function(wrap_pyfunction!(load_json_batch, m)?)?;
    m.add_class::<PyForeignReference>()?;
    m.add_class::<PyConstraintSet>()?;
    #[cfg(feature = "sparql-endpoint")]
    {
        m.add_function(wrap_pyfunction!(sparql_scope, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_inexact_reasons, m)?)?;
        m.add_function(wrap_pyfunction!(py_plan_query_refined, m)?)?;
        m.add_function(wrap_pyfunction!(py_refined_plan_text, m)?)?;
        m.add_function(wrap_pyfunction!(py_pretty_plan_text, m)?)?;
        m.add_function(wrap_pyfunction!(py_naive_plan_text, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_execute, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_execute_plan, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_finish, m)?)?;
        // The token an unscoped refusal opens with when it names its own
        // rewrite (`sparql_scoper::UNSCOPED_REWRITE_NAMED`): exported so the
        // endpoint reads the constant instead of carrying a copy of it.
        m.add(
            "UNSCOPED_REWRITE_NAMED",
            crate::sparql_scoper::UNSCOPED_REWRITE_NAMED,
        )?;
        m.add_function(wrap_pyfunction!(sparql_schema_graph_ntriples, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_schema_graph_skipped, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_reads_only_the_schema_graph, m)?)?;
        m.add_function(wrap_pyfunction!(sparql_predeclared_prefixes, m)?)?;
        m.add_function(wrap_pyfunction!(py_check_predicates, m)?)?;
        m.add_class::<PyPredicateCheck>()?;
        m.add_class::<PyPredicateVerdict>()?;
        m.add_class::<PyFinishing>()?;
        m.add_function(wrap_pyfunction!(py_broken_out_column, m)?)?;
        m.add_class::<QueryPlan>()?;
        m.add_class::<PlanNode>()?;
        m.add_class::<Star>()?;
        m.add_class::<JoinEdge>()?;
        m.add_class::<FilterCondition>()?;
        m.add_class::<FilterNode>()?;
        m.add_class::<ExecutionPlan>()?;
        m.add_class::<PyDatasetSpec>()?;
        m.add_class::<PlanPass>()?;
        m.add_class::<PlanOp>()?;
        m.add_class::<PushdownBinding>()?;
        m.add_class::<PushdownComputed>()?;
        m.add_class::<JoinColumn>()?;
        m.add_class::<RelationColumn>()?;
        m.add_class::<ConstantColumn>()?;
        m.add_class::<PushdownMeasure>()?;
        m.add_class::<PushdownOrder>()?;
        m.add_class::<PushdownHaving>()?;
    }
    Ok(())
}

#[cfg(feature = "python-bindings")]
fn is_truthy(py: Python<'_>, ann: &Annotation) -> bool {
    // Try python-level truthiness for annotation values
    let Ok(obj) = ann.extension_value.clone().into_pyobject(py) else {
        return false;
    };
    let any = obj.as_any();
    if let Ok(b) = any.extract::<bool>() {
        return b;
    }
    if let Ok(s) = any.extract::<String>() {
        let sl = s.to_ascii_lowercase();
        return matches!(sl.as_str(), "true" | "1" | "yes" | "y" | "on");
    }
    any.is_truthy().unwrap_or(false)
}

/// Default annotation keys used to mark a class as "managed" by asset360.
/// Both the short and fully-qualified forms are tried so that models using
/// either convention (e.g. RINF vs asset360) work out of the box.
#[cfg(feature = "python-bindings")]
pub const DEFAULT_MANAGED_ANNOTATIONS: &[&str] = &[
    "data.infrabel.be/asset360/managed",
    "asset360/managed",
    "infraventory/managed",
    "rinf/managed",
];

#[cfg(feature = "python-bindings")]
fn compute_classes_by_type_designator(
    sv: &SchemaView,
    only_registered: bool,
    only_default: bool,
    py: Option<Python<'_>>,
    managed_annotations: &[&str],
) -> HashMap<String, ClassView> {
    let mut out: HashMap<String, ClassView> = HashMap::new();

    sv.with_schema_definitions(|schemas| {
        for (schema_id, schema) in schemas {
            let mut process_classes = |conv: &Converter| {
                if let Some(classes) = &schema.classes {
                    for (class_name, class_def) in classes {
                        if only_registered {
                            let managed = class_def.annotations.as_ref().and_then(|m| {
                                managed_annotations.iter().find_map(|key| m.get(*key))
                            });
                            let managed_truthy = managed.map(|ann| match py {
                                Some(py) => is_truthy(py, ann),
                                None => true,
                            });
                            if !managed_truthy.unwrap_or(false) {
                                out.remove(class_name);
                                continue;
                            }
                        }

                        if let Ok(Some(cv)) = sv.get_class_by_schema(schema_id.as_str(), class_name)
                            && let Some(td_slot) = cv.get_type_designator_slot()
                        {
                            if only_default {
                                if let Ok(id) = cv.get_type_designator_value(td_slot, conv) {
                                    out.insert(id.to_string(), cv.clone());
                                }
                            } else if let Ok(ids) =
                                cv.get_accepted_type_designator_values(td_slot, conv)
                            {
                                for id in ids {
                                    out.insert(id.to_string(), cv.clone());
                                }
                            }
                        }
                    }
                }
            };

            if let Some(conv) = sv.converter_for_schema(schema_id) {
                process_classes(&conv);
            } else {
                let conv_owned = sv.converter();
                process_classes(&conv_owned);
            }
        }
    });
    out
}

/// Return every class keyed by its resolved type designator.
///
/// * `schemaview` – existing [`SchemaView`] instance to inspect.
/// * `only_registered` – require the annotation named by `managed_annotation`
///   to be truthy.
/// * `only_default` – restrict to each class' primary type designator instead of
///   all accepted aliases.
/// * `managed_annotations` – annotation keys to try when checking whether a
///   class is managed.  When `None`, both `"data.infrabel.be/asset360/managed"`
///   and `"asset360/managed"` are tried so that every known datamodel works out
///   of the box.
#[cfg(feature = "python-bindings")]
fn get_all_classes_by_type_designator_and_schema_impl(
    py: Python<'_>,
    schemaview: Py<PySchemaView>,
    only_registered: bool,
    only_default: bool,
    managed_annotations: Option<Vec<String>>,
) -> PyResult<HashMap<String, Py<PyClassView>>> {
    let bound = schemaview.bind(py);
    let sv_ref = bound.borrow();
    let keys: Vec<&str> = match &managed_annotations {
        Some(v) => v.iter().map(|s| s.as_str()).collect(),
        None => DEFAULT_MANAGED_ANNOTATIONS.to_vec(),
    };
    let raw = compute_classes_by_type_designator(
        sv_ref.as_rust(),
        only_registered,
        only_default,
        Some(py),
        &keys,
    );
    raw.into_iter()
        .map(|(designator, view)| {
            Py::new(py, PyClassView::from(view)).map(|py_view| (designator, py_view))
        })
        .collect()
}

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
/// Return every class keyed by its resolved type designator.
///
/// * `schemaview` – existing [`SchemaView`] instance to inspect.
/// * `only_registered` – require the annotation named by one of the
///   `managed_annotations` keys to be truthy.
/// * `only_default` – restrict to each class' primary type designator instead of
///   all accepted aliases.
/// * `managed_annotations` – annotation keys to try (default: `None`, which
///   tries both `"data.infrabel.be/asset360/managed"` and `"asset360/managed"`).
#[gen_stub_pyfunction]
#[gen_stub(
    override_return_type(
        type_repr = "dict[str, asset360_rust.ClassView]",
        imports = ("asset360_rust",)
    )
)]
#[pyfunction(
    name = "get_all_classes_by_type_designator_and_schema",
    signature = (schemaview, only_registered=true, only_default=true, managed_annotations=None)
)]
fn get_all_classes_by_type_designator_and_schema(
    py: Python<'_>,
    #[gen_stub(
        override_type(
            type_repr = "asset360_rust.SchemaView",
            imports = ("asset360_rust",)
        )
    )]
    schemaview: Py<PySchemaView>,
    only_registered: bool,
    only_default: bool,
    managed_annotations: Option<Vec<String>>,
) -> PyResult<HashMap<String, Py<PyClassView>>> {
    get_all_classes_by_type_designator_and_schema_impl(
        py,
        schemaview,
        only_registered,
        only_default,
        managed_annotations,
    )
}

#[cfg(all(feature = "python-bindings", not(feature = "stubgen")))]
/// Return every class keyed by its resolved type designator.
///
/// * `schemaview` – existing [`SchemaView`] instance to inspect.
/// * `only_registered` – require the annotation named by one of the
///   `managed_annotations` keys to be truthy.
/// * `only_default` – restrict to each class' primary type designator instead of
///   all accepted aliases.
/// * `managed_annotations` – annotation keys to try (default: `None`, which
///   tries both `"data.infrabel.be/asset360/managed"` and `"asset360/managed"`).
#[pyfunction(
    name = "get_all_classes_by_type_designator_and_schema",
    signature = (schemaview, only_registered=true, only_default=true, managed_annotations=None)
)]
fn get_all_classes_by_type_designator_and_schema(
    py: Python<'_>,
    schemaview: Py<PySchemaView>,
    only_registered: bool,
    only_default: bool,
    managed_annotations: Option<Vec<String>>,
) -> PyResult<HashMap<String, Py<PyClassView>>> {
    get_all_classes_by_type_designator_and_schema_impl(
        py,
        schemaview,
        only_registered,
        only_default,
        managed_annotations,
    )
}

#[cfg(feature = "python-bindings")]
fn blame_map_to_path_stage_map_impl(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Vec<(Vec<String>, Asset360ChangeMeta)>> {
    let bound = value.bind(py);
    let borrowed = bound.borrow();
    Ok(crate::blame::blame_map_to_path_stage_map(
        &borrowed.value,
        &blame_map,
    ))
}

#[cfg(feature = "python-bindings")]
fn format_blame_map_impl(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<String> {
    let bound = value.bind(py);
    let borrowed = bound.borrow();
    Ok(crate::blame::format_blame_map(&borrowed.value, &blame_map))
}

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
#[gen_stub_pyfunction]
#[gen_stub(
    override_return_type(
        type_repr = "list[tuple[list[str], asset360_rust.Asset360ChangeMeta]]",
        imports = ("typing", "asset360_rust")
    )
)]
#[pyfunction(
    name = "blame_map_to_path_stage_map",
    signature = (value, blame_map)
)]
fn blame_map_to_path_stage_map(
    py: Python<'_>,
    #[gen_stub(
        override_type(
            type_repr = "asset360_rust.LinkMLInstance",
            imports = ("asset360_rust",)
        )
    )]
    value: Py<PyLinkMLInstance>,
    #[gen_stub(
        override_type(
            type_repr = "dict[int, asset360_rust.Asset360ChangeMeta]",
            imports = ("asset360_rust",)
        )
    )]
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Vec<(Vec<String>, Asset360ChangeMeta)>> {
    blame_map_to_path_stage_map_impl(py, value, blame_map)
}

#[cfg(all(feature = "python-bindings", not(feature = "stubgen")))]
#[pyfunction(
    name = "blame_map_to_path_stage_map",
    signature = (value, blame_map)
)]
fn blame_map_to_path_stage_map(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Vec<(Vec<String>, Asset360ChangeMeta)>> {
    blame_map_to_path_stage_map_impl(py, value, blame_map)
}

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
#[gen_stub_pyfunction]
#[pyfunction(
    name = "format_blame_map",
    signature = (value, blame_map)
)]
fn format_blame_map_py(
    py: Python<'_>,
    #[gen_stub(
        override_type(
            type_repr = "asset360_rust.LinkMLInstance",
            imports = ("asset360_rust",)
        )
    )]
    value: Py<PyLinkMLInstance>,
    #[gen_stub(
        override_type(
            type_repr = "dict[int, asset360_rust.Asset360ChangeMeta]",
            imports = ("asset360_rust",)
        )
    )]
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<String> {
    format_blame_map_impl(py, value, blame_map)
}

#[cfg(all(feature = "python-bindings", not(feature = "stubgen")))]
#[pyfunction(
    name = "format_blame_map",
    signature = (value, blame_map)
)]
fn format_blame_map_py(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<String> {
    format_blame_map_impl(py, value, blame_map)
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "Asset360ChangeMeta", from_py_object)]
#[derive(Clone)]
struct PyAsset360ChangeMeta {
    inner: Asset360ChangeMeta,
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyAsset360ChangeMeta {
    #[new]
    #[pyo3(signature = (author, timestamp, source, change_id, ics_id))]
    fn new(author: String, timestamp: String, source: String, change_id: u64, ics_id: u64) -> Self {
        Self {
            inner: Asset360ChangeMeta {
                author,
                timestamp,
                source,
                change_id,
                ics_id,
            },
        }
    }

    #[getter]
    fn author(&self) -> &str {
        &self.inner.author
    }

    #[getter]
    fn timestamp(&self) -> &str {
        &self.inner.timestamp
    }

    #[getter]
    fn source(&self) -> &str {
        &self.inner.source
    }

    #[getter]
    fn change_id(&self) -> u64 {
        self.inner.change_id
    }

    #[getter]
    fn ics_id(&self) -> u64 {
        self.inner.ics_id
    }

    fn __repr__(&self) -> String {
        format!(
            "Asset360ChangeMeta(author='{}', timestamp='{}', source='{}', change_id={}, ics_id={})",
            self.inner.author,
            self.inner.timestamp,
            self.inner.source,
            self.inner.change_id,
            self.inner.ics_id
        )
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("author", &self.inner.author)?;
        dict.set_item("timestamp", &self.inner.timestamp)?;
        dict.set_item("source", &self.inner.source)?;
        dict.set_item("change_id", self.inner.change_id)?;
        dict.set_item("ics_id", self.inner.ics_id)?;
        Ok(dict.into())
    }
}

#[cfg(feature = "python-bindings")]
impl From<Asset360ChangeMeta> for PyAsset360ChangeMeta {
    fn from(inner: Asset360ChangeMeta) -> Self {
        Self { inner }
    }
}

#[cfg(feature = "python-bindings")]
impl PyAsset360ChangeMeta {
    fn clone_inner(&self) -> Asset360ChangeMeta {
        self.inner.clone()
    }
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "ChangeStage")]
struct PyChangeStage {
    inner: ChangeStage<Asset360ChangeMeta>,
    sv: Py<PySchemaView>,
    class_id: String,
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyChangeStage {
    #[new]
    #[pyo3(signature = (meta, value, deltas, rejected_paths=None))]
    fn new(
        py: Python<'_>,
        meta: PyAsset360ChangeMeta,
        value: Py<PyLinkMLInstance>,
        deltas: Vec<Py<PyDelta>>,
        rejected_paths: Option<Vec<Vec<String>>>,
    ) -> PyResult<Self> {
        let stage_value: LinkMLInstance;
        let schema_view: Py<PySchemaView>;
        let class_id: String;
        {
            let bound = value.bind(py);
            let borrowed = bound.borrow();
            let bound_sv = borrowed.sv.bind(py);
            let borrowed_sv = bound_sv.borrow();
            let conv = borrowed_sv.as_rust().converter();
            class_id = Self::value_class_identifier(&borrowed.value, &conv).ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(
                    "ChangeStage value missing class context; cannot serialize",
                )
            })?;
            drop(borrowed_sv);
            stage_value = borrowed.value.clone();
            schema_view = borrowed.sv.clone_ref(py);
        }
        let mut rust_deltas: Vec<Delta> = Vec::with_capacity(deltas.len());
        for delta in deltas {
            let bound = delta.bind(py);
            rust_deltas.push(bound.borrow().inner.clone());
        }
        Ok(Self {
            inner: ChangeStage {
                meta: meta.clone_inner(),
                value: stage_value,
                deltas: rust_deltas,
                rejected_paths: rejected_paths.unwrap_or_default(),
            },
            sv: schema_view,
            class_id,
        })
    }

    #[getter]
    fn meta(&self) -> PyAsset360ChangeMeta {
        PyAsset360ChangeMeta::from(self.inner.meta.clone())
    }

    #[getter]
    fn value(&self, py: Python<'_>) -> PyResult<Py<PyLinkMLInstance>> {
        Py::new(
            py,
            PyLinkMLInstance::new(self.inner.value.clone(), self.sv.clone_ref(py)),
        )
    }

    #[getter]
    fn deltas<'py>(&self, py: Python<'py>) -> PyResult<Vec<Py<PyDelta>>> {
        PyDelta::from_deltas(py, self.inner.deltas.clone())
    }

    #[getter]
    fn rejected_paths(&self) -> Vec<Vec<String>> {
        self.inner.rejected_paths.clone()
    }

    fn to_json(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("class_id", &self.class_id)?;
        dict.set_item(
            "meta",
            PyAsset360ChangeMeta::from(self.inner.meta.clone()).to_dict(py)?,
        )?;
        let json_mod = PyModule::import(py, "json")?;

        let value_json = self.inner.value.to_json();
        let value_str = serde_json::to_string(&value_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "failed to encode LinkML value as JSON string: {e}"
            ))
        })?;
        let value_py = json_mod.call_method1("loads", (value_str.as_str(),))?;
        dict.set_item("value", value_py)?;

        let deltas_str = serde_json::to_string(&self.inner.deltas).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "failed to encode deltas as JSON string: {e}"
            ))
        })?;
        let deltas_py = json_mod.call_method1("loads", (deltas_str.as_str(),))?;
        dict.set_item("deltas", deltas_py)?;

        dict.set_item("rejected_paths", &self.inner.rejected_paths)?;
        Ok(dict.into())
    }

    #[staticmethod]
    #[pyo3(signature = (schemaview, data))]
    fn from_json(
        py: Python<'_>,
        schemaview: Py<PySchemaView>,
        data: &Bound<'_, PyDict>,
    ) -> PyResult<Self> {
        let json_mod = PyModule::import(py, "json")?;

        let class_id_obj = data.get_item("class_id")?.ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("missing 'class_id' in ChangeStage JSON")
        })?;
        let class_id: String = class_id_obj.extract()?;
        let meta_obj = data.get_item("meta")?.ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("missing 'meta' in ChangeStage JSON")
        })?;
        let meta = match meta_obj.extract::<PyAsset360ChangeMeta>() {
            Ok(py_meta) => py_meta.clone_inner(),
            Err(_) => {
                let meta_str: String = json_mod
                    .call_method1("dumps", (&meta_obj,))?
                    .extract()
                    .map_err(|e| {
                        pyo3::exceptions::PyValueError::new_err(format!(
                            "failed to serialize 'meta' payload: {e}"
                        ))
                    })?;
                serde_json::from_str::<Asset360ChangeMeta>(&meta_str).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!("invalid 'meta' payload: {e}"))
                })?
            }
        };

        let value_obj = data.get_item("value")?.ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("missing 'value' in ChangeStage JSON")
        })?;
        let value_str: String = json_mod
            .call_method1("dumps", (&value_obj,))?
            .extract()
            .map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "failed to serialize 'value' payload: {e}"
                ))
            })?;
        let value_json: serde_json::Value = serde_json::from_str(&value_str).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid 'value' payload: {e}"))
        })?;

        let deltas: Vec<Delta> = data
            .get_item("deltas")?
            .map(|obj| {
                let deltas_str: String = json_mod
                    .call_method1("dumps", (&obj,))?
                    .extract()
                    .map_err(|e| {
                        pyo3::exceptions::PyValueError::new_err(format!(
                            "failed to serialize 'deltas' payload: {e}"
                        ))
                    })?;
                serde_json::from_str(&deltas_str).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!(
                        "invalid 'deltas' payload: {e}"
                    ))
                })
            })
            .transpose()? // PyResult<Option<Vec<Delta>>>
            .unwrap_or_default();

        let rejected_paths = data
            .get_item("rejected_paths")?
            .map(|obj| obj.extract::<Vec<Vec<String>>>())
            .transpose()?
            .unwrap_or_default();
        let bound_sv = schemaview.bind(py);
        let borrowed_sv = bound_sv.borrow();
        let rust_sv = borrowed_sv.as_rust();
        let conv = rust_sv.converter();
        let class_view = rust_sv
            .get_class(&Identifier::new(&class_id), &conv)
            .map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "error resolving class '{class_id}': {:?}",
                    e
                ))
            })?
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "class '{class_id}' not found in provided SchemaView"
                ))
            })?;
        let value_str = serde_json::to_string(&value_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "failed to encode LinkML value as JSON string: {e}"
            ))
        })?;
        let linkml_value = linkml_runtime::load_json_str(&value_str, rust_sv, &class_view, &conv)
            .map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("failed to load LinkML value: {e}"))
            })?
            .into_instance_tolerate_errors()?;

        Ok(Self {
            inner: ChangeStage {
                meta,
                value: linkml_value,
                deltas,
                rejected_paths,
            },
            sv: schemaview.clone_ref(py),
            class_id,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "ChangeStage(meta={}, deltas_len={}, rejected_paths_len={})",
            PyAsset360ChangeMeta::from(self.inner.meta.clone()).__repr__(),
            self.inner.deltas.len(),
            self.inner.rejected_paths.len()
        )
    }
}

#[cfg(feature = "python-bindings")]
impl PyChangeStage {
    fn clone_inner(&self) -> ChangeStage<Asset360ChangeMeta> {
        self.inner.clone()
    }

    fn class_identifier_from_view(class: &ClassView, conv: &Converter) -> String {
        match class.get_uri(conv, false, true) {
            Ok(identifier) => match identifier {
                Identifier::Name(_) => class.canonical_uri().to_string(),
                other => other.to_string(),
            },
            Err(_) => class
                .def()
                .class_uri
                .as_ref()
                .map(|uri| uri.to_string())
                .unwrap_or_else(|| class.canonical_uri().to_string()),
        }
    }

    fn value_class_identifier(value: &LinkMLInstance, conv: &Converter) -> Option<String> {
        match value {
            LinkMLInstance::Object { class, .. } => {
                Some(Self::class_identifier_from_view(class, conv))
            }
            LinkMLInstance::Scalar {
                class: Some(class), ..
            }
            | LinkMLInstance::List {
                class: Some(class), ..
            }
            | LinkMLInstance::Mapping {
                class: Some(class), ..
            }
            | LinkMLInstance::Null {
                class: Some(class), ..
            } => Some(Self::class_identifier_from_view(class, conv)),
            _ => None,
        }
    }

    fn from_inner_py(
        py: Python<'_>,
        inner: ChangeStage<Asset360ChangeMeta>,
        sv: &Py<PySchemaView>,
    ) -> PyResult<Py<PyChangeStage>> {
        let bound_sv = sv.bind(py);
        let borrowed_sv = bound_sv.borrow();
        let conv = borrowed_sv.as_rust().converter();
        let class_id = Self::value_class_identifier(&inner.value, &conv).ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err(
                "ChangeStage value missing class context; cannot serialize",
            )
        })?;
        drop(borrowed_sv);

        Py::new(
            py,
            PyChangeStage {
                inner,
                sv: sv.clone_ref(py),
                class_id,
            },
        )
    }
}

#[cfg(feature = "python-bindings")]
fn py_change_stage_to_rust(
    py: Python<'_>,
    stage: &Py<PyChangeStage>,
) -> PyResult<(ChangeStage<Asset360ChangeMeta>, Py<PySchemaView>)> {
    let bound = stage.bind(py);
    let borrowed = bound.borrow();
    Ok((borrowed.clone_inner(), borrowed.sv.clone_ref(py)))
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction(
    name = "apply_deltas",
    signature = (base, stages)
)]
fn apply_deltas_py(
    py: Python<'_>,
    base: Py<PyLinkMLInstance>,
    stages: Vec<Py<PyChangeStage>>,
) -> PyResult<(Py<PyLinkMLInstance>, Py<PyDict>)> {
    let base_bound = base.bind(py);
    let base_instance = base_bound.borrow();
    let base_value = base_instance.value.clone();

    let rust_stages: Vec<_> = stages
        .into_iter()
        .map(|stage| {
            let bound = stage.bind(py);
            bound.borrow().clone_inner()
        })
        .collect();

    let (updated, blame_map) = crate::blame::apply_deltas(Some(base_value), rust_stages);
    let py_instance = Py::new(
        py,
        PyLinkMLInstance::new(updated, base_instance.sv.clone_ref(py)),
    )?;
    drop(base_instance);

    let blame_entries = blame_map
        .into_iter()
        .map(|(node_id, meta)| {
            Py::new(py, PyAsset360ChangeMeta::from(meta)).map(|py_meta| (node_id, py_meta))
        })
        .collect::<PyResult<Vec<_>>>()?;
    let blame_dict = node_map_into_pydict(py, blame_entries)?;

    Ok((py_instance, blame_dict))
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction(
    name = "compute_history",
    signature = (stages,)
)]
/// Python wrapper for [`crate::blame::compute_history`].
///
/// Accepts a sequence of `ChangeStage` objects, recomputes their semantic
/// deltas while respecting rejected paths, and returns the final
/// `LinkMLInstance` together with updated stages.
fn compute_history_py(
    py: Python<'_>,
    stages: Vec<Py<PyChangeStage>>,
) -> PyResult<(Py<PyLinkMLInstance>, Vec<Py<PyChangeStage>>)> {
    use pyo3::exceptions::PyValueError;

    if stages.is_empty() {
        return Err(PyValueError::new_err(
            "compute_history requires at least one stage",
        ));
    }

    let mut schema_view: Option<Py<PySchemaView>> = None;
    let mut rust_stages: Vec<ChangeStage<Asset360ChangeMeta>> = Vec::with_capacity(stages.len());

    for stage in stages.iter() {
        let (rust_stage, sv) = py_change_stage_to_rust(py, stage)?;
        if let Some(existing) = &schema_view {
            if existing.as_ptr() != sv.as_ptr() {
                return Err(PyValueError::new_err(
                    "all stages must share the same SchemaView",
                ));
            }
        } else {
            schema_view = Some(sv.clone_ref(py));
        }
        rust_stages.push(rust_stage);
    }

    let schema_view = schema_view.expect("non-empty stages validated above");
    let (final_value, history) = crate::blame::compute_history(rust_stages);

    let py_value = Py::new(
        py,
        PyLinkMLInstance::new(final_value, schema_view.clone_ref(py)),
    )?;
    let py_history = history
        .into_iter()
        .map(|stage| PyChangeStage::from_inner_py(py, stage, &schema_view))
        .collect::<PyResult<Vec<_>>>()?;

    Ok((py_value, py_history))
}

#[cfg(feature = "python-bindings")]
fn get_blame_info_py_impl(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Option<Py<PyAsset360ChangeMeta>>> {
    let bound = value.bind(py);
    let borrowed = bound.borrow();

    if let Some(meta) = crate::blame::get_blame_info(&borrowed.value, &blame_map) {
        Ok(Some(Py::new(py, PyAsset360ChangeMeta::from(meta.clone()))?))
    } else {
        Ok(None)
    }
}

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
#[gen_stub_pyfunction]
#[gen_stub(
    override_return_type(
        type_repr = "typing.Optional[asset360_rust.Asset360ChangeMeta]",
        imports = ("typing", "asset360_rust")
    )
)]
#[pyfunction(
    name = "get_blame_info",
    signature = (value, blame_map)
)]
fn get_blame_info_py(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    #[gen_stub(
        override_type(
            type_repr = "dict[int, asset360_rust.Asset360ChangeMeta]",
            imports = ("typing", "asset360_rust")
        )
    )]
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Option<Py<PyAsset360ChangeMeta>>> {
    get_blame_info_py_impl(py, value, blame_map)
}

#[cfg(all(feature = "python-bindings", not(feature = "stubgen")))]
#[pyfunction(
    name = "get_blame_info",
    signature = (value, blame_map)
)]
fn get_blame_info_py(
    py: Python<'_>,
    value: Py<PyLinkMLInstance>,
    blame_map: HashMap<NodeId, Asset360ChangeMeta>,
) -> PyResult<Option<Py<PyAsset360ChangeMeta>>> {
    get_blame_info_py_impl(py, value, blame_map)
}

// ── Foreign references Python bindings ────────────────────────────────

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "ForeignReference", from_py_object)]
#[derive(Clone)]
struct PyForeignReference {
    inner: crate::foreign_references::ForeignReference,
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyForeignReference {
    #[getter]
    fn uri(&self) -> &str {
        &self.inner.uri
    }

    #[getter]
    fn object_type(&self) -> &str {
        &self.inner.object_type
    }

    #[getter]
    fn object_type_uri(&self) -> &str {
        &self.inner.object_type_uri
    }

    #[getter]
    fn slot_name(&self) -> &str {
        &self.inner.slot_name
    }

    #[getter]
    fn slot_path(&self) -> Vec<String> {
        self.inner.slot_path.clone()
    }

    #[getter]
    fn kind(&self) -> &str {
        self.inner.kind.as_str()
    }

    fn to_dict(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("uri", &self.inner.uri)?;
        dict.set_item("object_type", &self.inner.object_type)?;
        dict.set_item("object_type_uri", &self.inner.object_type_uri)?;
        dict.set_item("slot_name", &self.inner.slot_name)?;
        dict.set_item("slot_path", &self.inner.slot_path)?;
        dict.set_item("kind", self.inner.kind.as_str())?;
        Ok(dict.into())
    }

    fn __repr__(&self) -> String {
        format!(
            "ForeignReference(uri='{}', object_type='{}', slot_name='{}', kind='{}')",
            self.inner.uri,
            self.inner.object_type,
            self.inner.slot_name,
            self.inner.kind.as_str()
        )
    }
}

#[cfg(feature = "python-bindings")]
fn get_foreign_references_impl(
    py: Python<'_>,
    instance: Py<PyLinkMLInstance>,
    also_include_id_slots: bool,
) -> PyResult<Vec<Py<PyForeignReference>>> {
    let bound = instance.bind(py);
    let borrowed = bound.borrow();
    // Borrow the instance rather than cloning the entire tree — this is a hot path.
    let refs =
        crate::foreign_references::get_foreign_references(&borrowed.value, also_include_id_slots);

    refs.into_iter()
        .map(|r| Py::new(py, PyForeignReference { inner: r }))
        .collect()
}

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
#[gen_stub_pyfunction]
#[gen_stub(
    override_return_type(
        type_repr = "list[asset360_rust.ForeignReference]",
        imports = ("asset360_rust",)
    )
)]
#[pyfunction(
    name = "get_foreign_references",
    signature = (instance, also_include_id_slots=false)
)]
fn get_foreign_references_py(
    py: Python<'_>,
    #[gen_stub(
        override_type(
            type_repr = "asset360_rust.LinkMLInstance",
            imports = ("asset360_rust",)
        )
    )]
    instance: Py<PyLinkMLInstance>,
    also_include_id_slots: bool,
) -> PyResult<Vec<Py<PyForeignReference>>> {
    get_foreign_references_impl(py, instance, also_include_id_slots)
}

#[cfg(all(feature = "python-bindings", not(feature = "stubgen")))]
#[pyfunction(
    name = "get_foreign_references",
    signature = (instance, also_include_id_slots=false)
)]
fn get_foreign_references_py(
    py: Python<'_>,
    instance: Py<PyLinkMLInstance>,
    also_include_id_slots: bool,
) -> PyResult<Vec<Py<PyForeignReference>>> {
    get_foreign_references_impl(py, instance, also_include_id_slots)
}

// ── ConstraintSet Python bindings ────────────────────────────────────

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "ConstraintSet")]
struct PyConstraintSet {
    inner: crate::constraint_set::ConstraintSet,
}

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyConstraintSet {
    /// Create a ConstraintSet for `target_class` from a JSON array of
    /// ShapeResult objects (as written by `to_json`).
    #[staticmethod]
    #[pyo3(signature = (json, schema_view, target_class))]
    fn from_json(
        py: Python<'_>,
        json: &str,
        schema_view: Py<PySchemaView>,
        target_class: &str,
    ) -> PyResult<Self> {
        let bound = schema_view.bind(py);
        let borrowed = bound.borrow();
        let inner =
            crate::constraint_set::ConstraintSet::from_json(json, borrowed.as_rust(), target_class)
                .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(Self { inner })
    }

    /// Parse SHACL Turtle text into a ConstraintSet for `target_class`.
    ///
    /// The set also carries the introspectable shapes of every class inlined
    /// inside `target_class`, and `evaluate` runs them on each nested object
    /// (those violations carry `path` and `element_label`).
    #[cfg(feature = "shacl-parser")]
    #[staticmethod]
    #[pyo3(signature = (ttl, target_class, language, schema_view))]
    fn from_shacl(
        py: Python<'_>,
        ttl: &str,
        target_class: &str,
        language: &str,
        schema_view: Py<PySchemaView>,
    ) -> PyResult<Self> {
        let bound = schema_view.bind(py);
        let borrowed = bound.borrow();
        let inner = crate::constraint_set::ConstraintSet::from_shacl(
            ttl,
            target_class,
            language,
            borrowed.as_rust(),
        )
        .map_err(pyo3::exceptions::PyValueError::new_err)?;
        Ok(Self { inner })
    }

    /// Serialize the shapes to JSON.
    fn to_json(&self) -> PyResult<String> {
        self.inner
            .to_json()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}")))
    }

    /// Serialize only the shapes that target the root class itself, for a
    /// consumer that places violations on the root object's own fields.
    fn root_shapes_json(&self) -> PyResult<String> {
        self.inner
            .root_shapes_json()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}")))
    }

    /// Evaluate all shapes against object data, returning JSON array of violations.
    #[pyo3(signature = (object_data_json,))]
    fn evaluate(&self, object_data_json: &str) -> PyResult<String> {
        let data: serde_json::Value = serde_json::from_str(object_data_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid data JSON: {e}"))
        })?;
        let violations = self
            .inner
            .evaluate(&data)
            .map_err(pyo3::exceptions::PyValueError::new_err)?;
        serde_json::to_string(&violations)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}")))
    }

    /// Solve backward for a target field, returning JSON FieldConstraint or None.
    #[pyo3(signature = (object_data_json, target_field))]
    fn solve(&self, object_data_json: &str, target_field: &str) -> PyResult<Option<String>> {
        let data: serde_json::Value = serde_json::from_str(object_data_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid data JSON: {e}"))
        })?;
        match self.inner.solve(&data, target_field) {
            Some(fc) => {
                let json = serde_json::to_string(&fc).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}"))
                })?;
                Ok(Some(json))
            }
            None => Ok(None),
        }
    }

    /// Solve backward for a field of a nested object, returning JSON
    /// FieldConstraint or None. `path_json` is a JSON array leading to the
    /// field: slot names, mapping keys and list positions, then the field
    /// name (e.g. `["hasCalculationLoad", "hasLoadModel"]`). The shapes on
    /// the nested object's class and its ancestors apply.
    #[pyo3(signature = (object_data_json, path_json))]
    fn solve_at(&self, object_data_json: &str, path_json: &str) -> PyResult<Option<String>> {
        let data: serde_json::Value = serde_json::from_str(object_data_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid data JSON: {e}"))
        })?;
        let path: Vec<crate::shacl_ast::PathSegment> =
            serde_json::from_str(path_json).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("invalid path JSON: {e}"))
            })?;
        match self
            .inner
            .solve_at(&data, &path)
            .map_err(pyo3::exceptions::PyValueError::new_err)?
        {
            Some(fc) => {
                let json = serde_json::to_string(&fc).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}"))
                })?;
                Ok(Some(json))
            }
            None => Ok(None),
        }
    }

    /// Solve allowed values for an array-member field, returning JSON
    /// FieldConstraint or None. `editing_index` excludes the edited member's own
    /// value from "already used" (None for a new member).
    #[pyo3(signature = (object_data_json, array_field, member_field, editing_index=None))]
    fn solve_member(
        &self,
        object_data_json: &str,
        array_field: &str,
        member_field: &str,
        editing_index: Option<usize>,
    ) -> PyResult<Option<String>> {
        let data: serde_json::Value = serde_json::from_str(object_data_json).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid data JSON: {e}"))
        })?;
        match self
            .inner
            .solve_member(&data, array_field, member_field, editing_index)
        {
            Some(fc) => {
                let json = serde_json::to_string(&fc).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}"))
                })?;
                Ok(Some(json))
            }
            None => Ok(None),
        }
    }

    /// Derive scope predicate, returning JSON Predicate or None.
    #[pyo3(signature = (focus_data_json, uri_field="asset360_uri"))]
    fn scope(&self, focus_data_json: &str, uri_field: &str) -> PyResult<Option<String>> {
        let focus: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(focus_data_json).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("invalid focus data JSON: {e}"))
            })?;
        match self.inner.scope(&focus, uri_field) {
            Some(pred) => {
                let json = serde_json::to_string(&pred).map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!("serialize error: {e}"))
                })?;
                Ok(Some(json))
            }
            None => Ok(None),
        }
    }

    /// Return all field names referenced by any shape.
    fn affected_fields(&self) -> Vec<String> {
        self.inner.affected_fields()
    }

    fn __repr__(&self) -> String {
        format!(
            "ConstraintSet(target_class={}, shapes={})",
            self.inner.target_class_name(),
            self.inner.shape_count()
        )
    }
}

// ---- SPARQL endpoint PyO3 bindings ----

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// A filter condition extracted from the SPARQL query, pushable to SQL.
///
/// Each condition has an `operator` and zero or more string `values`:
///
/// | operator | from | values |
/// |---|---|---|
/// | `"eq"` | `FILTER(?v = "x")`, `?s :slot "x"` | one |
/// | `"in"` | `VALUES ?v { "a" "b" }` | one or more |
/// | `"gt"` / `"gte"` / `"lt"` / `"lte"` | `FILTER(?v > 10)` and friends | one |
/// | `"startswith"` / `"endswith"` / `"contains"` | `STRSTARTS`/`STRENDS`/`CONTAINS(?v, "x")` | one |
/// | `"istartswith"` / `"iendswith"` / `"icontains"` | the same, with the column wrapped in `LCASE(...)` | one |
/// | `"ne"` | `FILTER(?v != "x")` | one |
/// | `"not_bound"` | `FILTER(!bound(?v))` | **none** |
/// | `"intersects"` | `FILTER(geof:sfIntersects(?v, "WKT"^^geo:wktLiteral))` | one (bare WKT) |
///
/// A comparison compares the way SPARQL does, not the way text does: a numeric
/// slot casts (as text, `"9" > "10"`) and a string slot needs codepoint
/// collation. The consumer decides from the slot's type, which is why the
/// operator alone is carried here.
///
/// **Case rides in the operator name, not in a separate flag.** The class
/// carries only `operator` + `values`, so an `i` prefix (`"icontains"` etc.)
/// keeps the fold inside the vocabulary a renderer already switches on. A
/// renderer that does not know `"icontains"` then refuses it outright rather
/// than silently falling back to a plain `"contains"` rendering — which would
/// emit a case-*sensitive* `LIKE` for a condition the query asked
/// case-insensitively, wrong and silent in both directions the two routes can
/// disagree: the engine leg folds case and SQL's `LIKE` does not. The names
/// also match the UI's own operator ids (`IContains` / `IStartsWith` /
/// `IEndsWith`).
///
/// **`"not_bound"` carries no value**: absence is not a comparison, so there
/// is nothing to compare against. Calling `.value` on it raises
/// `IndexError` — correctly, see that getter — so a renderer must check
/// `operator == "not_bound"` before reaching for one.
///
/// **Unknown operators must be refused, not ignored.** A newer planner can emit
/// one this consumer does not know, and silently dropping it widens the fetch
/// instead of narrowing it — which stays correct only while something else
/// re-applies the filter.
///
/// Python usage:
///
/// ```python
/// # Declining rather than raising: a newer planner can emit an operator this
/// # renderer does not know (the two repos release independently), and across
/// # that version boundary the right response is "let the engine finish the
/// # query without this filter", not a 500. See `KNOWN_CONDITION_OPERATORS`
/// # and `unknown_features_refuse_the_statement` on the consumer side.
/// def render(field, cond) -> str | None:
///     if cond.operator == "eq":
///         return f"object_data__{field} = {cond.value!r}"
///     elif cond.operator == "in":
///         return f"object_data__{field} IN {tuple(cond.values)!r}"
///     elif cond.operator in ("gt", "gte", "lt", "lte"):
///         return f"object_data__{field} {cond.operator} {cond.value!r}"
///     elif cond.operator == "not_bound":
///         return f"object_data__{field} IS NULL"
///     else:
///         logging.warning("unsupported filter operator: %s", cond.operator)
///         return None
/// ```
pub struct FilterCondition {
    operator: String,
    values: Vec<String>,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl FilterCondition {
    /// The filter operator. See the class docstring's table for the full
    /// vocabulary and what ``values`` holds for each: ``"eq"``, ``"in"``,
    /// ``"gt"`` / ``"gte"`` / ``"lt"`` / ``"lte"``, ``"startswith"`` /
    /// ``"endswith"`` / ``"contains"`` and their case-insensitive ``"i"``
    /// forms, ``"ne"``, ``"not_bound"`` (no value — see ``.value``) and
    /// ``"intersects"``.
    #[getter]
    fn operator(&self) -> &str {
        &self.operator
    }

    /// The single filter value, for every operator except ``"in"``.
    ///
    /// Shorthand for ``self.values[0]``. Raises ``IndexError`` if called on
    /// an empty condition (should not happen in practice).
    #[getter]
    fn value(&self) -> PyResult<&str> {
        self.values
            .first()
            .map(|s| s.as_str())
            .ok_or_else(|| pyo3::exceptions::PyIndexError::new_err("empty filter condition"))
    }

    /// All filter values as a list.
    ///
    /// One element for every operator except ``"in"``, which may have several.
    #[getter]
    fn values(&self) -> Vec<String> {
        self.values.clone()
    }

    fn __repr__(&self) -> String {
        // Print the operator rather than branching on one known value and
        // labelling everything else "in" — which is how a `gt` condition came
        // out as `FilterCondition(in=["10"])`.
        if self.operator == "in" {
            format!("FilterCondition(in={:?})", self.values)
        } else if let Some(value) = self.values.first() {
            format!("FilterCondition({}={:?})", self.operator, value)
        } else {
            // `not_bound` carries no value -- `self.values.first()` is `None`
            // -- so there is nothing to print after the `=`. The previous
            // form defaulted to the empty string here, printing
            // `FilterCondition(not_bound="")`: a value that looks real for a
            // condition that has none, and `.value` (the getter, not this
            // debug string) raises `IndexError` on the same emptiness, so the
            // two disagreed about whether this condition carries a value.
            format!("FilterCondition({})", self.operator)
        }
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
impl FilterCondition {
    fn from_rust(cond: &crate::sparql_scoper::FilterCondition) -> Self {
        match cond {
            crate::sparql_scoper::FilterCondition::Eq(v) => Self {
                operator: "eq".to_owned(),
                values: vec![v.clone()],
            },
            crate::sparql_scoper::FilterCondition::In(vs) => Self {
                operator: "in".to_owned(),
                values: vs.clone(),
            },
            crate::sparql_scoper::FilterCondition::Cmp { op, value } => Self {
                operator: op.as_str().to_owned(),
                values: vec![value.clone()],
            },
            // `LikeAnchor::as_str` deliberately omits the case prefix (see
            // its doc comment) so this boundary can add it: `icontains` /
            // `istartswith` / `iendswith` for the `LCASE`-wrapped column,
            // matching the UI's `IContains`/`IStartsWith` operator names.
            // The full PyO3 surface for this (parsing it back, exposing
            // `anchor`/`case_insensitive` as their own fields) is Task 7 —
            // this only has to carry the value through today.
            crate::sparql_scoper::FilterCondition::Like {
                value,
                anchor,
                case_insensitive,
            } => Self {
                operator: if *case_insensitive {
                    format!("i{}", anchor.as_str())
                } else {
                    anchor.as_str().to_owned()
                },
                values: vec![value.clone()],
            },
            // Not one of the ordering operators `op.as_str()` names — the
            // renderer's null test has no ordering equivalent — so this
            // boundary gives it its own operator string. Task 8 owns
            // confirming this vocabulary against the Python consumer.
            crate::sparql_scoper::FilterCondition::Ne(value) => Self {
                operator: "ne".to_owned(),
                values: vec![value.clone()],
            },
            // No value: absence is not a comparison. Operator string per
            // the brief; Task 8 owns confirming the vocabulary against the
            // Python consumer.
            crate::sparql_scoper::FilterCondition::NotBound => Self {
                operator: "not_bound".to_owned(),
                values: vec![],
            },
            // Not one of the ordering operators either, and not a text
            // comparison at all -- `values[0]` carries the WKT body
            // (CRS-stripped, per `intersects_wkt_from_literal`), which the
            // renderer hands to PostGIS's geometry constructor rather than
            // comparing as JSONB text. Operator string per the brief; Task 8
            // owns confirming the vocabulary against the Python consumer.
            crate::sparql_scoper::FilterCondition::Intersects { wkt } => Self {
                operator: "intersects".to_owned(),
                values: vec![wkt.clone()],
            },
        }
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// A star in the query plan — one LinkML class with its constraints.
///
/// Named after the SPARQL algebra concept of "star-shaped sub-pattern":
/// all triple patterns sharing the same subject variable.
pub struct Star {
    inner: crate::sparql_scoper::Star,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl Star {
    /// The SPARQL variable name (without ``?``), e.g. ``"complex"``.
    #[getter]
    fn variable(&self) -> &str {
        &self.inner.variable
    }

    /// The full RDF class IRI, e.g.
    /// ``"https://data.infrabel.be/asset360/TunnelComplex"``.
    /// Compare against the indexed ``asset_type`` column with ``=``.
    #[getter]
    fn class_uri(&self) -> &str {
        &self.inner.class_uri
    }

    /// The IRI the query fixed the record's subject to, when it wrote a
    /// constant subject. Only that fills this: ``VALUES ?s`` and
    /// ``FILTER(?s = <iri>)`` are folded into the plan's scan later, not
    /// into this field. The identifier is the subject IRI, never a triple, so
    /// a query that names the identifier slot as a predicate is refused.
    /// Empty otherwise.
    /// Python should translate to ``WHERE asset360_uri IN (...)``
    /// against the indexed column — NOT JSONB extraction.
    #[getter]
    fn identifier_values(&self) -> Vec<String> {
        self.inner.identifier_values.clone()
    }

    /// Slots referenced in mandatory triple patterns. Python uses for
    /// existence checks: ``WHERE object_data ? 'hasName'``.
    #[getter]
    fn required_fields(&self) -> Vec<String> {
        self.inner.required_fields.clone()
    }

    /// Slots referenced only inside OPTIONAL blocks. Python fetches
    /// them without an existence check so rows missing the slot still
    /// reach oxigraph.
    #[getter]
    fn optional_fields(&self) -> Vec<String> {
        self.inner.optional_fields.clone()
    }

    /// ``True`` if this star itself appears only inside an OPTIONAL
    /// block — its ``WHERE`` conditions must be null-guarded by Python.
    #[getter]
    fn is_optional(&self) -> bool {
        self.inner.is_optional
    }

    /// Which of this star's slots hold several values per record.
    ///
    /// Two things depend on it, and both give wrong answers if it is ignored.
    /// A condition in :attr:`filters` on one of these fields is a test that the
    /// array *contains* the value — in Postgres ``EXISTS (SELECT 1 FROM
    /// jsonb_array_elements_text(object_data->'field') v WHERE v.value = ...)``
    /// — and rendering it as ``object_data->>'field' = 'value'`` compares the
    /// array's own text, which matches nothing. And a value read off one of
    /// these multiplies solutions: a record with three values answers a SPARQL
    /// question three times, so counting rows is not counting solutions.
    #[getter]
    fn multivalued_fields(&self) -> Vec<String> {
        self.inner.multivalued_fields.clone()
    }

    /// Which of this star's slots compare as numbers rather than as text.
    ///
    /// A comparison in :attr:`filters` on one of these must cast — the stored
    /// JSONB text does not order the way the number does. ``'9' >= '10'`` is
    /// true as text and false as a number, and ``'2001' > '9'`` is false as
    /// text, so ignoring this reports a group too many on the aggregate route
    /// and drops every row on the prefetch route. Everything else compares
    /// under ``COLLATE "C"``, which is the codepoint order SPARQL specifies.
    ///
    /// A projected column carries the same answer on its own term descriptor;
    /// a slot that only appears in a ``FILTER`` has no binding to carry it,
    /// which is what this is for. Both come from the same resolution, so they
    /// cannot disagree.
    #[getter]
    fn numeric_fields(&self) -> Vec<String> {
        self.inner.numeric_fields.clone()
    }

    /// Value-level filter conditions per slot, pushable to SQL.
    ///
    /// A field listed in :attr:`multivalued_fields` needs a containment test
    /// rather than an equality — see that attribute. Conditions on values
    /// *inside* the JSON are in :attr:`path_filters`, which has to be rendered
    /// as well.
    #[getter]
    fn filters(&self) -> HashMap<String, Vec<FilterCondition>> {
        self.inner
            .filters
            .iter()
            .map(|(field, conds)| {
                let py_conds = conds.iter().map(FilterCondition::from_rust).collect();
                (field.clone(), py_conds)
            })
            .collect()
    }

    /// Conditions on values *inside* this record's JSON, as
    /// ``[(slot_path, [FilterCondition, ...], numeric), ...]``.
    ///
    /// ``numeric`` says the value compares as a number, which
    /// :attr:`numeric_fields` cannot answer for it -- that lists the record's
    /// own slots, and this value is inside one of them.
    ///
    /// ``?s :maintenanceUnit ?m . ?m :zoneName "Charleroi"`` constrains a value
    /// two slots down, which no key of :attr:`filters` can name. Render by
    /// walking the path — ``object_data->'maintenanceUnit'->>'zoneName' =
    /// 'Charleroi'`` — with the last step as ``->>`` and every earlier one as
    /// ``->``.
    ///
    /// **Not optional to read.** A consumer that renders only :attr:`filters`
    /// asks a weaker question than the query did, and on an aggregate route
    /// that is a larger number reported without a warning. Every path here is
    /// single-valued at every hop and outside any ``OPTIONAL``; anything else
    /// stays with the engine.
    #[getter]
    fn path_filters(&self) -> Vec<(Vec<String>, Vec<FilterCondition>, bool)> {
        self.inner
            .path_filters
            .iter()
            .map(|filter| {
                let conditions = filter
                    .conditions
                    .iter()
                    .map(FilterCondition::from_rust)
                    .collect();
                (filter.slot_path.clone(), conditions, filter.numeric)
            })
            .collect()
    }

    /// Nested reads the scan restates as presence checks, as
    /// ``[(slot_path, containers), ...]`` -- the same shape and the same
    /// obligation as ``PlanOp.required_paths``; see there.
    #[getter]
    fn required_paths(&self) -> Vec<(Vec<String>, Vec<&'static str>)> {
        self.inner
            .required_paths
            .iter()
            .map(|path| {
                (
                    path.slot_path.clone(),
                    path.containers.iter().map(|c| c.as_str()).collect(),
                )
            })
            .collect()
    }

    /// Which SPARQL variable each slot binds to, as ``{slot: variable}``.
    ///
    /// Answers "where does ``?name`` come from" without re-parsing the
    /// query: the star decomposition already worked it out to find join
    /// edges. Only object *variables* appear — a constant object is a
    /// filter, not a binding.
    #[getter]
    fn slot_variables(&self) -> HashMap<String, String> {
        self.inner.slot_variables.clone()
    }

    fn __repr__(&self) -> String {
        format!(
            "Star(variable={:?}, class_uri={:?}, fields={:?})",
            self.inner.variable, self.inner.class_uri, self.inner.required_fields
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// A join between two stars, pushable to a SQL JOIN.
///
/// The ``right`` star has a slot (``right_slot``) whose value equals
/// the ``left`` star's ``asset360_uri``.
pub struct JoinEdge {
    inner: crate::sparql_scoper::JoinEdge,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl JoinEdge {
    /// Variable of the referenced star (join target).
    #[getter]
    fn left(&self) -> &str {
        &self.inner.left
    }

    /// Variable of the star holding the foreign key.
    #[getter]
    fn right(&self) -> &str {
        &self.inner.right
    }

    /// Slot on the right star whose value = left's ``asset360_uri``.
    #[getter]
    fn right_slot(&self) -> &str {
        &self.inner.right_slot
    }

    /// The inline hops from the right record's root to ``right_slot``.
    ///
    /// Empty for a column of the record. Non-empty means the reference sits
    /// inside an inline structure -- ``["hasCoveredSection"]`` for
    /// ``?s :hasCoveredSection ?cs . ?cs :belongsToTrack ?t`` -- and a
    /// renderer has to walk into ``object_data`` rather than compare a
    /// column; ``object_data->>'belongsToTrack'`` names a column the record
    /// does not have and matches nothing.
    #[getter]
    fn right_path(&self) -> Vec<String> {
        self.inner.right_path.clone()
    }

    /// Whether ``right_slot`` holds a *collection* of identifiers.
    ///
    /// A renderer that ignores this emits ``object_data->>'slot' = uri``,
    /// which compares the array's own text and matches nothing — an empty
    /// join, with no error to distinguish it from "no such data".
    #[getter]
    fn right_multivalued(&self) -> bool {
        self.inner.right_multivalued
    }

    /// Join type: ``"inner"``, ``"left"`` or ``"anti"``.
    #[getter]
    fn join_type(&self) -> &str {
        match self.inner.join_type {
            crate::sparql_scoper::JoinType::Inner => "inner",
            crate::sparql_scoper::JoinType::Left => "left",
            crate::sparql_scoper::JoinType::Anti => "anti",
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "JoinEdge(left={:?}, right={:?}, path={:?}, slot={:?}, multivalued={:?}, type={:?})",
            self.inner.left,
            self.inner.right,
            self.inner.right_path,
            self.inner.right_slot,
            self.inner.right_multivalued,
            self.join_type()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One node in the query plan algebra tree.
///
/// Today only two kinds are produced: ``"bgp"`` (a Basic Graph Pattern
/// — a group of stars with inner joins) and ``"left_join"`` (SPARQL
/// ``OPTIONAL``: left-join semantics). Future SPARQL constructs
/// (``UNION``, ``MINUS``, ``NOT EXISTS``, property paths) will be
/// added as new kinds — Python consumers MUST pattern-match on
/// ``kind`` and raise ``ValueError("unsupported_plan_node: <kind>")``
/// for anything unknown, so that older clients fail loudly rather
/// than silently miscomputing.
pub struct PlanNode {
    inner: crate::sparql_scoper::PlanNode,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PlanNode {
    /// Node kind discriminator: ``"bgp"`` or ``"left_join"``.
    #[getter]
    fn kind(&self) -> &str {
        match &self.inner {
            crate::sparql_scoper::PlanNode::Bgp { .. } => "bgp",
            crate::sparql_scoper::PlanNode::LeftJoin { .. } => "left_join",
        }
    }

    /// For ``kind=="bgp"``: the stars in this basic graph pattern.
    /// For ``kind=="left_join"``: an empty list (use ``.left``/``.right``).
    #[getter]
    fn stars(&self) -> Vec<Star> {
        match &self.inner {
            crate::sparql_scoper::PlanNode::Bgp { stars, .. } => {
                stars.iter().map(|s| Star { inner: s.clone() }).collect()
            }
            crate::sparql_scoper::PlanNode::LeftJoin { .. } => Vec::new(),
        }
    }

    /// For ``kind=="bgp"``: the join edges in this basic graph
    /// pattern. For ``kind=="left_join"``: an empty list.
    #[getter]
    fn joins(&self) -> Vec<JoinEdge> {
        match &self.inner {
            crate::sparql_scoper::PlanNode::Bgp { joins, .. } => joins
                .iter()
                .map(|j| JoinEdge { inner: j.clone() })
                .collect(),
            crate::sparql_scoper::PlanNode::LeftJoin { .. } => Vec::new(),
        }
    }

    /// For ``kind=="left_join"``: the left (mandatory) sub-plan.
    /// For ``kind=="bgp"``: returns ``None``.
    #[getter]
    fn left(&self) -> Option<PlanNode> {
        match &self.inner {
            crate::sparql_scoper::PlanNode::LeftJoin { left, .. } => Some(PlanNode {
                inner: (**left).clone(),
            }),
            _ => None,
        }
    }

    /// For ``kind=="left_join"``: the right (optional) sub-plan.
    /// For ``kind=="bgp"``: returns ``None``.
    #[getter]
    fn right(&self) -> Option<PlanNode> {
        match &self.inner {
            crate::sparql_scoper::PlanNode::LeftJoin { right, .. } => Some(PlanNode {
                inner: (**right).clone(),
            }),
            _ => None,
        }
    }

    fn __repr__(&self) -> String {
        format!("PlanNode(kind={:?})", self.kind())
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// Structured plan for fetching data from PostgreSQL.
///
/// Shaped as an algebra tree rooted at :class:`PlanNode`. Legacy flat
/// accessors ``.stars`` and ``.joins`` walk the tree and return all
/// stars / joins pre-order for call-sites that don't need the tree
/// structure.
pub struct QueryPlan {
    root: PlanNode,
    sql_limit: Option<usize>,
    path_bindings: HashMap<String, (String, Vec<String>, bool)>,
    inexact_reason: Option<&'static str>,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
impl From<crate::sparql_scoper::QueryPlan> for QueryPlan {
    /// One conversion for both entry points. ``sparql_scope`` and a pushdown
    /// verdict's ``.plan`` were building this by hand, fifty lines apart, and
    /// an exactness field set in one place and forgotten in the other is a plan
    /// that claims to describe a query it does not.
    fn from(plan: crate::sparql_scoper::QueryPlan) -> Self {
        QueryPlan {
            root: PlanNode { inner: plan.root },
            sql_limit: plan.sql_limit,
            path_bindings: plan
                .path_bindings
                .into_iter()
                .map(|(var, binding)| {
                    (var, (binding.star_var, binding.slot_path, binding.optional))
                })
                .collect(),
            inexact_reason: plan.inexact.map(|cause| cause.as_str()),
        }
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl QueryPlan {
    /// Variables reached by walking into a star's nested structures, as
    /// ``{variable: (star_variable, [slot, ...], optional)}``.
    ///
    /// ``?s :location ?l . ?l :longitude ?v`` binds ``?v`` two slots down from
    /// ``?s``, which no star can describe — ``?l`` has no ``rdf:type`` and is
    /// part of ``?s``'s JSON rather than an object of its own. Read the value
    /// with ``object_data->'location'->>'longitude'``.
    ///
    /// Only scalar leaves appear. A variable standing for the nested structure
    /// itself serialises as a blank node, which nothing can reproduce, so it is
    /// traversable but never a value.
    ///
    /// The third element is whether any hop of the path was introduced inside
    /// an ``OPTIONAL``. It is load-bearing: a required and an optional nested
    /// read follow the same slots and have different answers — required
    /// excludes the records that lack the value, optional keeps them with the
    /// variable unbound — so a consumer that renders both the same way answers
    /// one of the two questions wrongly.
    #[getter]
    fn path_bindings(&self) -> HashMap<String, (String, Vec<String>, bool)> {
        self.path_bindings.clone()
    }

    /// Whether this plan describes the query *completely*.
    ///
    /// Extraction is deliberately lossy in the safe direction: a constraint
    /// that cannot be expressed is dropped, the fetch widens, and oxigraph
    /// re-applies the real query to what came back. ``False`` means something
    /// was dropped — a ``FILTER`` this cannot express, a triple whose subject
    /// is not a scoped class, a sub-``SELECT``, a ``FILTER`` inside
    /// ``OPTIONAL``.
    ///
    /// A consumer that only needs a superset (fetch objects, let oxigraph
    /// answer) may ignore this. A consumer that answers *from* the plan must
    /// refuse when it is ``False``, or it answers a weaker question and reports
    /// a plausible wrong number.
    #[getter]
    fn exact(&self) -> bool {
        self.inexact_reason.is_none()
    }

    /// Why the plan is not exact, or ``None`` when it is.
    ///
    /// One of :func:`sparql_inexact_reasons`, which is served from the
    /// planner's own set rather than restated here — restating it is how this
    /// docstring came to advertise two causes that could not occur and, later,
    /// to omit one that could.
    ///
    /// Treat an unrecognised value as inexact rather than ignoring it: the set
    /// grows as more ways of dropping part of a query are found, and a new one
    /// means the plan describes less than the query.
    ///
    /// Recorded at the point the planner dropped something, so this names a
    /// real cause rather than an inference about what survived.
    #[getter]
    fn inexact_reason(&self) -> Option<&'static str> {
        self.inexact_reason
    }

    /// Root of the algebra tree.
    #[getter]
    fn root(&self) -> PlanNode {
        self.root.clone()
    }

    /// All stars (type-scoped subject groups) in the query, flattened
    /// from the algebra tree in pre-order. Legacy accessor.
    #[getter]
    fn stars(&self) -> Vec<Star> {
        self.root
            .inner
            .all_stars()
            .into_iter()
            .map(|s| Star { inner: s.clone() })
            .collect()
    }

    /// All join edges in the query, flattened from the algebra tree
    /// in pre-order. Legacy accessor.
    #[getter]
    fn joins(&self) -> Vec<JoinEdge> {
        self.root
            .inner
            .all_joins()
            .into_iter()
            .map(|j| JoinEdge { inner: j.clone() })
            .collect()
    }

    /// How many rows the object fetch may be limited to: the query's
    /// ``LIMIT``, and only when it carries no ``OFFSET``.
    ///
    /// An offset is a position in a sequence the fetch and the engine do not
    /// share, so no bound covers it and a paged query is fetched whole and
    /// paged by the engine.
    ///
    /// ``None`` means no limit may be pushed — several classes, a join, an
    /// OPTIONAL, a modifier that must see every solution first, or a plan that
    /// does not describe the whole query (see ``exact``).
    #[getter]
    fn sql_limit(&self) -> Option<usize> {
        self.sql_limit
    }

    fn __repr__(&self) -> String {
        format!(
            "QueryPlan(root={:?}, limit={:?}, inexact_reason={:?})",
            self.root.kind(),
            self.sql_limit,
            self.inexact_reason
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One projected value in a pushdown solution: which slot of which star it
/// reads, and where that sits in the schema.
///
/// Result columns are addressed by *position* in
/// :attr:`PushdownSolution.bindings`, never by SPARQL variable name — those
/// come from the request, and unquoted SQL identifiers case-fold and truncate
/// at 63 bytes, so two distinct variables could silently collide into one
/// column. ``var`` is for labelling the response only.
pub struct PushdownBinding {
    inner: crate::sparql_pushdown::BindingSpec,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PushdownBinding {
    /// SPARQL variable name (without ``?``) — the result column label.
    #[getter]
    fn var(&self) -> &str {
        &self.inner.var
    }

    /// The star's variable, which the SQL builder maps to a table alias.
    #[getter]
    fn star_var(&self) -> &str {
        &self.inner.star_var
    }

    /// Slot path from the object root to the value. Empty means the object's
    /// own IRI (the indexed ``asset360_uri`` column, not JSONB).
    #[getter]
    fn slot_path(&self) -> Vec<String> {
        self.inner.slot_path.clone()
    }

    /// Class IRI this binding's slot path is resolved against — the schema
    /// position to ask for a term descriptor.
    #[getter]
    fn class_uri(&self) -> &str {
        &self.inner.class_uri
    }

    /// How each step of ``slot_path`` is stored: ``"single"``, ``"list"`` or
    /// ``"mapping"``, one entry per step.
    ///
    /// RDF gives one triple per element of a collection, so a query over a
    /// multivalued slot has one solution per element. A consumer must unnest
    /// those (``jsonb_array_elements`` for a list, ``jsonb_each`` for a
    /// mapping, whose keys are not part of the graph) or the counts come out as
    /// one per record. Any hop along a path may be a collection, and each one
    /// multiplies the rows.
    #[getter]
    fn containers(&self) -> Vec<&'static str> {
        self.inner
            .containers
            .iter()
            .map(|container| container.as_str())
            .collect()
    }

    /// The relation this column is read from, by alias, when it is a column
    /// of a derived table (a ``"relation"`` operator) rather than of a star:
    /// ``star_var`` is then that alias and ``slot_path`` the one column name,
    /// and the renderer reads ``<alias>.<column>``. ``None`` for a star's
    /// own column, which is every binding that existed before relations did.
    #[getter]
    fn relation(&self) -> Option<String> {
        self.inner.relation.clone()
    }

    /// ``True`` when the column is an inlined element's *occurrence
    /// identifier* rather than a value: the holder's identity concatenated
    /// with one hop per collection step of ``slot_path`` (a JSON pointer
    /// composed from each lateral's ordinal, or a mapping's key). It is
    /// representable -- a relation exports it, a join compares it, a
    /// ``GROUP BY`` groups by it -- and never serialisable; ``term_kind`` is
    /// a placeholder for it and a renderer must not emit it as an answer.
    #[getter]
    fn occurrence(&self) -> bool {
        self.inner.occurrence
    }

    /// ``True`` when the column is a left join's *match witness*: render
    /// ``CASE WHEN <column> IS NULL THEN NULL ELSE 'true' END`` over the
    /// column the binding otherwise names (a relation column, a star's
    /// identity, a constant's key column) -- ``true`` exactly where that
    /// join's right side matched. Its term is ``xsd:boolean``.
    #[getter]
    fn witness(&self) -> bool {
        self.inner.witness
    }

    /// ``True`` when the column is the star's *direct type*: render the
    /// star's ``asset_type`` column, as an IRI. ``slot_path`` is empty.
    #[getter]
    fn direct_type(&self) -> bool {
        self.inner.direct_type
    }

    /// The expression a **computed** column evaluates, or ``None`` for every
    /// column that is read.
    ///
    /// A ``BIND`` of ``STR``/``STRAFTER``/``STRBEFORE`` over a plain string
    /// column or a subject IRI that the plan runs in SQL. When set, the
    /// binding's own ``star_var``, ``slot_path`` and ``class_uri`` are empty
    /// placeholders -- a renderer must test this *before* it resolves
    /// ``star_var`` to a table alias, and render the leaves of the tree through
    /// their own bindings. ``term_kind`` is ``"literal"`` with no datatype and
    /// no language: a simple literal, on a match and on a miss alike.
    #[getter]
    fn computed(&self) -> Option<PushdownComputed> {
        self.inner
            .computed
            .clone()
            .map(|inner| PushdownComputed { inner })
    }

    /// ``True`` when the slot's values are numbers.
    ///
    /// The renderer needs this twice over: a numeric column is cast before
    /// aggregation, while a text column must be compared and sorted under
    /// ``COLLATE "C"`` — SPARQL orders simple literals by Unicode codepoint,
    /// which the database's default collation does not.
    ///
    /// Resolved from the datatype the schema derives (so a custom type with
    /// ``typeof: integer`` counts), not from the range's spelling.
    #[getter]
    fn numeric(&self) -> bool {
        self.inner.descriptor.numeric
    }

    /// How this column's stored text becomes an RDF term: ``"iri"``,
    /// ``"literal"`` or ``"enum_iri"``.
    ///
    /// An unrecognised value must be rejected rather than guessed — it means
    /// the analyser knows a term shape this serialiser does not, and guessing
    /// would answer differently from the oxigraph route.
    #[getter]
    fn term_kind(&self) -> &'static str {
        use crate::sparql_terms::TermKind;
        match self.inner.descriptor.kind {
            TermKind::Iri => "iri",
            TermKind::Literal => "literal",
            TermKind::EnumIri => "enum_iri",
        }
    }

    /// Datatype IRI for a typed literal, or ``None`` for a plain one.
    #[getter]
    fn datatype(&self) -> Option<String> {
        self.inner.descriptor.datatype.clone()
    }

    /// Language tag, mutually exclusive with ``datatype`` per RDF.
    #[getter]
    fn lang(&self) -> Option<String> {
        self.inner.descriptor.lang.clone()
    }

    /// For ``term_kind == "enum_iri"``: stored value → IRI. A value absent
    /// from this map has no ``meaning`` in the schema and stays a literal,
    /// which is what the turtle writer does.
    #[getter]
    fn enum_map(&self) -> HashMap<String, String> {
        self.inner.descriptor.enum_map.iter().cloned().collect()
    }

    fn __repr__(&self) -> String {
        format!(
            "PushdownBinding(var={:?}, slot_path={:?}, term_kind={:?})",
            self.inner.var,
            self.inner.slot_path,
            self.term_kind()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// A string expression a statement computes over columns it reads: a tree of
/// ``function`` nodes whose leaves are ``"column"`` nodes.
///
/// ``"column"`` is a leaf: ``column`` is an ordinary binding (a plain string
/// slot, or -- ``slot_path`` empty -- a star's subject IRI), rendered exactly
/// as any binding of that star would be. ``"STRAFTER"`` and ``"STRBEFORE"``
/// have one argument in ``args`` and the constant needle in ``text``. ``STR``
/// is erased: both leaf kinds are text already.
///
/// Semantics, with ``x`` the argument and ``n`` the needle (spareval's):
/// ``STRAFTER`` is ``''`` when ``n`` does not occur in ``x`` and otherwise the
/// text after its first occurrence; ``STRBEFORE`` is ``''`` and the text
/// before it. An empty ``n`` occurs at the start. A ``NULL`` ``x`` (unbound)
/// gives ``NULL`` (unbound), never ``''``. Positions are code points. ``text``
/// is a constant of the query and must be bound as a parameter. An unknown
/// ``function`` must be refused, not guessed.
pub struct PushdownComputed {
    inner: crate::sparql_pushdown::Computed,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PushdownComputed {
    /// ``"column"``, ``"STRAFTER"`` or ``"STRBEFORE"``.
    #[getter]
    fn function(&self) -> &'static str {
        self.inner.function()
    }

    /// The argument of a function (one entry); empty for a ``"column"``.
    #[getter]
    fn args(&self) -> Vec<PushdownComputed> {
        use crate::sparql_pushdown::Computed;
        match &self.inner {
            Computed::Column(_) => Vec::new(),
            Computed::StrAfter(arg, _) | Computed::StrBefore(arg, _) => vec![PushdownComputed {
                inner: arg.as_ref().clone(),
            }],
        }
    }

    /// For ``"column"``: the binding the leaf reads.
    #[getter]
    fn column(&self) -> Option<PushdownBinding> {
        use crate::sparql_pushdown::Computed;
        match &self.inner {
            Computed::Column(spec) => Some(PushdownBinding {
                inner: spec.as_ref().clone(),
            }),
            _ => None,
        }
    }

    /// For ``"STRAFTER"`` and ``"STRBEFORE"``: the needle, a simple string
    /// constant containing no NUL.
    #[getter]
    fn text(&self) -> Option<String> {
        use crate::sparql_pushdown::Computed;
        match &self.inner {
            Computed::StrAfter(_, needle) | Computed::StrBefore(_, needle) => Some(needle.clone()),
            Computed::Column(_) => None,
        }
    }

    fn __repr__(&self) -> String {
        self.inner.render()
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One aggregate in the SELECT list.
pub struct PushdownMeasure {
    inner: crate::sparql_pushdown::MeasureSpec,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PushdownMeasure {
    /// The result variable (the ``AS`` name), used to label the column.
    #[getter]
    fn var(&self) -> &str {
        &self.inner.var
    }

    /// One of ``"count"``, ``"sum"``, ``"avg"``, ``"min"``, ``"max"``.
    /// Unknown values MUST be rejected rather than guessed: a new aggregate
    /// appearing here means the Rust side supports something this Python
    /// does not yet render.
    #[getter]
    fn func(&self) -> &str {
        use crate::sparql_pushdown::Measure;
        match self.inner.func {
            Measure::Count { .. } => "count",
            Measure::Sum { .. } => "sum",
            Measure::Avg { .. } => "avg",
            Measure::Min { .. } => "min",
            Measure::Max { .. } => "max",
        }
    }

    /// Index into ``bindings`` of the aggregated value, or ``None`` for
    /// ``COUNT(*)`` — which counts solutions and has no argument.
    #[getter]
    fn arg(&self) -> Option<usize> {
        use crate::sparql_pushdown::Measure;
        match self.inner.func {
            Measure::Count { arg, .. } => arg,
            Measure::Sum { arg, .. }
            | Measure::Avg { arg, .. }
            | Measure::Min { arg }
            | Measure::Max { arg } => Some(arg),
        }
    }

    /// ``True`` for ``COUNT(DISTINCT ...)``, ``SUM(DISTINCT ...)`` and
    /// ``AVG(DISTINCT ...)``.
    ///
    /// Always ``False`` for ``MIN`` and ``MAX``, where it is a no-op: the
    /// extreme of a multiset is the extreme of its distinct values.
    #[getter]
    fn distinct(&self) -> bool {
        use crate::sparql_pushdown::Measure;
        matches!(
            self.inner.func,
            Measure::Count { distinct: true, .. }
                | Measure::Sum { distinct: true, .. }
                | Measure::Avg { distinct: true, .. }
        )
    }

    fn __repr__(&self) -> String {
        format!(
            "PushdownMeasure(var={:?}, func={:?})",
            self.inner.var,
            self.func()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One ``HAVING`` comparison: a column of the grouped result against a
/// constant.
///
/// ``kind`` and ``index`` address that column exactly as ``PushdownOrder``
/// does — so a term over an aggregate names the *same* measure the projection
/// computes, and the renderer emits one expression for both rather than
/// deriving the aggregate twice.
///
/// The terms are a conjunction: every one must hold.
pub struct PushdownHaving {
    inner: crate::sparql_pushdown::HavingTerm,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PushdownHaving {
    /// ``"binding"`` for a group key, ``"measure"`` for an aggregate.
    #[getter]
    fn kind(&self) -> &str {
        use crate::sparql_pushdown::OrderKey;
        match self.inner.key {
            OrderKey::Binding(_) => "binding",
            OrderKey::Measure(_) => "measure",
        }
    }

    /// Index into ``bindings`` or ``measures``, per ``kind``.
    #[getter]
    fn index(&self) -> usize {
        use crate::sparql_pushdown::OrderKey;
        match self.inner.key {
            OrderKey::Binding(i) | OrderKey::Measure(i) => i,
        }
    }

    /// What the value must satisfy — the same vocabulary a pushed ``FILTER``
    /// uses, so a ``HAVING`` and a ``WHERE`` are rendered by one notion of
    /// what SQL can compare.
    #[getter]
    fn condition(&self) -> FilterCondition {
        FilterCondition::from_rust(&self.inner.condition)
    }

    /// Whether the comparison is numeric rather than textual.
    ///
    /// A property of the *result*, not of any column: a count is an integer
    /// whatever it counted, while ``MIN``/``MAX`` carry the term of the column
    /// they read. Ignoring it compares a count as text, where ``'9' > '10'``.
    #[getter]
    fn numeric(&self) -> bool {
        self.inner.numeric
    }

    fn __repr__(&self) -> String {
        format!(
            "PushdownHaving(kind={:?}, index={}, numeric={})",
            self.kind(),
            self.index(),
            self.numeric()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One ``ORDER BY`` term.
///
/// ``kind`` says whether it sorts on a projected value or on an aggregate
/// result, which decides whether the SQL builder can place it inside the
/// binding subquery or must apply it outside the grouping.
pub struct PushdownOrder {
    inner: crate::sparql_pushdown::OrderTerm,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PushdownOrder {
    /// ``"binding"`` or ``"measure"``.
    #[getter]
    fn kind(&self) -> &str {
        use crate::sparql_pushdown::OrderKey;
        match self.inner.key {
            OrderKey::Binding(_) => "binding",
            OrderKey::Measure(_) => "measure",
        }
    }

    /// Index into ``bindings`` or ``measures``, per ``kind``.
    #[getter]
    fn index(&self) -> usize {
        use crate::sparql_pushdown::OrderKey;
        match self.inner.key {
            OrderKey::Binding(i) | OrderKey::Measure(i) => i,
        }
    }

    /// ``True`` for ``DESC``.
    ///
    /// Note for the renderer: SPARQL sorts unbound *before* every bound value
    /// ascending, where Postgres defaults to NULLS LAST for ASC — so the
    /// generated SQL must say ``NULLS FIRST`` / ``NULLS LAST`` explicitly.
    #[getter]
    fn desc(&self) -> bool {
        self.inner.desc
    }

    fn __repr__(&self) -> String {
        format!(
            "PushdownOrder(kind={:?}, index={}, desc={})",
            self.kind(),
            self.index(),
            self.inner.desc
        )
    }
}

/// The column *family* name a resolved [`crate::sparql_columns::BrokenOutColumn`]
/// crosses the PyO3 boundary as.
///
/// The one conversion point, so `PlanOp::broken_out_column` and
/// `FilterNode::broken_out_column` -- which read an *already-resolved*
/// `Option<BrokenOutColumn>` carried on the op or the leaf, never re-derive
/// one -- cannot drift apart on how they spell it.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
fn broken_out_column_name(
    resolved: Option<crate::sparql_columns::BrokenOutColumn>,
) -> Option<&'static str> {
    resolved.map(|column| column.as_str())
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "broken_out_column")]
/// Does `(class_uri, slot_path)` have an indexed physical column behind it?
///
/// The direct PyO3 wrapper around `sparql_columns::broken_out_column`, for a
/// consumer that has a real class URI in hand -- typically a ``"scan"``
/// operator's own ``class_uri``. Returns the column *family* name
/// (``"geometry"`` today), not a concrete column: which of several physical
/// columns is populated depends on facts this crate does not have, so the
/// consumer maps the family name to its own columns. A `Some` return means
/// "there is a column to consult", not "this row's column was populated from
/// this slot" -- see the Rust module's doc comment (`sparql_columns.rs`) for
/// why that second question is answered in SQL, not here.
///
/// `PlanOp.broken_out_column` and `FilterNode.broken_out_column` answer the
/// same question for a filter already reached through a plan; they read a
/// resolution the planner already made against the star's *real* class URI
/// at the point the operator was built, rather than calling this function
/// with a substitute. Call this function directly when a real class URI is
/// available from elsewhere and there is no plan operator to ask.
fn py_broken_out_column(class_uri: &str, slot_path: Vec<String>) -> Option<&'static str> {
    crate::sparql_columns::broken_out_column(class_uri, &slot_path).map(|column| column.as_str())
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One node of a [`PlanOp::filter_tree`]'s condition tree: a within-star
/// disjunction or conjunction, or the leaf condition at its bottom.
///
/// **A contract read across a repo boundary.** `kind` is one of ``"all"``,
/// ``"any"``, ``"not"`` or ``"leaf"``. A consumer that meets a `kind` it does
/// not recognise, or a `"not"` it does not know how to render (see below),
/// must refuse the **entire** `"filter_tree"` operator that contains this
/// node -- never just this node or its subtree. `All` and `Any` are both
/// monotone in their branches, so *dropping a conjunct* of `All` only widens
/// the answer (safe on a narrowing fetch), but *dropping a branch* of `Any`
/// narrows it to the remaining branches, which answers a different question.
/// One rule that is safe for both connectives -- drop the whole operator --
/// is simpler than a rule that has to know which connective it is inside,
/// and it is the rule this contract asks for.
///
/// **`"not"` is representable and produced by nothing today.** It is kept in
/// the vocabulary anyway, and exposed here rather than folded away, because
/// the guard a consumer runs against an unknown plan operator *kind*
/// (`filter_tree` itself) cannot see inside the tree: a `Not` node arriving
/// later would land inside an already-known `"filter_tree"` kind, past that
/// guard, unless the tree's own node kinds are checked too. A consumer must
/// decline the statement outright on a `"not"` rather than ever render a bare
/// SQL `NOT` -- SQL's three-valued logic makes `NOT (col = 'x')` *unknown*
/// rather than true where `col` is `NULL`, which drops exactly the rows a
/// narrowing fetch has to keep, and a renderer looking at a bare `"not"` node
/// has no way to know it owes that `IS NOT NULL` debt the way
/// [`FilterCondition`]'s ``"ne"`` does explicitly.
///
/// ``children`` is empty on a ``"leaf"``; ``slot_path``, ``condition``,
/// ``reading`` and ``numeric`` are ``None`` (or empty) on every other kind.
pub struct FilterNode {
    inner: crate::sparql_refine::ConditionTree,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl FilterNode {
    /// ``"all"`` (conjunction), ``"any"`` (disjunction), ``"not"`` (negation
    /// -- see the class docstring for why a consumer must refuse it) or
    /// ``"leaf"`` (one condition).
    #[getter]
    fn kind(&self) -> &'static str {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::All(_) => "all",
            ConditionTree::Any(_) => "any",
            ConditionTree::Not(_) => "not",
            ConditionTree::Leaf(_) => "leaf",
        }
    }

    /// The branches: every branch of an ``"all"``/``"any"``, the single
    /// wrapped node of a ``"not"``, or an empty list for a ``"leaf"``.
    #[getter]
    fn children(&self) -> Vec<FilterNode> {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::All(branches) | ConditionTree::Any(branches) => branches
                .iter()
                .map(|branch| FilterNode {
                    inner: branch.clone(),
                })
                .collect(),
            ConditionTree::Not(inner) => vec![FilterNode {
                inner: (**inner).clone(),
            }],
            ConditionTree::Leaf(_) => Vec::new(),
        }
    }

    /// For ``"leaf"``: the path from the record root to the value, same
    /// meaning as [`PlanOp::slot_path`].
    #[getter]
    fn slot_path(&self) -> Vec<String> {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::Leaf(leaf) => leaf.condition.slot_path.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"leaf"``: what the value must satisfy.
    #[getter]
    fn condition(&self) -> Option<FilterCondition> {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::Leaf(leaf) => {
                Some(FilterCondition::from_rust(&leaf.condition.condition))
            }
            _ => None,
        }
    }

    /// For ``"leaf"``: which value at ``slot_path`` the condition holds of,
    /// same meaning and same vocabulary (``"column"`` / ``"any_element"`` /
    /// ``"bound_element"``) as [`PlanOp::reading`].
    #[getter]
    fn reading(&self) -> Option<&'static str> {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::Leaf(leaf) => Some(leaf.condition.reading.as_str()),
            _ => None,
        }
    }

    /// For ``"leaf"``: whether the value compares as a number rather than as
    /// text, same meaning as [`PlanOp::numeric`]. Carried per leaf rather than
    /// once for the whole tree: `?nm = "BX517" || ?len > 10` is one operator
    /// whose two branches disagree about it.
    #[getter]
    fn numeric(&self) -> bool {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::Leaf(leaf) => leaf.numeric,
            _ => false,
        }
    }

    /// For ``"leaf"``: the broken-out-column family name, same meaning as
    /// [`PlanOp::broken_out_column`].
    ///
    /// Reads a resolution [`Expr::to_sql_tree`] already made against the
    /// leaf's *real* class URI (`tree_shape_unchecked`'s `class_of_star`
    /// lookup, the same map `numeric` is resolved from) -- it is not
    /// re-derived here from `star_var` or anything else on this leaf.
    #[getter]
    fn broken_out_column(&self) -> Option<&'static str> {
        use crate::sparql_refine::ConditionTree;
        match &self.inner {
            ConditionTree::Leaf(leaf) => broken_out_column_name(leaf.broken_out_column),
            _ => None,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "FilterNode(kind={:?}, children={})",
            self.kind(),
            self.children().len()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One column a join key names: a star's identity or slot, or a column of a
/// relation by alias.
pub struct JoinColumn {
    inner: crate::sparql_ops::ColumnRef,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl JoinColumn {
    /// The star variable (a table alias), or the relation alias when
    /// ``column`` is set.
    #[getter]
    fn source(&self) -> String {
        self.inner.source.clone()
    }

    /// The slot path on the star; empty for its identity (``asset360_uri``).
    /// For an ``"element"`` key it is the collection path whose unnested
    /// element's occurrence identifier is compared.
    #[getter]
    fn path(&self) -> Vec<String> {
        self.inner.path.clone()
    }

    /// The relation column's name, when ``source`` is a relation alias.
    #[getter]
    fn column(&self) -> Option<String> {
        self.inner.column.clone()
    }

    /// ``True`` when the column is the star's *direct type* (its
    /// ``asset_type``, an IRI) rather than its identity: both have an empty
    /// ``path``.
    #[getter]
    fn direct_type(&self) -> bool {
        self.inner.direct_type
    }

    /// How each step of ``path`` is stored (``"single"``, ``"list"`` or
    /// ``"mapping"``) when a ``"value"`` key's path crosses a collection --
    /// the key is then read off the unnested element's row, not the record's
    /// own column; empty for every other column.
    #[getter]
    fn containers(&self) -> Vec<&'static str> {
        self.inner
            .containers
            .iter()
            .map(crate::sparql_pushdown::Container::as_str)
            .collect()
    }

    fn __repr__(&self) -> String {
        format!(
            "JoinColumn(source={:?}, path={:?}, column={:?}, direct_type={}, containers={:?})",
            self.inner.source,
            self.inner.path,
            self.inner.column,
            self.inner.direct_type,
            self.inner.containers
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One column of a ``"constant"``: an inline table the statement joins.
pub struct ConstantColumn {
    inner: crate::sparql_ops::ConstantColumn,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl ConstantColumn {
    /// The variable, which is also the column's name in the table.
    #[getter]
    fn var(&self) -> String {
        self.inner.var.clone()
    }

    /// How a cell becomes an RDF term: ``"iri"``, ``"literal"`` or
    /// ``"enum_iri"`` (a key column compared with an enum slot holds that
    /// slot's stored codes).
    #[getter]
    fn term_kind(&self) -> &'static str {
        use crate::sparql_terms::TermKind;
        match self.inner.descriptor.kind {
            TermKind::Iri => "iri",
            TermKind::Literal => "literal",
            TermKind::EnumIri => "enum_iri",
        }
    }

    /// Datatype IRI for a typed literal column, or ``None``.
    #[getter]
    fn datatype(&self) -> Option<String> {
        self.inner.descriptor.datatype.clone()
    }

    /// Language tag of a language-tagged literal column, or ``None``.
    #[getter]
    fn lang(&self) -> Option<String> {
        self.inner.descriptor.lang.clone()
    }

    /// On the key column: ``"identity"``, ``"enum→code"`` or ``"lexical"``,
    /// the translation from a concept or literal to the other side's stored
    /// text. ``None`` on every other column.
    #[getter]
    fn key_translation(&self) -> Option<&'static str> {
        self.inner.key.as_ref().map(|key| key.translation.as_str())
    }

    fn __repr__(&self) -> String {
        format!(
            "ConstantColumn(var={:?}, term_kind={:?}, key={:?})",
            self.inner.var,
            self.term_kind(),
            self.key_translation()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One export of a ``"relation"``: what the outside reads of the derived
/// table, under the variable's name as the column's.
pub struct RelationColumn {
    inner: crate::sparql_ops::RelationColumn,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl RelationColumn {
    /// The variable, which is also the column's name in the derived table.
    #[getter]
    fn var(&self) -> String {
        self.inner.var.clone()
    }

    /// ``"identity"`` (a scanned record's ``asset360_uri``, under
    /// ``holder_star``), ``"slot"`` (a value the body's ``binding`` reads),
    /// ``"constant"`` (a column of an inline table in the body, read by the
    /// body's ``binding``, whose ``relation`` is the table's alias),
    /// ``"measure"`` (an aggregate under its own name in the body's
    /// grouping), ``"derived"`` (a string the body computes -- its
    /// projection carries a binding whose ``computed`` is set -- read by the
    /// outside as the derived table's column of that name) or ``"structure"`` (an inlined element's occurrence
    /// identifier, composed in the body from ``binding``'s hops).
    #[getter]
    fn kind(&self) -> &'static str {
        self.inner.kind.as_str()
    }

    /// For ``"structure"``: the star inside the body that holds the
    /// element, and the collection path from it (``holder_path``).
    #[getter]
    fn holder_star(&self) -> Option<String> {
        use crate::sparql_ops::ColumnKind;
        match &self.inner.kind {
            ColumnKind::Structure { holder_star, .. } => Some(holder_star.clone()),
            _ => None,
        }
    }

    /// For ``"structure"``: the collection path from ``holder_star`` to the
    /// element.
    #[getter]
    fn holder_path(&self) -> Vec<String> {
        use crate::sparql_ops::ColumnKind;
        match &self.inner.kind {
            ColumnKind::Structure { path, .. } => path.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"identity"`` and ``"structure"``: the class the column's record
    /// or element is of.
    #[getter]
    fn class_uri(&self) -> Option<String> {
        use crate::sparql_ops::ColumnKind;
        match &self.inner.kind {
            ColumnKind::Identity { class_uri } | ColumnKind::Structure { class_uri, .. } => {
                Some(class_uri.clone())
            }
            _ => None,
        }
    }

    /// For ``"slot"`` and ``"structure"``: the binding inside the body that
    /// reads the value, or whose hops compose the occurrence.
    #[getter]
    fn binding(&self) -> Option<PushdownBinding> {
        use crate::sparql_ops::ColumnKind;
        match &self.inner.kind {
            ColumnKind::Slot(binding)
            | ColumnKind::Structure { binding, .. }
            | ColumnKind::Constant(binding) => Some(PushdownBinding {
                inner: binding.clone(),
            }),
            _ => None,
        }
    }

    /// How the column's text becomes an RDF term, as ``term_kind`` on a
    /// binding: ``"iri"``, ``"literal"`` or ``"enum_iri"``; ``None`` for a
    /// structure, which is representable and never serialisable.
    #[getter]
    fn term_kind(&self) -> Option<&'static str> {
        use crate::sparql_terms::TermKind;
        self.inner
            .descriptor
            .as_ref()
            .map(|descriptor| match descriptor.kind {
                TermKind::Iri => "iri",
                TermKind::Literal => "literal",
                TermKind::EnumIri => "enum_iri",
            })
    }

    /// ``True`` when the column compares as a number.
    #[getter]
    fn numeric(&self) -> bool {
        self.inner
            .descriptor
            .as_ref()
            .is_some_and(|descriptor| descriptor.numeric)
    }

    /// Datatype IRI for a typed literal column, or ``None``.
    #[getter]
    fn datatype(&self) -> Option<String> {
        self.inner
            .descriptor
            .as_ref()
            .and_then(|descriptor| descriptor.datatype.clone())
    }

    /// ``True`` when the body binds the column in every row: a left join
    /// on the relation then reads ``NULL`` for an unmatched row and nothing
    /// else, which is what ``BOUND`` on the variable tests.
    #[getter]
    fn guaranteed(&self) -> bool {
        self.inner.guaranteed
    }

    fn __repr__(&self) -> String {
        format!(
            "RelationColumn(var={:?}, kind={:?})",
            self.inner.var,
            self.kind()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One operator of a database pass: a scan, a filter, a filter tree, a join,
/// an unnest, a grouping, a sort, a distinct, a slice, a projection, or a
/// relation.
///
/// Read ``kind`` first and refuse a value you do not know: skipping an operator
/// you cannot render answers a different question, which is the failure the
/// whole plan is shaped to prevent. The accessors for other kinds return
/// ``None`` or an empty list, so a renderer branches on ``kind`` and reads only
/// what belongs to it.
pub struct PlanOp {
    inner: crate::sparql_ops::OpNode,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PlanOp {
    /// ``"scan"``, ``"unnest"``, ``"filter"``, ``"filter_tree"``, ``"join"``,
    /// ``"union"``, ``"group"``, ``"sort"``, ``"distinct"``, ``"slice"``,
    /// ``"project"`` or ``"relation"``.
    ///
    /// ``"relation"`` is a derived table: a scope's body rendered as a
    /// statement of its own (``relation_body``, an operator list with its
    /// own alias space, rendered recursively) and joined by column under
    /// ``relation_alias``; ``relation_columns`` says what the outside may
    /// read of it. A renderer that does not recognise it must refuse the
    /// plan, and the contract version says so before it has to.
    ///
    /// ``"filter_tree"`` is a within-star condition whose shape is a tree
    /// rather than a conjunction -- what ``FILTER(A || B)`` lowers to. Its
    /// tree is read through ``filter_tree``, which returns a
    /// [`FilterNode`]. A renderer that does not recognise the ``"filter_tree"``
    /// kind must still refuse it rather than render what it can see of the
    /// other fields (the star and the enforcement without the condition would
    /// narrow to every record of the star) -- refusing an unknown kind is the
    /// designed outcome, which is why this is a kind of its own rather than a
    /// wider ``"filter"``.
    #[getter]
    fn kind(&self) -> &'static str {
        self.inner.op.kind()
    }

    /// Indices of the operators this one consumes. Always lower than this
    /// operator's own index, so a renderer can walk the list in order.
    #[getter]
    fn inputs(&self) -> Vec<usize> {
        self.inner.op.inputs()
    }

    /// Obligations this operator discharges. An operator that only narrows
    /// claims nothing — see ``enforcement``.
    #[getter]
    fn discharges(&self) -> Vec<usize> {
        self.inner.discharges.clone()
    }

    /// The star this operator works on, for the kinds that name one: scan,
    /// unnest, filter, filter tree.
    #[getter]
    fn star_var(&self) -> Option<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { star_var, .. }
            | Op::Unnest { star_var, .. }
            | Op::Filter { star_var, .. }
            // Every leaf of a tree names this same star -- that is the
            // boundary of what a tree may lift -- so the answer is as
            // definite here as for a single condition.
            | Op::FilterTree { star_var, .. } => Some(star_var.clone()),
            _ => None,
        }
    }

    /// For ``"scan"``: the class IRI to match against ``asset_type``.
    #[getter]
    fn class_uri(&self) -> Option<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { class_uri, .. } => Some(class_uri.clone()),
            _ => None,
        }
    }

    /// For ``"scan"``: records whose ``asset_type`` is one of these,
    /// canonical IRIs sorted -- ``class_uri`` and the classes whose records
    /// have it among their ``rdf:type`` under the plan's data inference, narrowed
    /// to the direct types the query fixed. Render
    /// ``asset_type = ANY(asset_types)``; one element is the plain
    /// ``asset_type = class_uri``.
    #[getter]
    fn asset_types(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { asset_types, .. } => asset_types.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"scan"``: values bound against the class's identifier slot, to be
    /// compared against the indexed ``asset360_uri`` column rather than the
    /// JSONB payload.
    #[getter]
    fn identifier_values(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan {
                identifier_values, ..
            } => identifier_values.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"scan"``: the variable bound to the record's direct type, or
    /// ``None``. Render ``asset_type AS <col>`` and answer it as an IRI
    /// (``asset_types`` already holds only the direct types the query allows).
    #[getter]
    fn direct_type(&self) -> Option<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { direct_type, .. } => direct_type.clone(),
            _ => None,
        }
    }

    /// For ``"scan"``: slots that must be present (``object_data ? 'slot'``).
    #[getter]
    fn required_slots(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { required_slots, .. } => required_slots.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"scan"``: slots that may be absent, so no existence check.
    #[getter]
    fn optional_slots(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { optional_slots, .. } => optional_slots.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"scan"``: nested reads that must find a value, as
    /// ``[(slot_path, containers), ...]`` with ``containers`` parallel to
    /// ``slot_path`` (``"single"``, ``"list"`` or ``"mapping"`` per step).
    ///
    /// ``required_slots`` restates the first hop of ``?s :superStructure ?c .
    /// ?c :hasMaterial ?v``; this restates the rest. **Not optional to
    /// read**: the fetch bound (a claim-free ``slice`` on this pass) rests on
    /// every fetched row yielding a solution, and a record whose structure
    /// lacks the value is a fetched row that yields none -- ``LIMIT 50``
    /// answered 38, silently, until the scan checked (issue #455, pepibru
    /// GitLab). Render every entry of one scan as **one** predicate over the
    /// record, so two leaves under one collection hop are required on the
    /// same element: ``jsonb_path_exists(object_data, '$."a"[*]."b" ? (@ !=
    /// null)')``, ``[*]`` at a list hop, ``.*`` at a mapping hop, and the
    /// leaf not JSON ``null`` because an explicit ``null`` emits no triple.
    ///
    /// Empty where the scoper restated nothing -- and where it *could not*
    /// restate a mandatory nested read, the pass carries no fetch bound at
    /// all, so a renderer never sees a bound whose premise is missing.
    #[getter]
    fn required_paths(&self) -> Vec<(Vec<String>, Vec<&'static str>)> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { required_paths, .. } => required_paths
                .iter()
                .map(|path| {
                    (
                        path.slot_path.clone(),
                        path.containers.iter().map(|c| c.as_str()).collect(),
                    )
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// What the fetch must retrieve for a scan's records.
    ///
    /// ``None`` means the whole stored record — the answer for every shape
    /// whose reachable slots the planner could not enumerate, and for every
    /// node that is not a scan. A list means those top-level slots and nothing
    /// else; the identifier and the type designator are always in it.
    ///
    /// A renderer that does not read this getter fetches whole records, which
    /// is what it did before the field existed. That is the direction the
    /// default has to point: projecting away a slot the query can still reach
    /// answers with missing rows and no error.
    #[getter]
    fn retrieval(&self) -> Option<Vec<String>> {
        match &self.inner.op {
            crate::sparql_ops::Op::Scan { retrieval, .. } => {
                retrieval.slots().map(|slots| slots.to_vec())
            }
            _ => None,
        }
    }

    /// For ``"scan"``: whether the star appears only inside ``OPTIONAL``, so
    /// its conditions must tolerate a row the join did not match. Rendering it
    /// as required drops rows the query keeps.
    #[getter]
    fn is_optional(&self) -> bool {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Scan { is_optional, .. } => *is_optional,
            _ => false,
        }
    }

    /// For ``"filter"``: whether the value compares as a number rather than as
    /// text. Comparing a number as text makes ``'9' >= '10'`` true.
    #[getter]
    fn numeric(&self) -> bool {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter { numeric, .. } => *numeric,
            _ => false,
        }
    }

    /// For ``"filter"`` and ``"unnest"``: the path from the record root to the
    /// value. One element is a column; more walks into a nested structure.
    #[getter]
    fn slot_path(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter { slot_path, .. } | Op::Unnest { slot_path, .. } => slot_path.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"filter"``: what the value must satisfy.
    #[getter]
    fn condition(&self) -> Option<FilterCondition> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter { condition, .. } => Some(FilterCondition::from_rust(condition)),
            _ => None,
        }
    }

    /// For ``"filter_tree"``: the condition tree itself, as a [`FilterNode`].
    ///
    /// ``None`` for every other kind -- including ``"filter"``, whose single
    /// condition is read through ``condition`` instead.
    ///
    /// **A node kind this getter's caller does not recognise must be
    /// refused, not skipped.** `FilterNode.kind` can be ``"not"`` even though
    /// nothing in this crate produces one today (see [`ConditionTree`]'s doc
    /// comment on why the shape stays representable) -- a renderer meeting a
    /// ``"not"`` must decline the *whole* ``"filter_tree"`` operator. Do not
    /// implement or imply a rendering for it here: SQL's three-valued logic
    /// makes a bare ``NOT`` on a nullable column *unknown* rather than true
    /// where the column is absent, which drops exactly the rows a narrowing
    /// fetch has to keep, and there is no way to state the ``IS NOT NULL``
    /// debt from outside the node that owes it (compare
    /// [`FilterCondition`]'s ``"ne"``, which states that debt itself because
    /// it *is* the leaf).
    ///
    /// **On an unrenderable node anywhere in the tree, drop the entire
    /// ``"filter_tree"`` operator, never a subtree.** `All` and `Any` are
    /// both monotone in their branches: dropping a conjunct of `All` widens
    /// to a superset, which is safe on the narrowing fetch route, but
    /// dropping a branch of `Any` narrows to the remaining branches, which is
    /// a wrong answer -- rows the query keeps would be missing with no
    /// error. Since one shared rule ("drop the operator") is safe for both
    /// connectives and "drop the branch" is safe for only one of them, the
    /// uniform rule is the one to keep.
    #[getter]
    fn filter_tree(&self) -> Option<FilterNode> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::FilterTree { tree, .. } => Some(FilterNode {
                inner: tree.clone(),
            }),
            _ => None,
        }
    }

    /// For ``"filter"``: the column *family* name from the broken-out-column
    /// registry, if this filter's slot has one -- ``"geometry"`` today, see
    /// [`crate::sparql_columns::BrokenOutColumn`].
    ///
    /// ``None`` for every other kind, including ``"filter_tree"``: a tree's
    /// leaves can each name a different slot (``?nm = "BX517" || ?len > 10``
    /// is one operator whose branches disagree about far more than this), so
    /// there is no single answer to give for the operator as a whole. Ask
    /// each [`FilterNode`] leaf's own ``broken_out_column`` instead.
    ///
    /// A `Some` here means "there is a column to consult", not "this row's
    /// column came from this slot" -- see the registry's module doc for why
    /// that second question is answered in SQL, not here.
    ///
    /// Reads a resolution `push_filter` already made against the star's
    /// *real* class URI (`FilterFacts::class_uri`, the same value `numeric`
    /// is resolved from) at the point this operator was built -- not
    /// re-derived here from `star_var` or anything else on this node. An
    /// earlier draft of this getter did make that substitution; it was
    /// flagged in review as silently wrong the moment the registry grows a
    /// real per-class check, with no test able to catch it while the
    /// registry stays blind to the difference (see `sparql_columns.rs`'s
    /// module doc). Carrying the resolved answer, the way `reading`,
    /// `numeric` and `right_multivalued` already are, removes the
    /// possibility rather than documenting around it.
    #[getter]
    fn broken_out_column(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter {
                broken_out_column, ..
            } => broken_out_column_name(*broken_out_column),
            _ => None,
        }
    }

    /// For ``"filter"`` and ``"filter_tree"``: ``"enforces"`` when this operator decides the
    /// obligation, ``"narrows"`` when it only reduces rows and a later pass
    /// decides.
    ///
    /// A renderer may drop a ``"narrows"`` filter and still be correct — only
    /// slower. Dropping an ``"enforces"`` one answers a different question.
    #[getter]
    fn enforcement(&self) -> Option<&'static str> {
        use crate::sparql_ops::{Enforcement, Op};
        match &self.inner.op {
            Op::Filter { enforcement, .. } | Op::FilterTree { enforcement, .. } => {
                Some(match enforcement {
                    Enforcement::Enforces => "enforces",
                    Enforcement::Narrows => "narrows",
                })
            }
            _ => None,
        }
    }

    /// For ``"filter"``: which value at ``slot_path`` the condition holds of
    /// — ``"column"``, ``"any_element"`` or ``"bound_element"``.
    ///
    /// A renderer that ignores this renders a containment test as an equality
    /// on an array, which compares the array's text and matches nothing.
    ///
    /// * ``"column"`` — the column's own value: ``object_data->>'slot'``.
    /// * ``"any_element"`` — the array *contains* a value satisfying the
    ///   condition: ``EXISTS (SELECT 1 FROM
    ///   jsonb_array_elements_text(object_data->'slot') …)``. Matches a record
    ///   once however many values it holds.
    /// * ``"bound_element"`` — the element an ``unnest`` below bound, so the
    ///   condition selects rows rather than records.
    #[getter]
    fn reading(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter { reading, .. } => Some(reading.as_str()),
            _ => None,
        }
    }

    /// For ``"filter"`` and ``"filter_tree"``: whether the condition is on the *optional* side of a
    /// left join, so it must not eliminate an unmatched row.
    ///
    /// The single most common way a left-join translation is wrong: in a plain
    /// ``WHERE`` such a condition turns the left join into an inner one,
    /// silently, with a plausible smaller answer and no error. It belongs in
    /// the ``ON`` clause — or, as this renderer states the same thing, in a
    /// ``WHERE`` wrapped ``(… OR alias.asset360_uri IS NULL)``.
    ///
    /// Derivable from ``is_optional`` on the star's scan, and stated here for
    /// the reason ``numeric`` and ``reading`` are: a fact the renderer has to
    /// fetch from somewhere else is a fact it can forget to fetch.
    #[getter]
    fn optional_side(&self) -> bool {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Filter { optional_side, .. } | Op::FilterTree { optional_side, .. } => {
                *optional_side
            }
            _ => false,
        }
    }

    /// For ``"join"``: the slot on the right input whose value is the left
    /// row's ``asset360_uri``.
    #[getter]
    fn right_slot(&self) -> Option<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join { right_slot, .. } => Some(right_slot.clone()),
            _ => None,
        }
    }

    /// For ``"join"``: the inline hops from the right record's root to
    /// ``right_slot``. Empty for a column; see ``JoinEdge.right_path``.
    #[getter]
    fn right_path(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join { right_path, .. } => right_path.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"join"``: whether ``right_slot`` holds a *collection* of
    /// identifiers rather than one.
    ///
    /// The join's counterpart to ``reading`` on a filter, and the same failure
    /// mode: a renderer that ignores it writes
    /// ``right.object_data->>'slot' = left.asset360_uri``, which compares the
    /// array's own text — ``["…/Ports/1", "…/Ports/2"]`` — against an
    /// identifier and matches nothing. The join is then empty, with no error
    /// to tell a caller apart from "no such data". A collection needs a
    /// containment test instead.
    #[getter]
    fn right_multivalued(&self) -> bool {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join {
                right_multivalued, ..
            } => *right_multivalued,
            _ => false,
        }
    }

    /// For ``"join"``: the SPARQL variables the two sides bind, left first.
    /// A renderer needs them to reach the right table aliases; the input
    /// indices alone would have to be walked down to their scans.
    #[getter]
    fn join_stars(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join {
                left_star,
                right_star,
                ..
            } => vec![left_star.clone(), right_star.clone()],
            _ => Vec::new(),
        }
    }

    /// For ``"join"``: what the join is on. ``"reference"`` is the edge the
    /// flat fields (``join_stars``, ``right_slot``, ``right_path``,
    /// ``right_multivalued``) describe; ``"identity"`` and ``"element"``
    /// join two columns named by ``join_key_left`` / ``join_key_right``;
    /// ``"cross"`` joins every pair. A renderer reads this first: the flat
    /// fields are empty for any key but ``"reference"``.
    #[getter]
    fn join_key(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join { key, .. } => Some(key.as_str()),
            _ => None,
        }
    }

    /// For a ``"join"`` on ``"identity"``, ``"element"`` or ``"value"``: the
    /// left column, as [`JoinColumn`]. For ``"value"`` one side is a
    /// ``"constant"``'s key column (``source`` its alias, ``column`` the
    /// variable) and the other a star's identity (empty ``path``), a star's
    /// single-valued slot (``path`` the slot path, read as text:
    /// ``object_data #>> path``) or a relation column.
    #[getter]
    fn join_key_left(&self) -> Option<JoinColumn> {
        use crate::sparql_ops::{JoinKey, Op};
        match &self.inner.op {
            Op::Join {
                key:
                    JoinKey::Identity { left, .. }
                    | JoinKey::Element { left, .. }
                    | JoinKey::Value { left, .. },
                ..
            } => Some(JoinColumn {
                inner: left.clone(),
            }),
            _ => None,
        }
    }

    /// For a ``"join"`` on ``"identity"``, ``"element"`` or ``"value"``: the
    /// right column.
    #[getter]
    fn join_key_right(&self) -> Option<JoinColumn> {
        use crate::sparql_ops::{JoinKey, Op};
        match &self.inner.op {
            Op::Join {
                key:
                    JoinKey::Identity { right, .. }
                    | JoinKey::Element { right, .. }
                    | JoinKey::Value { right, .. },
                ..
            } => Some(JoinColumn {
                inner: right.clone(),
            }),
            _ => None,
        }
    }

    /// For a ``"join"`` on ``"reference"`` whose ``right_path`` crosses a
    /// collection: how the key is read -- ``"any_element"`` (the fetch's
    /// containment: some element holds the key) or ``"bound_element"`` (the
    /// statement's: the key is read off the element's own row, the lateral
    /// the statement already has). ``"column"`` when the path is empty. The
    /// two answer differently, and only one is the statement's.
    #[getter]
    fn right_reading(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join { right_reading, .. } => Some(right_reading.as_str()),
            _ => None,
        }
    }

    /// For ``"unnest"``: how the elements are deduplicated. ``"by_value"``
    /// for a scalar or IRI slot (a repeated value is one triple: ``SELECT
    /// DISTINCT e.value``), ``"by_occurrence"`` for an inlined structure
    /// (each element is its own blank node: ``WITH ORDINALITY`` and no
    /// ``DISTINCT``). A renderer that dedups a structure step counts one
    /// where the engine counts two.
    #[getter]
    fn dedup(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Unnest { dedup, .. } => Some(dedup.as_str()),
            _ => None,
        }
    }

    /// For ``"relation"`` and ``"constant"``: the alias the derived table is
    /// joined under.
    #[getter]
    fn relation_alias(&self) -> Option<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Relation { alias, .. } | Op::Constant { alias, .. } => Some(alias.clone()),
            _ => None,
        }
    }

    /// For ``"constant"``: one entry per column of the inline table, in
    /// column order -- the variable (also the column's name), how a cell
    /// becomes a term, and, on the key column, the translation that made
    /// its cells the other side's stored text.
    #[getter]
    fn constant_columns(&self) -> Vec<ConstantColumn> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Constant { columns, .. } => columns
                .iter()
                .map(|column| ConstantColumn {
                    inner: column.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"constant"``: every row, duplicates included (the table is a
    /// bag, never rendered under ``DISTINCT``), one stored text per column
    /// in ``constant_columns`` order; ``None`` is ``NULL``. Render as
    /// ``(VALUES (…), …) AS <alias>(<vars>)``, every cell ``text``; an
    /// empty list is a table with no rows.
    #[getter]
    fn constant_rows(&self) -> Vec<Vec<Option<String>>> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Constant { rows, .. } => rows.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"relation"``: the body's operators, a complete list of their
    /// own (indices are into this list, the root last), rendered as a
    /// statement in an alias space of its own.
    #[getter]
    fn relation_body(&self) -> Vec<PlanOp> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Relation { body, .. } => body
                .nodes
                .iter()
                .map(|node| PlanOp {
                    inner: node.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"relation"``: one entry per column the outside may read.
    #[getter]
    fn relation_columns(&self) -> Vec<RelationColumn> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Relation { columns, .. } => columns
                .iter()
                .map(|column| RelationColumn {
                    inner: column.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"join"``: ``"inner"``, ``"left"`` or ``"anti"``.
    #[getter]
    fn join_kind(&self) -> Option<&'static str> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Join { kind, .. } => Some(match kind {
                crate::sparql_scoper::JoinType::Inner => "inner",
                crate::sparql_scoper::JoinType::Left => "left",
                crate::sparql_scoper::JoinType::Anti => "anti",
            }),
            _ => None,
        }
    }

    /// For ``"group"``: one entry per projected value, addressed by position.
    ///
    /// For ``"project"``: the columns of an **ungrouped** statement that
    /// answers -- the projected variables first, in ``SELECT`` order, then
    /// the columns its ``sort`` names and the answer does not, every fan-out,
    /// and the identity of every star (the row's key, which is what makes
    /// its ``ORDER BY`` total and a page a partition). Empty for a projection
    /// above a grouping, whose ``"group"`` carries the columns, and for a
    /// fetch, which projects nothing.
    #[getter]
    fn bindings(&self) -> Vec<PushdownBinding> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Group { bindings, .. } | Op::Project { bindings, .. } => bindings
                .iter()
                .map(|inner| PushdownBinding {
                    inner: inner.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"group"``: indices into ``bindings`` that form the ``GROUP BY``.
    /// Empty means one row over the whole input, which is what SPARQL returns
    /// for a bare aggregate.
    #[getter]
    fn keys(&self) -> Vec<usize> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Group { keys, .. } => keys.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``"group"``: the aggregates.
    #[getter]
    fn measures(&self) -> Vec<PushdownMeasure> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Group { measures, .. } => measures
                .iter()
                .map(|inner| PushdownMeasure {
                    inner: inner.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"group"``: the conditions on the grouped rows — SQL ``HAVING``.
    ///
    /// On the grouping operator rather than as one of its own, because SQL has
    /// no operator there: a ``HAVING`` is a clause of the grouping, and its
    /// terms index that grouping's measures.
    #[getter]
    fn having(&self) -> Vec<PushdownHaving> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Group { having, .. } => having
                .iter()
                .map(|inner| PushdownHaving {
                    inner: inner.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"sort"``: the ordering terms, outermost first.
    #[getter]
    fn terms(&self) -> Vec<PushdownOrder> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Sort { terms, .. } => terms
                .iter()
                .map(|inner| PushdownOrder {
                    inner: inner.clone(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// For ``"slice"``: the row limit, or ``None`` for an offset with no limit.
    #[getter]
    fn limit(&self) -> Option<usize> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Slice { limit, .. } => *limit,
            _ => None,
        }
    }

    /// For ``"slice"``: rows to skip.
    #[getter]
    fn offset(&self) -> usize {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Slice { offset, .. } => *offset,
            _ => 0,
        }
    }

    /// For ``"project"``: the variables the query asked for, in ``SELECT``
    /// order. Anything absent is machinery — a variable that exists only to be
    /// grouped by, or an aggregate the parser named internally.
    #[getter]
    fn vars(&self) -> Vec<String> {
        use crate::sparql_ops::Op;
        match &self.inner.op {
            Op::Project { vars, .. } => vars.clone(),
            _ => Vec::new(),
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "PlanOp(kind={:?}, inputs={:?})",
            self.kind(),
            self.inner.op.inputs()
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// One step of an execution plan.
pub struct PlanPass {
    inner: crate::sparql_plan::Pass,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PlanPass {
    #[getter]
    fn id(&self) -> usize {
        self.inner.id
    }

    /// ``"sql"`` or ``"engine"``.
    ///
    /// Closed set: a consumer meeting a kind it does not know must refuse the
    /// plan rather than skip the pass, which would answer a different question
    /// than the one asked.
    #[getter]
    fn kind(&self) -> &'static str {
        match self.inner.kind {
            crate::sparql_plan::PassKind::Sql(_) => "sql",
            crate::sparql_plan::PassKind::Engine(_) => "engine",
        }
    }

    /// Ids of the passes whose solutions this one consumes.
    #[getter]
    fn inputs(&self) -> Vec<usize> {
        self.inner.inputs.clone()
    }

    /// Variables this pass binds.
    #[getter]
    fn emits(&self) -> Vec<String> {
        self.inner.emits.clone()
    }

    /// Ids of the obligations this pass enforces.
    #[getter]
    fn discharges(&self) -> Vec<usize> {
        self.inner.discharges.clone()
    }

    /// For ``kind == "sql"``: the pass as operators, in an order a renderer can
    /// walk front to back — every operator's inputs come before it.
    ///
    /// The only description of the pass. It carried a star decomposition and a
    /// solution spec as well until every consumer read the nodes; three
    /// descriptions of one pass is how a reader comes to use the stale one.
    #[getter]
    fn ops(&self) -> Vec<PlanOp> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Sql(sql) => sql
                .ops
                .nodes
                .iter()
                .map(|inner| PlanOp {
                    inner: inner.clone(),
                })
                .collect(),
            crate::sparql_plan::PassKind::Engine(_) => Vec::new(),
        }
    }

    /// For ``kind == "engine"``: what the engine reads. ``"records"``: the
    /// SQL pass fetched records, load them and re-run the whole query over
    /// them (``sparql_execute``). ``"solutions"``: the SQL pass is a
    /// statement whose rows are solutions over ``solution_vars``; the engine
    /// evaluates ``finish`` over those rows and the schema graph and loads
    /// no record (``sparql_finish``). ``None`` for an SQL pass. Closed set:
    /// refuse a value you do not know.
    #[getter]
    fn engine_input(&self) -> Option<&'static str> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Engine(engine) => Some(match engine.input {
                crate::sparql_plan::EngineInput::Records => "records",
                crate::sparql_plan::EngineInput::Solutions { .. } => "solutions",
            }),
            crate::sparql_plan::PassKind::Sql(_) => None,
        }
    }

    /// For ``engine_input == "solutions"``: the statement's columns, as the
    /// variables they bind, in the statement's projection order.
    #[getter]
    fn solution_vars(&self) -> Vec<String> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Engine(crate::sparql_plan::EnginePass {
                input: crate::sparql_plan::EngineInput::Solutions { vars, .. },
                ..
            }) => vars.clone(),
            _ => Vec::new(),
        }
    }

    /// For ``engine_input == "solutions"``: the variable ``sparql_finish``
    /// numbers the rows in, ``1..`` in the order they are handed over --
    /// the order the statement returned them, which a caller must keep.
    /// ``None`` when the finish needs no order.
    #[getter]
    fn ordinal(&self) -> Option<String> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Engine(crate::sparql_plan::EnginePass {
                input: crate::sparql_plan::EngineInput::Solutions { ordinal, .. },
                ..
            }) => ordinal.clone(),
            _ => None,
        }
    }

    /// For ``engine_input == "solutions"``: the engine region as the SPARQL
    /// query ``sparql_finish`` evaluates, written at plan time.
    #[getter]
    fn finish(&self) -> Option<String> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Engine(crate::sparql_plan::EnginePass {
                input: crate::sparql_plan::EngineInput::Solutions { finish, .. },
                ..
            }) => Some(finish.clone()),
            _ => None,
        }
    }

    /// For ``engine_input == "solutions"``: whether the finish answers
    /// exactly one row per statement row. Then the row cap applies to the
    /// statement itself; otherwise the answer may be smaller than the rows,
    /// so the statement is bounded by the cell budget and the cap applies to
    /// the finish's answer.
    #[getter]
    fn preserves_rows(&self) -> bool {
        matches!(
            &self.inner.kind,
            crate::sparql_plan::PassKind::Engine(crate::sparql_plan::EnginePass {
                input: crate::sparql_plan::EngineInput::Solutions {
                    preserves_rows: true,
                    ..
                },
                ..
            })
        )
    }

    /// For ``kind == "engine"``: why the engine is needed, as stable cause
    /// codes. Useful in a log line or an explain output — the reader wants to
    /// know what stopped SQL from answering alone.
    #[getter]
    fn causes(&self) -> Vec<String> {
        match &self.inner.kind {
            crate::sparql_plan::PassKind::Engine(engine) => engine
                .causes
                .iter()
                .map(|cause| cause.as_str().to_owned())
                .collect(),
            crate::sparql_plan::PassKind::Sql(_) => Vec::new(),
        }
    }

    fn __repr__(&self) -> String {
        format!("PlanPass(id={}, kind={:?})", self.inner.id, self.kind())
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(from_py_object)]
#[derive(Clone)]
/// What answering a query takes: the obligations it imposes, the passes that
/// discharge them, and anything left over.
///
/// One artifact from one parse. ``sparql_scope`` and ``sparql_pushdown``
/// each re-parse and answer a question this already contains.
pub struct ExecutionPlan {
    inner: crate::sparql_plan::ExecutionPlan,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl ExecutionPlan {
    /// Version of the plan shape. A consumer built against an older contract
    /// must refuse rather than interpret fields it may not understand.
    #[getter]
    fn contract(&self) -> u32 {
        self.inner.contract
    }

    /// Whether every obligation has a pass to enforce it.
    ///
    /// ``False`` means the plan answers a *different* question than the one
    /// asked, so the caller must refuse to run it.
    #[getter]
    fn is_accounted(&self) -> bool {
        self.inner.is_accounted()
    }

    /// Whether SQL answers the whole question, with no engine pass — what a
    /// consumer with no fallback (a stored question) has to ask.
    #[getter]
    fn sql_only(&self) -> bool {
        self.inner.sql_only()
    }

    /// The :class:`DatasetSpec` the plan was made for: the one it is run
    /// under (``sparql_execute_plan`` and ``sparql_finish`` read it from the
    /// plan, so nothing can run it under another).
    #[getter]
    fn dataset(&self) -> PyDatasetSpec {
        PyDatasetSpec {
            inner: self.inner.dataset.clone(),
        }
    }

    #[getter]
    fn passes(&self) -> Vec<PlanPass> {
        self.inner
            .passes
            .iter()
            .map(|pass| PlanPass {
                inner: pass.clone(),
            })
            .collect()
    }

    /// Where these operators came from: ``"used"``, ``"used_rows"``,
    /// ``"used_alone"`` or ``"fallback"``. Every plan comes from
    /// :func:`plan_query_refined`, the only planner, so these four are the
    /// whole vocabulary.
    ///
    /// ``"used_rows"``: the statement answers every data read and emits
    /// solution rows, and the engine finishes over them and the schema
    /// graph -- see ``PlanPass.engine_input``.
    ///
    /// ``"used"`` and ``"used_alone"`` are different risks and read
    /// differently on purpose. ``"used"`` is a *fetch*: the statement narrows
    /// the rows and the engine finishes the query over them, with
    /// ``refinement_note`` saying what it left for the engine.
    /// ``"used_alone"`` is a *capability*: the statement answers the whole
    /// query in SQL, admitted on the plan's own soundness — every node in SQL,
    /// every obligation discharged, the residual empty — and
    /// ``refinement_note`` says on what grounds.
    #[getter]
    fn refinement(&self) -> &'static str {
        self.inner.refinement.as_str()
    }

    /// Why the refinement pipeline's plan was not used, or ``None``.
    ///
    /// Worth logging with the query: it names the shape the rules do not
    /// cover yet, and it is the signal that says when a gap has actually
    /// closed rather than letting us assume it.
    #[getter]
    fn refinement_reason(&self) -> Option<String> {
        self.inner.refinement.reason().map(ToOwned::to_owned)
    }

    /// A claim difference the gate allowed, or ``None``.
    ///
    /// Set when the refined plan *was* used and its ledger still differs from
    /// the single-pass planner's: the two statements read the same rows and do
    /// the same work, while an obligation SQL applies stays claimed by the
    /// engine. The gate compares the row source, not the ledger, because the
    /// two coincide for every rule that pushes work and come apart only where
    /// a narrowing scan declines to claim semantics it does not render.
    ///
    /// Worth logging too: this is the tier-two backlog, observed rather than
    /// assumed.
    #[getter]
    fn refinement_note(&self) -> Option<String> {
        self.inner.refinement.note().map(ToOwned::to_owned)
    }

    /// Every obligation the query imposes, rendered for reading.
    #[getter]
    fn obligations(&self) -> Vec<String> {
        self.inner
            .obligations
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    /// The obligations no pass discharges, rendered for reading. Empty when
    /// the plan answers exactly the question asked; anything here belongs in
    /// the refusal message.
    #[getter]
    fn residual(&self) -> Vec<String> {
        self.inner
            .residual
            .iter()
            .filter_map(|id| self.inner.obligations.get(*id))
            .map(ToString::to_string)
            .collect()
    }

    /// The aggregate the statement did not take, or ``None`` when that did
    /// not arise — either SQL answered it, or the query never asked for one.
    ///
    /// Read off the ledger: a ``GROUP BY`` or an aggregate that an *engine*
    /// pass discharges is one SQL did not push. It replaces the structured
    /// refusal the deleted single-pass planner carried — a stable ``code``, an
    /// ``at`` and an ``instead`` rewrite hint — which went with the analyser
    /// that decided eligibility for the grouped question as a whole. What is
    /// left is the obligation itself, which still names the aggregate.
    ///
    /// Distinct from a pass's ``causes``, which explain a *slower* answer.
    /// This is the one a caller weighs against the size of the class the
    /// engine would have to materialise to answer it.
    #[getter]
    fn unpushed_aggregate(&self) -> Option<String> {
        self.inner.unpushed_aggregate()
    }

    /// The whole ledger, as text: state, passes with what each discharges, the
    /// residual, and any refusal. Meant for a human — an explain output, a log
    /// line, or a test failure that has to say *why* a plan was refused.
    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!(
            "ExecutionPlan(contract={}, passes={}, accounted={}, sql_only={})",
            self.inner.contract,
            self.inner.passes.len(),
            self.inner.is_accounted(),
            self.inner.sql_only()
        )
    }
}

/// Which named graphs the SPARQL endpoint serves and what the default graph
/// means: the one value every planning and evaluating entry point takes, so no
/// call can forget it.
///
/// * ``default_inference`` -- the default graph: the records, written under this
///   :class:`TypeInference`, with no graph name.
/// * ``data_graphs`` -- named graphs over the golden records, each under a
///   inference: ``GRAPH <iri> { ... }`` reads the records under that inference. A
///   inference must contain ``TypePartition.OWN``, which holds every non-type
///   triple of a record.
/// * ``schema_graphs`` -- the datamodel as named graphs, each publishing its
///   subclass edges under an inference.
///
/// A query reads **one** data graph (see ``plan_query_refined``), so the
/// engine loads the records flat under that graph's inference.
///
/// ``DatasetSpec(TypeInference.ASSERTED)`` is an asserted default graph and no
/// named graph. ``repr`` round-trips: ``eval(repr(x)) == x``.
///
/// Raises:
///     ValueError: one IRI is both a data graph and a schema graph, or a
///         inference lacks ``Own``.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "DatasetSpec", frozen, eq, hash, from_py_object)]
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PyDatasetSpec {
    inner: crate::sparql_dataset::DatasetSpec,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyDatasetSpec {
    #[new]
    #[pyo3(signature = (default_inference, *, data_graphs=None, schema_graphs=None))]
    fn new(
        default_inference: linkml_runtime_python::PyTypeInference,
        data_graphs: Option<
            std::collections::HashMap<String, linkml_runtime_python::PyTypeInference>,
        >,
        schema_graphs: Option<
            std::collections::HashMap<String, linkml_runtime_python::PyTypeInference>,
        >,
    ) -> PyResult<Self> {
        // Every conflict at once, so the message is the whole list.
        let mut builder = crate::sparql_dataset::DatasetSpec::builder(default_inference.into());
        for (iri, inference) in data_graphs.unwrap_or_default() {
            builder = builder.with_data_graph(iri, inference.into());
        }
        for (iri, inference) in schema_graphs.unwrap_or_default() {
            builder = builder.with_schema_graph(iri, inference.into());
        }
        let inner = builder
            .build()
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(Self { inner })
    }

    /// The inference the default graph holds the records under, which is what a
    /// triple pattern outside any ``GRAPH`` is matched under.
    #[getter]
    fn default_inference(
        &self,
        py: Python<'_>,
    ) -> PyResult<Py<linkml_runtime_python::PyTypeInference>> {
        py_inference(py, self.inner.default_inference())
    }

    /// Every data graph, IRI to inference.
    #[getter]
    fn data_graphs(
        &self,
        py: Python<'_>,
    ) -> PyResult<std::collections::BTreeMap<String, Py<linkml_runtime_python::PyTypeInference>>>
    {
        self.inner
            .data_graphs()
            .map(|(iri, inference)| Ok((iri.to_owned(), py_inference(py, inference)?)))
            .collect()
    }

    /// Every schema graph, IRI to the inference it publishes its subclass edges
    /// under.
    #[getter]
    fn schema_graphs(
        &self,
        py: Python<'_>,
    ) -> PyResult<std::collections::BTreeMap<String, Py<linkml_runtime_python::PyTypeInference>>>
    {
        self.inner
            .schema_graphs()
            .map(|(iri, inference)| Ok((iri.to_owned(), py_inference(py, inference)?)))
            .collect()
    }

    fn __repr__(&self) -> String {
        let inference = inference_repr;
        let mut parts = vec![inference(self.inner.default_inference())];
        let graphs = |graphs: Vec<(&str, linkml_runtime::schema_rdf::TypeInference)>| {
            let entries: Vec<String> = graphs
                .into_iter()
                .map(|(iri, r)| format!("{}: {}", py_str_repr(iri), inference(r)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        };
        let data: Vec<_> = self.inner.data_graphs().collect();
        if !data.is_empty() {
            parts.push(format!("data_graphs={}", graphs(data)));
        }
        let schema: Vec<_> = self.inner.schema_graphs().collect();
        if !schema.is_empty() {
            parts.push(format!("schema_graphs={}", graphs(schema)));
        }
        format!("DatasetSpec({})", parts.join(", "))
    }
}

/// A string as Python's ``repr`` writes it, for the cases an IRI can hold.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
fn py_str_repr(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The Python object for an inference.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
fn py_inference(
    py: Python<'_>,
    inference: linkml_runtime::schema_rdf::TypeInference,
) -> PyResult<Py<linkml_runtime_python::PyTypeInference>> {
    Py::new(py, linkml_runtime_python::PyTypeInference::from(inference))
}

/// How Python spells an inference in a `repr`: the named ones as attributes, any
/// other set as `TypeInference.parse('{own,is_a}')`.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
fn inference_repr(inference: linkml_runtime::schema_rdf::TypeInference) -> String {
    use linkml_runtime::schema_rdf::TypeInference;
    if inference == TypeInference::ASSERTED {
        "TypeInference.ASSERTED".to_owned()
    } else if inference == TypeInference::IS_A {
        "TypeInference.IS_A".to_owned()
    } else if inference == TypeInference::IS_A_AND_MIXINS {
        "TypeInference.IS_A_AND_MIXINS".to_owned()
    } else {
        format!("TypeInference.parse('{inference}')")
    }
}

/// Which routes may finish a planned query; see :func:`plan_query_refined`.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass_enum)]
#[pyclass(name = "Finishing", eq, eq_int, hash, frozen, from_py_object)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PyFinishing {
    /// The engine may finish over the statement's rows when the plan allows
    /// it, and over fetched records otherwise.
    #[pyo3(name = "ROWS")]
    Rows,
    /// The engine finishes over fetched records only.
    #[pyo3(name = "RECORDS_ONLY")]
    RecordsOnly,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
impl From<PyFinishing> for crate::sparql_plan::Finishing {
    fn from(finishing: PyFinishing) -> Self {
        match finishing {
            PyFinishing::Rows => Self::Rows,
            PyFinishing::RecordsOnly => Self::RecordsOnly,
        }
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "plan_query_refined")]
#[pyo3(signature = (query, schema_view, dataset, *, finishing=PyFinishing::Rows))]
/// Plan a SPARQL query: one parse, one scope, one refinement, one artifact.
///
/// The only planner. A naive plan of the whole query is refined by rules to a
/// fixpoint and lowered into the operators the caller renders.
///
/// ``refinement`` says how to run it:
///
/// * ``"used_alone"`` — the statement answers the whole query in SQL.
/// * ``"used"`` — the statement is a *fetch* that narrows the rows and the
///   engine finishes the query over them. ``refinement_note`` says what it
///   left for the engine. Most queries are this shape, and it is not a
///   defect: the engine re-runs the whole query, so the answer is correct
///   either way.
/// * ``"fallback"`` — the pipeline produced no statement and the scoper's
///   fetch is used instead, with ``refinement_reason`` saying why. No shape in
///   the frozen inventory does this.
///
/// * ``"used_rows"`` — the statement answers every data read and emits
///   solution rows; the engine finishes over them and the schema graph
///   (``sparql_finish``) and loads no record.
///
/// Args:
///     query: SPARQL query string.
///     schema_view: The LinkML schema.
///     dataset: The :class:`DatasetSpec` the endpoint serves. Required: it
///         decides which inference each pattern is matched under and which
///         graphs are the datamodel's, so a call that forgot it would plan a
///         different endpoint's query.
///     finishing: Keyword-only, default ``Finishing.ROWS``. Which routes may
///         finish the query. ``Finishing.RECORDS_ONLY`` plans without the rows
///         route (``"used_rows"``): what a caller asks for when it cannot
///         render that route's statement. The records route answers every
///         query the rows route does, more slowly, so declining one is never a
///         wrong answer.
///
/// Returns:
///     ExecutionPlan. Check ``is_accounted`` before running it — a plan with a
///     residual answers a different question than the one asked. ``print()``
///     it to read the ledger.
///
/// Raises:
///     ValueError: the query does not parse, is an update, cannot be
///         scoped at all, or reads more than one data graph (the message
///         opens ``cross_data_graph``).
fn py_plan_query_refined(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
    finishing: PyFinishing,
) -> PyResult<ExecutionPlan> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    let sv = sv_ref.as_rust();

    let parsed = crate::sparql_scoper::parse_query(query, Some(sv))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    crate::sparql_plan::plan_query_refined(&parsed, sv, &dataset.inner, finishing.into())
        .map(|inner| ExecutionPlan { inner })
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "naive_plan_text")]
#[pyo3(signature = (query, dataset))]
/// The plan the refinement pipeline starts from: every node the engine's.
///
/// The counterpart to :func:`refined_plan_text`. A refined plan alone shows
/// where the work ended up, not what moved -- a node that was always going to
/// be the engine's reads the same as one a rule declined to move. Printing both
/// makes the difference the pipeline made legible.
///
/// Takes no schema, unlike :func:`refined_plan_text`: the naive plan is a
/// transcription of the query's own algebra and depends on nothing about the
/// data. That is the property the obligation ledger rests on. It does take the
/// dataset, which says which graph each pattern reads and so which inference it
/// is matched under.
///
/// Args:
///     query: SPARQL query string.
///     dataset: The :class:`DatasetSpec` the endpoint serves.
///
/// Returns:
///     str: the plan, one line per node, with the obligation ledger.
///
/// Raises:
///     ValueError: the query does not parse or cannot be represented.
fn py_naive_plan_text(query: &str, dataset: PyDatasetSpec) -> PyResult<String> {
    let parsed = crate::sparql_scoper::parse_query(query, None)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    crate::sparql_plan::naive_plan_text(&parsed, &dataset.inner)
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "refined_plan_text")]
#[pyo3(signature = (query, schema_view, dataset))]
/// The refined plan for a query, as the text the Rust tests print.
///
/// Diagnostics, and the one thing the `ExecutionPlan` artifact cannot show: on
/// a fallback the artifact carries the scoper's operators, so the plan that was
/// rejected leaves no trace beyond `refinement_reason`. This is that plan, and
/// its `declined` section names the rule that did not fire and why.
///
/// Args:
///     query: SPARQL query string.
///     schema_view: The LinkML schema.
///     dataset: The :class:`DatasetSpec` the endpoint serves. Required: the
///         plan printed is the one production builds only for the dataset
///         production serves.
///
/// Returns:
///     str: the plan, one line per node, with the obligation ledger.
///
/// Raises:
///     ValueError: the query does not parse or cannot be represented.
fn py_refined_plan_text(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
) -> PyResult<String> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    let sv = sv_ref.as_rust();
    let parsed = crate::sparql_scoper::parse_query(query, Some(sv))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    crate::sparql_plan::refined_plan_text(&parsed, sv, &dataset.inner)
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "pretty_plan_text")]
#[pyo3(signature = (query, schema_view, dataset))]
/// The same refined plan as :func:`refined_plan_text`, arranged for a reader
/// instead of for the design's ledger: the verdict first, then the plan as a
/// tree with an executor tag per node, then the obligation roll-up.
///
/// Where :func:`refined_plan_text` prints nodes in the order they were built
/// and lists every obligation beside the node that claims it, this prints the
/// tree a reader follows — scans as leaves, the operators above them as
/// branches — tags each node `▦ sql` or `⚙ engine` in a fixed column so the
/// SQL/engine cut is visible inside the tree, and closes with one ledger line
/// (`obligations n / n discharged`) and the declined rules when there are any.
///
/// Args:
///     query: SPARQL query string.
///     schema_view: The LinkML schema.
///     dataset: The :class:`DatasetSpec` the endpoint serves. Same parameter
///         and same reason as :func:`refined_plan_text`: the plan printed is
///         the one production builds only for the dataset production serves.
///
/// Returns:
///     str: the plan, one page: header, verdict, tree, ledger, and the
///     declined rules when there are any.
///
/// Raises:
///     ValueError: the query does not parse or cannot be represented.
fn py_pretty_plan_text(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
) -> PyResult<String> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    let sv = sv_ref.as_rust();
    let parsed = crate::sparql_scoper::parse_query(query, Some(sv))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    crate::sparql_plan::pretty_plan_text(&parsed, sv, &dataset.inner)
        .map_err(pyo3::exceptions::PyValueError::new_err)
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
/// Every value :attr:`QueryPlan.inexact_reason` can take, in the planner's own
/// order.
///
/// Served rather than written down: a caller that wants to branch exhaustively
/// can check its own table against this, and a cause added to the planner shows
/// up here without anyone remembering to edit a docstring — which is how the
/// docstring came to advertise two causes that could not occur and to omit one
/// that could.
fn sparql_inexact_reasons() -> Vec<&'static str> {
    crate::sparql_scoper::Inexact::ALL
        .iter()
        .map(|cause| cause.as_str())
        .collect()
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (query, schema_view, dataset))]
/// Analyse a SPARQL query and produce a structured fetch plan.
///
/// Decomposes the query into stars (one per ``rdf:type``), detects
/// join edges between stars (reference properties), and collects
/// filter conditions. Python translates the plan to SQL.
///
/// Args:
///     query: SPARQL query string (SELECT, ASK, CONSTRUCT, or DESCRIBE).
///     schema_view: The LinkML schema, used to resolve predicate IRIs to
///         slot names and class IRIs to class names.
///     dataset: The :class:`DatasetSpec` the endpoint serves (required).
///
/// Returns:
///     QueryPlan with stars, joins, and optional sql_limit.
///
/// Raises:
///     ValueError: SPARQL parse error, unscoped query, SPARQL Update, or a
///         query that reads more than one data graph (the message opens
///         ``cross_data_graph``).
fn sparql_scope(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
) -> PyResult<QueryPlan> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    let sv = sv_ref.as_rust();

    // The same spelling pass every other entry point runs, so a caller that
    // only scopes -- the config linter -- accepts and refuses exactly what
    // the planner and the engine leg do. See [`crate::sparql_alias`].
    let scoped = crate::sparql_scoper::parse_query(query, Some(sv)).and_then(|mut parsed| {
        crate::sparql_alias::canonicalize(&mut parsed, sv)?;
        crate::sparql_scoper::scope_query(
            &parsed,
            sv,
            &dataset.inner,
            crate::sparql_scoper::Scoping::Refuse,
        )
    });
    match scoped {
        Ok(plan) => Ok(plan.into()),
        // ScopeError's Display produces exactly these strings, so there is one
        // place to change when a variant is added — rather than two blocks
        // fifty lines apart that stayed identical by luck.
        Err(e) => Err(pyo3::exceptions::PyValueError::new_err(e.to_string())),
    }
}

/// What ``load_json`` hands back for one document: the instance if the loader
/// could represent it, and the *whole* validation-results list — all four
/// severities, unfiltered, because only the caller knows which of them it
/// treats as blocking.
#[cfg(feature = "python-bindings")]
type BoxedDocument = (Option<PyLinkMLInstance>, Vec<Py<PyValidationResult>>);

#[cfg(feature = "python-bindings")]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (sources, sv, class_view))]
/// Box a whole batch of JSON documents of one class in a single crossing.
///
/// Semantically identical to calling ``asset360_rust.load_json`` once per
/// element and collecting the pairs: the return value is a list of
/// ``(instance_or_None, validation_results)`` in input order, and the
/// validation results are the *same single list of four severities* that
/// ``load_json`` returns. Callers must keep splitting it — ``fatal``/``error``
/// block, ``warning``/``info`` are advisory (see
/// ``asset360_model.runtime.split_validation_results``); nothing here narrows
/// the list, so treating the whole of it as fatal is exactly as wrong as it
/// was before.
///
/// Why it exists: ``load_json`` rebuilds the schema's CURIE ``Converter`` from
/// every schema definition on every call (``SchemaView::converter``), so a
/// per-record loop over N records pays that build N times. Boxing 2553 SPARQL
/// records cost 451 ms of which the overwhelming majority was that rebuild.
/// This entry point resolves the schema, the class and the converter once and
/// then loops in Rust.
///
/// Error behaviour is ``load_json``'s, unchanged: a document that is not
/// parseable JSON raises, it does not turn into a ``None`` entry. Only a
/// document the loader can parse but not represent as the class yields
/// ``(None, results)``. A raise abandons the batch, which is the same
/// observable outcome the per-record loop had — the request fails.
fn load_json_batch(
    py: Python<'_>,
    sources: Vec<String>,
    sv: Py<PySchemaView>,
    class_view: Py<PyClassView>,
) -> PyResult<Vec<BoxedDocument>> {
    let bound_sv = sv.bind(py);
    let sv_ref = bound_sv.borrow();
    let rust_sv = sv_ref.as_rust();
    let conv = rust_sv.converter();
    let class_bound = class_view.bind(py);
    let class_ref = class_bound.borrow();
    let class = class_ref.as_rust();

    let mut out = Vec::with_capacity(sources.len());
    for text in &sources {
        let outcome = linkml_runtime::load_json_str(text, rust_sv, class, &conv)
            .map_err(|e| pyo3::exceptions::PyException::new_err(e.to_string()))?;
        let issues = outcome
            .validation_issues
            .into_iter()
            .map(|diag| Py::new(py, PyValidationResult::from(diag)))
            .collect::<PyResult<Vec<_>>>()?;
        let instance = outcome
            .instance
            .map(|value| PyLinkMLInstance::new(value, sv.clone_ref(py)));
        out.push((instance, issues));
    }
    Ok(out)
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (query, instances, schema_view, dataset, *, max_triples=500_000, max_result_rows=10_000, max_eval_millis=None))]
/// Execute a SPARQL query against a list of LinkML instances.
///
/// Converts each instance to RDF, loads into an in-memory store (with
/// pre-loaded schema triples), executes the query, and returns the
/// serialised result.
///
/// Args:
///     query: SPARQL query string.
///     instances: List of LinkMLInstance objects to query against.
///     schema_view: The LinkML schema (for RDF conversion).
///     dataset: The :class:`DatasetSpec` the endpoint serves: which schema
///         graphs to build (only the ones the query names), and the data
///         graphs whose inferences the records are loaded under. There is
///         deliberately no default: the correct graphs depend on which
///         datamodel is deployed, and guessing would put an infrabel-named
///         graph into an unrelated deployment. The records are loaded flat
///         under the one inference the query reads (the default graph's, or that
///         of the one data graph its ``FROM`` / ``GRAPH`` names). A query that
///         reads two is refused with a ``RuntimeError`` whose text opens
///         ``cross_data_graph``, exactly as the planner refuses it.
///     max_triples: Maximum triples in the store (keyword-only, default
///         500 000).
///     max_result_rows: Maximum result rows (keyword-only, default 10 000).
///     max_eval_millis: Keyword-only. Wall-clock ceiling on the engine's evaluation, in
///         milliseconds, counted once the store is loaded. ``None`` (the
///         default) is no ceiling. The caller is answered at the deadline
///         with ``RuntimeError("Evaluation time limit exceeded: …")``; the
///         evaluation itself is cancelled at its next store read, and one
///         that never reads again (a hash join, an ``ORDER BY`` over a
///         product) runs to its end on its own thread, holding its store.
///         So this bounds the *request*, not the worker. What bounds the
///         worker is the backlog: while ``MAX_ABANDONED_EVALUATIONS`` such
///         evaluations are still running, a call with a ceiling is refused
///         before it loads a store, with ``RuntimeError("Evaluation backlog
///         full: …")``. It is the only limit that bounds *work*: a
///         cartesian product on a small store is under the triple cap and
///         never reaches the row cap, because the first row is what takes
///         minutes (#460, pepibru GitLab).
///
/// Returns:
///     JSON string (for SELECT/ASK) or Turtle string (for CONSTRUCT/DESCRIBE).
///
/// Raises:
///     RuntimeError: Conversion failure (with object URI), limit exceeded,
///         or query execution error.
// A Python-facing signature: every argument is a distinct knob the caller sets
// by keyword, and grouping them into a struct would only move the same list
// behind a name Python cannot see.
#[allow(clippy::too_many_arguments)]
fn sparql_execute(
    py: Python<'_>,
    query: &str,
    instances: Vec<Py<PyLinkMLInstance>>,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
    max_triples: usize,
    max_result_rows: usize,
    max_eval_millis: Option<u64>,
) -> PyResult<(String, String)> {
    let bound_sv = schema_view.bind(py);
    let sv_ref = bound_sv.borrow();
    let sv = sv_ref.as_rust();

    // Borrow all instances and collect references
    let bound_instances: Vec<_> = instances.iter().map(|i| i.bind(py).borrow()).collect();
    let instance_refs: Vec<&LinkMLInstance> = bound_instances.iter().map(|b| &b.value).collect();

    execute_answer(crate::sparql_executor::sparql_execute(
        query,
        &instance_refs,
        sv,
        &dataset.inner,
        crate::sparql_executor::ExecuteLimits {
            max_triples,
            max_result_rows,
            max_eval_millis,
        },
    ))
}

/// Execute the query a plan was made for against a list of LinkML instances.
///
/// The records route of a planned query: the plan carries the query (parsed
/// and canonical), the dataset and the one data graph (its inference) it reads the
/// records under, so the records cannot be loaded under one dataset and evaluated under
/// another. ``sparql_execute`` stays for a query that was not planned.
///
/// Args:
///     plan: The :class:`ExecutionPlan` of the query, from
///         ``plan_query_refined``.
///     instances: The LinkMLInstance objects the plan's SQL pass fetched.
///     schema_view: The LinkML schema (for RDF conversion).
///     max_triples: Keyword-only, default 500 000. As for ``sparql_execute``.
///     max_result_rows: Keyword-only, default 10 000.
///     max_eval_millis: Keyword-only. As for ``sparql_execute``.
///
/// Returns:
///     ``(content_type, body)``, as ``sparql_execute``.
///
/// Raises:
///     RuntimeError: the same texts ``sparql_execute`` raises.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (plan, instances, schema_view, *, max_triples=500_000, max_result_rows=10_000, max_eval_millis=None))]
fn sparql_execute_plan(
    py: Python<'_>,
    plan: &ExecutionPlan,
    instances: Vec<Py<PyLinkMLInstance>>,
    schema_view: Py<PySchemaView>,
    max_triples: usize,
    max_result_rows: usize,
    max_eval_millis: Option<u64>,
) -> PyResult<(String, String)> {
    let bound_sv = schema_view.bind(py);
    let sv_ref = bound_sv.borrow();
    let sv = sv_ref.as_rust();
    let bound_instances: Vec<_> = instances.iter().map(|i| i.bind(py).borrow()).collect();
    let instance_refs: Vec<&LinkMLInstance> = bound_instances.iter().map(|b| &b.value).collect();
    execute_answer(crate::sparql_executor::sparql_execute_plan(
        &plan.inner,
        &instance_refs,
        sv,
        crate::sparql_executor::ExecuteLimits {
            max_triples,
            max_result_rows,
            max_eval_millis,
        },
    ))
}

/// What either records entry point raises: one text per cause.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
fn execute_answer(
    result: Result<crate::sparql_executor::SparqlAnswer, crate::sparql_executor::ExecuteError>,
) -> PyResult<(String, String)> {
    match result {
        // `(content_type, body)`: the serialisation belongs to the query's form,
        // and the form is something this function has already parsed. A caller
        // asked to name the format can contradict the query — and the caller
        // that did, reading the form off the raw string, turned every prefixed
        // CONSTRUCT into a 500.
        Ok(answer) => Ok((answer.content_type, answer.body)),
        Err(crate::sparql_executor::ExecuteError::ConversionError {
            object_uri,
            message,
        }) => Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
            "Conversion error for {object_uri}: {message}"
        ))),
        Err(crate::sparql_executor::ExecuteError::TripleLimitExceeded { count, limit }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Triple limit exceeded: {count} > {limit}"
            )))
        }
        Err(crate::sparql_executor::ExecuteError::ResultLimitExceeded { count, limit }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Result row limit exceeded: {count} > {limit}"
            )))
        }
        Err(crate::sparql_executor::ExecuteError::EvaluationTimeExceeded { millis }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Evaluation time limit exceeded: the engine ran for more than {millis} ms"
            )))
        }
        // `EvaluationBacklog` reaches Python as its own `Display`, through
        // the arm below: one text, the one `sparql/engine.py` matches on.
        Err(e) => Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string())),
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (plan, solutions_json, schema_view, *, max_triples=500_000, max_result_rows=10_000, max_eval_millis=None))]
/// Finish a ``refinement == "used_rows"`` plan over its statement's rows.
///
/// The engine pass's ``finish`` query is evaluated with the rows in place of
/// its placeholder ``VALUES``, over a store holding only the schema graph
/// (built only when the finish reads a named graph). No record is loaded.
///
/// Args:
///     plan: The ``used_rows`` plan the statement was rendered from.
///     solutions_json: The statement's rows as SPARQL Query Results JSON
///         over the pass's ``solution_vars`` -- **in the order the
///         statement returned them**: when the pass names an ``ordinal``,
///         row *i* is numbered *i* here and the answer is ordered by it.
///     schema_view: The active datamodel.
///     max_triples: Keyword-only, default 500 000. The budget of *cells*
///         handed over (rows × bound columns, the ordinal included): a cell
///         costs no more than the triple it would have been on the records
///         route. Over it, the call raises
///         ``RuntimeError("Triple limit exceeded: …")``.
///     max_result_rows: Keyword-only, default 10 000. Maximum rows of the
///         answer.
///     max_eval_millis: Keyword-only. As for ``sparql_execute``.
///
/// The dataset is the plan's own: the one it was planned under, so the rows
/// and their finish cannot be read under different graphs.
///
/// Returns:
///     ``(content_type, body)``, as ``sparql_execute``.
///
/// Raises:
///     RuntimeError: a limit exceeded, a plan that finishes over records, or
///         an evaluation error -- the same texts ``sparql_execute`` raises.
#[allow(clippy::too_many_arguments)]
fn sparql_finish(
    py: Python<'_>,
    plan: &ExecutionPlan,
    solutions_json: &str,
    schema_view: Py<PySchemaView>,
    max_triples: usize,
    max_result_rows: usize,
    max_eval_millis: Option<u64>,
) -> PyResult<(String, String)> {
    let bound_sv = schema_view.bind(py);
    let sv_ref = bound_sv.borrow();
    let sv = sv_ref.as_rust();
    match crate::sparql_executor::sparql_finish(
        &plan.inner,
        solutions_json,
        sv,
        crate::sparql_executor::ExecuteLimits {
            max_triples,
            max_result_rows,
            max_eval_millis,
        },
    ) {
        Ok(answer) => Ok((answer.content_type, answer.body)),
        Err(crate::sparql_executor::ExecuteError::TripleLimitExceeded { count, limit }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Triple limit exceeded: {count} > {limit} (cells handed to the engine)"
            )))
        }
        Err(crate::sparql_executor::ExecuteError::ResultLimitExceeded { count, limit }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Result row limit exceeded: {count} > {limit}"
            )))
        }
        Err(crate::sparql_executor::ExecuteError::EvaluationTimeExceeded { millis }) => {
            Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "Evaluation time limit exceeded: the engine ran for more than {millis} ms"
            )))
        }
        Err(e) => Err(pyo3::exceptions::PyRuntimeError::new_err(e.to_string())),
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
/// The datamodel's schema graph, as N-Triples.
///
/// The same triples ``sparql_execute`` loads into the schema named graph.
/// Exposed for tests and for inspecting what a client can discover.
///
/// Args:
///     schema_view: The LinkML schema.
///     inference: The :class:`TypeInference` the subclass edges are published
///         under (a schema graph of a dataset publishes under its own).
fn sparql_schema_graph_ntriples(
    py: Python<'_>,
    schema_view: Py<PySchemaView>,
    inference: linkml_runtime_python::PyTypeInference,
) -> String {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    crate::sparql_schema_graph::SchemaGraph::build(sv_ref.as_rust(), inference.into()).to_ntriples()
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
/// Schema terms left out of the graph because their IRI was not absolute.
///
/// Each entry names what was dropped and the offending CURIE. A non-empty list
/// means a prefix the schema's converter never saw — a schema defect worth
/// reporting, not a query failure, so the graph is served without them.
///
/// Args:
///     schema_view: The LinkML schema.
///     inference: The :class:`TypeInference` the graph is published under.
fn sparql_schema_graph_skipped(
    py: Python<'_>,
    schema_view: Py<PySchemaView>,
    inference: linkml_runtime_python::PyTypeInference,
) -> Vec<String> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    crate::sparql_schema_graph::SchemaGraph::build(sv_ref.as_rust(), inference.into()).skipped
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (query, schema_view, dataset))]
/// Whether every triple pattern in the query reads a schema graph.
///
/// Such a query asks about the datamodel and about no golden record, so the
/// scoper refuses it as unscoped — correctly, since there is nothing to fetch.
/// The endpoint uses this to tell that case apart from a query with a genuinely
/// missing scope, and answers it from the schema graph with no instances.
///
/// Args:
///     query: SPARQL query string.
///     schema_view: The LinkML schema, whose prefixes seed the parser — the
///         same parser the planner used, so a query the planner refused as
///         unscoped parses here too rather than being reported as not
///         schema-only because a datamodel prefix was left undeclared.
///     dataset: The :class:`DatasetSpec` the endpoint serves. With no schema
///         graph in it no query reads only one. A ``GRAPH ?g`` counts as
///         reading the schema graph only while the dataset serves no data
///         graph (the variable can bind nothing else).
fn sparql_reads_only_the_schema_graph(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
) -> bool {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    crate::sparql_graph_clauses::reads_only_the_schema_graph(
        query,
        sv_ref.as_rust(),
        &dataset.inner,
    )
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(signature = (schema_view))]
/// The prefixes a SPARQL query here may leave undeclared, label to namespace.
///
/// What the endpoint's parser seeds: the W3C vocabularies (``rdf``, ``rdfs``,
/// ``owl``, ``xsd``, ``skos``, ``schema``, ``sesame``) and every prefix the datamodel's
/// own schemas declare (``asset360``, ``irsm``, …). A query may declare any
/// of them again; its own declaration wins. Read this rather than keeping a
/// copy: it is the parser's own map, so documentation built from it cannot
/// drift from what the parser accepts.
///
/// Args:
///     schema_view: The LinkML schema whose ``prefixes:`` seed the parser.
fn sparql_predeclared_prefixes(
    py: Python<'_>,
    schema_view: Py<PySchemaView>,
) -> std::collections::BTreeMap<String, String> {
    let bound = schema_view.bind(py);
    let sv_ref = bound.borrow();
    crate::sparql_scoper::predeclared_prefixes(sv_ref.as_rust())
}

/// The verdict on one fixed predicate of one subject; see :func:`check_predicates`.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass_enum)]
#[pyclass(name = "PredicateVerdict", eq, eq_int, hash, frozen, from_py_object)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PyPredicateVerdict {
    /// The subject's class family carries a slot under this IRI.
    Carried,
    /// No class in the subject's family carries a slot under this IRI.
    NotCarried,
    /// The subject's class cannot be told, so the predicate is not judged.
    Unchecked,
}

/// What :func:`check_predicates` found for one fixed predicate of one subject.
#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyclass)]
#[pyclass(name = "PredicateCheck", frozen, get_all, from_py_object)]
#[derive(Clone, Debug)]
pub struct PyPredicateCheck {
    /// The subject as the query wrote it: ``?t``, ``<iri>`` or ``_:b``.
    subject: String,
    /// The predicate IRI, exactly as the query spelled it.
    predicate: String,
    verdict: PyPredicateVerdict,
    /// The class the subject was judged by (``Carried`` and ``NotCarried``);
    /// ``None`` for ``Unchecked``.
    class_iri: Option<String>,
    /// ``NotCarried`` only: the IRI the data uses for the slot the author
    /// most likely meant, when there is one. This is the spelling to paste.
    suggestion: Option<String>,
    /// ``NotCarried`` only: the full human-readable explanation.
    message: Option<String>,
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pymethods)]
#[pymethods]
impl PyPredicateCheck {
    fn __repr__(&self) -> String {
        format!(
            "PredicateCheck(subject={:?}, predicate={:?}, verdict={:?})",
            self.subject, self.predicate, self.verdict
        )
    }
}

#[cfg(all(feature = "python-bindings", feature = "sparql-endpoint"))]
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "check_predicates", signature = (query, schema_view, dataset, bound=None))]
/// Judge every fixed predicate a query uses against its subject's class.
///
/// Never refuses. A subject's class is its one ``rdf:type``, the class
/// ``bound`` gives its variable, or the range of the slot that reached it, and
/// it is judged together with the classes ``rdf:type`` gives its instances
/// under the inference of the data graph the query reads. The query is judged as written,
/// with no alias resolved first: a predicate spelled with the wrong namespace
/// is ``NotCarried``, and ``suggestion`` is the IRI the data uses. A subject
/// whose class cannot be told is ``Unchecked``, never silently passed.
/// ``rdf:type`` and variable predicates are not slots and are not reported.
///
/// Args:
///     query: SPARQL query string (a SHACL ``sh:select`` body, say).
///     schema_view: The LinkML schema.
///     dataset: The :class:`DatasetSpec` the query reads. A subject is judged
///         with the classes its type implies under the inference of the data
///         graph the query reads, so a slot only a subclass carries is
///         carried by a parent-typed subject under ``IS_A`` and not under
///         ``ASSERTED``.
///     bound: Variables the caller has already bound, name without ``?`` or
///         ``$`` to class IRI — SHACL pre-binds ``this`` to the shape's
///         ``sh:targetClass``.
///
/// Returns:
///     One :class:`PredicateCheck` per (subject, predicate) seen.
///
/// Raises:
///     ValueError: the query does not parse, is an update, or reads more than
///         one data graph (``cross_data_graph``).
fn py_check_predicates(
    py: Python<'_>,
    query: &str,
    schema_view: Py<PySchemaView>,
    dataset: PyDatasetSpec,
    bound: Option<std::collections::BTreeMap<String, String>>,
) -> PyResult<Vec<PyPredicateCheck>> {
    use crate::sparql_alias::PredicateVerdict;

    let sv_bound = schema_view.bind(py);
    let sv_ref = sv_bound.borrow();
    let sv = sv_ref.as_rust();
    let parsed = crate::sparql_scoper::parse_query(query, Some(sv))
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let bound: Vec<(String, String)> = bound.unwrap_or_default().into_iter().collect();
    Ok(
        crate::sparql_alias::check_predicates(&parsed, sv, &bound, &dataset.inner)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?
            .into_iter()
            .map(|check| {
                let (verdict, class_iri, suggestion, message) = match check.verdict {
                    PredicateVerdict::Carried { class_iri } => {
                        (PyPredicateVerdict::Carried, Some(class_iri), None, None)
                    }
                    PredicateVerdict::NotCarried(refusal) => (
                        PyPredicateVerdict::NotCarried,
                        Some(refusal.class_iri.clone()),
                        refusal.suggestion.as_ref().map(|s| s.canonical.clone()),
                        Some(refusal.to_string()),
                    ),
                    PredicateVerdict::Unchecked => {
                        (PyPredicateVerdict::Unchecked, None, None, None)
                    }
                };
                PyPredicateCheck {
                    subject: check.subject,
                    predicate: check.predicate,
                    verdict,
                    class_iri,
                    suggestion,
                    message,
                }
            })
            .collect(),
    )
}

#[cfg(all(
    feature = "python-bindings",
    feature = "stubgen",
    feature = "sparql-endpoint"
))]
pyo3_stub_gen::module_variable!("asset360_rust._native2", "UNSCOPED_REWRITE_NAMED", String);

#[cfg(all(feature = "python-bindings", feature = "stubgen"))]
define_stub_info_gatherer!(stub_info);

#[cfg(all(test, feature = "python-bindings"))]
mod tests {
    use std::hint::black_box;
    use std::path::Path;
    use std::time::Instant;

    use super::*;
    use linkml_meta::SchemaDefinition;

    #[test]
    fn test_compute_classes_by_type_designator_basic() {
        let schema_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join("data")
            .join("asset360.yaml");
        let yaml = std::fs::read_to_string(&schema_path)
            .unwrap_or_else(|err| panic!("failed to read {}: {err}", schema_path.display()));
        let deser = serde_yml::Deserializer::from_str(&yaml);
        let schema: SchemaDefinition = serde_path_to_error::deserialize(deser).unwrap();
        let mut sv = SchemaView::new();
        sv.add_schema(schema).unwrap();
        let baseline =
            compute_classes_by_type_designator(&sv, true, true, None, DEFAULT_MANAGED_ANNOTATIONS);
        assert!(
            !baseline.is_empty(),
            "expected managed classes with designator entries"
        );
        let sample = baseline
            .values()
            .next()
            .expect("at least one managed class available");
        assert!(sample.name().contains(':') || !sample.name().is_empty());

        let iterations = std::env::var("TYPE_DESIGNATOR_BENCH_ITERS")
            .ok()
            .and_then(|raw| raw.parse::<u32>().ok())
            .filter(|iters| *iters > 0)
            .unwrap_or(10_000u32);
        let start = Instant::now();
        for _ in 0..iterations {
            let result = compute_classes_by_type_designator(
                &sv,
                true,
                true,
                None,
                DEFAULT_MANAGED_ANNOTATIONS,
            );
            black_box(result);
        }
        let elapsed = start.elapsed();
        let per_iter = elapsed.as_secs_f64() / f64::from(iterations);
        println!(
            "compute_classes_by_type_designator: {:.6} s/iter over {iterations} iterations",
            per_iter
        );
    }
}
