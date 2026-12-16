//! Python surface of the coordinate-system functions, so the consolidator
//! backend reads and writes GeoSPARQL WKT literals with the code the engine
//! and the scoper run.
//!
//! Every refusal raises a subclass of `CrsError` (itself a `ValueError`)
//! that names the reason: `UnknownCoordinateSystem`, `LambertOutOfRange`,
//! `DegreesOutOfRange`, `TooManyAddedVertices` or `MalformedWkt`.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyModule;
#[cfg(feature = "stubgen")]
use pyo3_stub_gen::derive::gen_stub_pyfunction;

use super::CrsError as Reason;
use super::{
    CRS84_URI, Crs, DEGREE_DECIMALS, LAMBERT_2008_URI, LAMBERT_DECIMALS, MAX_ADDED_VERTICES,
    MAX_SEGMENT_METRES,
};

pyo3::create_exception!(
    asset360_rust,
    CrsError,
    PyValueError,
    "A GeoSPARQL WKT value that cannot be read, converted or written."
);
pyo3::create_exception!(
    asset360_rust,
    UnknownCoordinateSystem,
    CrsError,
    "The value names a coordinate system not read here: an address other than CRS84 or \
     Lambert 2008, an unclosed `<`, or EWKT (`SRID=…;`)."
);
pyo3::create_exception!(
    asset360_rust,
    LambertOutOfRange,
    CrsError,
    "A Lambert 2008 coordinate lies outside Belgium: X 440000..860000, Y 470000..840000 metres."
);
pyo3::create_exception!(
    asset360_rust,
    DegreesOutOfRange,
    CrsError,
    "A longitude, latitude pair is out of range."
);
pyo3::create_exception!(
    asset360_rust,
    TooManyAddedVertices,
    CrsError,
    "Splitting the long edges of the geometry would add more than MAX_ADDED_VERTICES vertices."
);
pyo3::create_exception!(
    asset360_rust,
    MalformedWkt,
    CrsError,
    "The body is not a WKT geometry: no geometry keyword in front, or a coordinate tuple that \
     is not two or more numbers."
);

/// The Python exception for a reason.
fn raise(reason: Reason) -> PyErr {
    let message = reason.to_string();
    match reason {
        Reason::UnknownSystem(_) => UnknownCoordinateSystem::new_err(message),
        Reason::LambertOutOfRange { .. } => LambertOutOfRange::new_err(message),
        Reason::DegreesOutOfRange { .. } => DegreesOutOfRange::new_err(message),
        Reason::TooManyAddedVertices => TooManyAddedVertices::new_err(message),
        Reason::MalformedWkt(_) => MalformedWkt::new_err(message),
    }
}

/// Split a GeoSPARQL ``wktLiteral`` value into its coordinate-system
/// address and its trimmed WKT body.
///
/// Args:
///     value: ``"<address> WKT"`` or bare WKT.
///
/// Returns:
///     ``(address, body)``: the address as written (``LAMBERT_2008_URI`` or
///     ``CRS84_URI``), or ``None`` for bare WKT, which is CRS84.
///
/// Raises:
///     UnknownCoordinateSystem: any other address (compared exactly, so
///         ``< uri >`` with spaces names nothing), an unclosed ``<``, or
///         EWKT (``SRID=4326;POINT(…)``).
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "split_wkt_literal", signature = (value))]
fn py_split_wkt_literal(value: &str) -> PyResult<(Option<String>, String)> {
    let (crs, body) = super::split_wkt_literal(value).map_err(raise)?;
    let address = value
        .trim_start()
        .starts_with('<')
        .then(|| crs.uri().to_owned());
    Ok((address, body.to_owned()))
}

/// A stored GeoSPARQL ``wktLiteral`` value as a WKT body in CRS84 degrees,
/// longitude first, exactly as the SPARQL engine and the scoper convert it.
///
/// A Lambert 2008 value is converted in full precision after splitting
/// every line and ring segment longer than ``MAX_SEGMENT_METRES`` into equal
/// pieces (points are never split). A CRS84 value, with or without its
/// address, comes back as written.
///
/// Args:
///     value: the stored literal.
///
/// Returns:
///     The WKT body in degrees, without address.
///
/// Raises:
///     UnknownCoordinateSystem: see :func:`split_wkt_literal`.
///     LambertOutOfRange: a Lambert 2008 coordinate outside Belgium.
///     TooManyAddedVertices: splitting long edges would add more than
///         ``MAX_ADDED_VERTICES`` vertices.
///     MalformedWkt: the body does not open with a WKT geometry keyword, or
///         a coordinate tuple is not two or more numbers. The only error a
///         reader may skip rather than refuse.
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "stored_wkt_in_crs84", signature = (value))]
fn py_stored_wkt_in_crs84(value: &str) -> PyResult<String> {
    super::stored_wkt_in_crs84(value).map_err(raise)
}

/// A WKT body written as a stored ``wktLiteral`` of the system ``address``
/// names.
///
/// Coordinates are rounded without trailing zeros, exact ties away from
/// zero: Lambert 2008 to ``LAMBERT_DECIMALS`` with the address in front
/// (``<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(649999.72 670000.54)``),
/// CRS84 to ``DEGREE_DECIMALS`` as bare WKT. Separators are written ``, ``
/// and a keyword sits against its bracket: ``POINT(x y)``,
/// ``MULTIPOINT(x y, x y)``. Further ordinates (Z, M) are kept as written.
///
/// Args:
///     body: WKT without address, its coordinates already in that system.
///     address: ``LAMBERT_2008_URI`` or ``CRS84_URI``.
///
/// Returns:
///     The literal in the storage spelling.
///
/// Raises:
///     UnknownCoordinateSystem: any other address.
///     LambertOutOfRange: a Lambert 2008 coordinate outside Belgium.
///     DegreesOutOfRange: a longitude outside -180..180 or a latitude
///         outside -90..90.
///     MalformedWkt: the body does not read as WKT.
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "format_wkt_literal", signature = (body, address))]
fn py_format_wkt_literal(body: &str, address: &str) -> PyResult<String> {
    let crs = Crs::from_uri(address).ok_or_else(|| {
        raise(Reason::UnknownSystem(format!(
            "unknown coordinate-system address <{address}>"
        )))
    })?;
    super::format_wkt_literal(body, crs).map_err(raise)
}

/// A coordinate rounded to ``decimals`` and written without trailing zeros,
/// exact ties away from zero, as :func:`format_wkt_literal` writes it:
/// ``format_coordinate(649999.125, 2) == "649999.13"``.
#[cfg_attr(feature = "stubgen", gen_stub_pyfunction)]
#[pyfunction]
#[pyo3(name = "format_coordinate", signature = (value, decimals))]
fn py_format_coordinate(value: f64, decimals: usize) -> String {
    super::format_number(value, Some(decimals))
}

/// Add the functions, exceptions and constants to the extension module.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add_function(wrap_pyfunction!(py_split_wkt_literal, m)?)?;
    m.add_function(wrap_pyfunction!(py_stored_wkt_in_crs84, m)?)?;
    m.add_function(wrap_pyfunction!(py_format_wkt_literal, m)?)?;
    m.add_function(wrap_pyfunction!(py_format_coordinate, m)?)?;
    m.add("CrsError", py.get_type::<CrsError>())?;
    m.add(
        "UnknownCoordinateSystem",
        py.get_type::<UnknownCoordinateSystem>(),
    )?;
    m.add("LambertOutOfRange", py.get_type::<LambertOutOfRange>())?;
    m.add("DegreesOutOfRange", py.get_type::<DegreesOutOfRange>())?;
    m.add(
        "TooManyAddedVertices",
        py.get_type::<TooManyAddedVertices>(),
    )?;
    m.add("MalformedWkt", py.get_type::<MalformedWkt>())?;
    m.add("CRS84_URI", CRS84_URI)?;
    m.add("LAMBERT_2008_URI", LAMBERT_2008_URI)?;
    m.add("LAMBERT_DECIMALS", LAMBERT_DECIMALS)?;
    m.add("DEGREE_DECIMALS", DEGREE_DECIMALS)?;
    m.add("MAX_SEGMENT_METRES", MAX_SEGMENT_METRES)?;
    m.add("MAX_ADDED_VERTICES", MAX_ADDED_VERTICES)?;
    Ok(())
}

// `pyo3_stub_gen::create_exception!` would name a subclass's base
// `builtins.CrsError`, so the exception stubs are registered by hand.
#[cfg(feature = "stubgen")]
mod stubs {
    use super::{
        CrsError, DegreesOutOfRange, LambertOutOfRange, MalformedWkt, TooManyAddedVertices,
        UnknownCoordinateSystem,
    };
    use pyo3_stub_gen::inventory;
    use pyo3_stub_gen::type_info::PyClassInfo;
    use pyo3_stub_gen::{TypeInfo, module_variable};
    use std::any::TypeId;

    const MODULE: &str = "asset360_rust._native2";

    fn value_error() -> TypeInfo {
        TypeInfo::builtin("ValueError")
    }
    fn crs_error() -> TypeInfo {
        TypeInfo::unqualified("CrsError")
    }

    macro_rules! exception_stub {
        ($name:ident, $base:ident, $doc:expr) => {
            inventory::submit! {
                PyClassInfo {
                    pyclass_name: stringify!($name),
                    struct_id: TypeId::of::<$name>,
                    getters: &[],
                    setters: &[],
                    module: None,
                    doc: $doc,
                    bases: &[$base],
                    has_eq: false,
                    has_ord: false,
                    has_hash: false,
                    has_str: false,
                    subclass: true,
                }
            }
        };
    }

    exception_stub!(
        CrsError,
        value_error,
        "A GeoSPARQL WKT value that cannot be read, converted or written."
    );
    exception_stub!(
        UnknownCoordinateSystem,
        crs_error,
        "The value names a coordinate system not read here: an address other than CRS84 or \
         Lambert 2008, an unclosed `<`, or EWKT (`SRID=…;`)."
    );
    exception_stub!(
        LambertOutOfRange,
        crs_error,
        "A Lambert 2008 coordinate lies outside Belgium: X 440000..860000, Y 470000..840000 \
         metres."
    );
    exception_stub!(
        DegreesOutOfRange,
        crs_error,
        "A longitude, latitude pair is out of range."
    );
    exception_stub!(
        TooManyAddedVertices,
        crs_error,
        "Splitting the long edges of the geometry would add more than MAX_ADDED_VERTICES \
         vertices."
    );
    exception_stub!(
        MalformedWkt,
        crs_error,
        "The body is not a WKT geometry: no geometry keyword in front, or a coordinate tuple \
         that is not two or more numbers."
    );

    module_variable!(MODULE, "CRS84_URI", String);
    module_variable!(MODULE, "LAMBERT_2008_URI", String);
    module_variable!(MODULE, "LAMBERT_DECIMALS", usize);
    module_variable!(MODULE, "DEGREE_DECIMALS", usize);
    module_variable!(MODULE, "MAX_SEGMENT_METRES", f64);
    module_variable!(MODULE, "MAX_ADDED_VERTICES", usize);
}

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::types::PyDict;
    use std::ffi::CString;

    /// The Python surface as the backend calls it: the functions, the
    /// exception classes it tells apart, and the constants.
    #[test]
    fn python_reads_and_writes_literals_with_reasons() {
        Python::initialize();
        Python::attach(|py| {
            let module = PyModule::new(py, "asset360_rust").unwrap();
            register(&module).unwrap();
            let globals = PyDict::new(py);
            globals.set_item("crs", module).unwrap();
            let script = CString::new(
                r#"
L = crs.LAMBERT_2008_URI
assert L == "http://www.opengis.net/def/crs/EPSG/0/3812"
assert crs.CRS84_URI == "http://www.opengis.net/def/crs/OGC/1.3/CRS84"
assert (crs.LAMBERT_DECIMALS, crs.DEGREE_DECIMALS) == (2, 7)
assert (crs.MAX_SEGMENT_METRES, crs.MAX_ADDED_VERTICES) == (500.0, 20000)

for refusal in ("UnknownCoordinateSystem", "LambertOutOfRange", "DegreesOutOfRange",
                "TooManyAddedVertices", "MalformedWkt"):
    assert issubclass(getattr(crs, refusal), crs.CrsError), refusal
assert issubclass(crs.CrsError, ValueError)

assert crs.split_wkt_literal(f" <{L}> POINT(1 2) ") == (L, "POINT(1 2)")
assert crs.split_wkt_literal("POINT(4 50)") == (None, "POINT(4 50)")

def raised(function, *args):
    try:
        function(*args)
    except crs.CrsError as error:
        return type(error).__name__, str(error)
    raise AssertionError(f"{function.__name__}{args} raised nothing")

assert raised(crs.split_wkt_literal, "<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(4 50)") == (
    "UnknownCoordinateSystem",
    "unknown coordinate-system address <http://www.opengis.net/def/crs/EPSG/0/4326>",
)
assert raised(crs.stored_wkt_in_crs84, "SRID=4326;POINT(4 50)")[0] == "UnknownCoordinateSystem"
assert raised(crs.stored_wkt_in_crs84, f"<{L}> POINT(650000 900000)")[0] == "LambertOutOfRange"
zigzag = ", ".join(["440000 470000, 860000 840000"] * 12 + ["440000 470000"])
assert raised(crs.stored_wkt_in_crs84, f"<{L}> LINESTRING({zigzag})")[0] == "TooManyAddedVertices"
assert raised(crs.stored_wkt_in_crs84, "POINT(4 x)")[0] == "MalformedWkt"
assert raised(crs.stored_wkt_in_crs84, f"<{L}> 650000 670000")[0] == "MalformedWkt"

body = crs.stored_wkt_in_crs84(f"<{L}> LINESTRING(650000 670000, 651200 670000)")
assert body.startswith("LINESTRING(4.") and body.count(",") == 3, body
assert crs.stored_wkt_in_crs84("POINT(4.123456789 50.1)") == "POINT(4.123456789 50.1)"

assert crs.format_wkt_literal("POINT(649999.125 670000.5449)", L) == f"<{L}> POINT(649999.13 670000.54)"
assert crs.format_wkt_literal("POLYGON((-0.12890625 50, 1 50, 1 51, -0.12890625 50))", crs.CRS84_URI) == (
    "POLYGON((-0.1289063 50, 1 50, 1 51, -0.1289063 50))"
)
assert raised(crs.format_wkt_literal, "POINT(1 2)", "EPSG:3812")[0] == "UnknownCoordinateSystem"
assert raised(crs.format_wkt_literal, "POINT(4 91)", crs.CRS84_URI)[0] == "DegreesOutOfRange"
assert crs.format_coordinate(649999.125, 2) == "649999.13"
assert crs.format_coordinate(650000.001, 2) == "650000"
"#,
            )
            .unwrap();
            if let Err(error) = py.run(&script, Some(&globals), None) {
                panic!("{error}");
            }
        });
    }
}
