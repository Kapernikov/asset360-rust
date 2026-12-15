//! MiniJinja wasm bindings adapted from the upstream `minijinja-js` crate.
//! This copy is gated behind the `minijinja-wasm` feature so the dependency
//! is only compiled for wasm targets.
#![allow(non_snake_case)]

use std::collections::BTreeMap;

use fragile::Fragile;
use js_sys::{Array, Function, Object};
use minijinja::{self as mj, Error, ErrorKind, Value};
use wasm_bindgen::prelude::*;

/// Represents a MiniJinja environment tailored for asset360 bindings.
#[wasm_bindgen]
#[derive(Clone)]
pub struct MiniJinjaEnvironment {
    inner: mj::Environment<'static>,
}

impl Default for MiniJinjaEnvironment {
    fn default() -> Self {
        Self::new()
    }
}

#[wasm_bindgen]
impl MiniJinjaEnvironment {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        let mut inner = mj::Environment::new();
        minijinja_contrib::add_to_environment(&mut inner);
        inner.add_filter("wkt_point_coordinates", wkt_point_coordinates);
        Self { inner }
    }

    /// Registers a new template by name and source.
    pub fn addTemplate(&mut self, name: &str, source: &str) -> Result<(), JsError> {
        self.inner
            .add_template_owned(name.to_string(), source.to_string())
            .map_err(convert_error)
    }

    /// Removes a template by name.
    pub fn removeTemplate(&mut self, name: &str) {
        self.inner.remove_template(name);
    }

    /// Clears all templates from the environment.
    pub fn clearTemplates(&mut self) {
        self.inner.clear_templates();
    }

    /// Renders a registered template by name with the given context.
    pub fn renderTemplate(&mut self, name: &str, ctx: JsValue) -> Result<String, JsError> {
        let ctx = js_to_mj_value(ctx)?;
        let t = self.inner.get_template(name).map_err(convert_error)?;
        t.render(ctx).map_err(convert_error)
    }

    /// Renders a string template with the given context.
    pub fn renderStr(&mut self, source: &str, ctx: JsValue) -> Result<String, JsError> {
        let ctx = js_to_mj_value(ctx)?;
        self.inner.render_str(source, ctx).map_err(convert_error)
    }

    /// Like `renderStr` but with a named template for auto escape detection.
    pub fn renderNamedStr(
        &mut self,
        name: &str,
        source: &str,
        ctx: JsValue,
    ) -> Result<String, JsError> {
        let ctx = js_to_mj_value(ctx)?;
        self.inner
            .render_named_str(name, source, ctx)
            .map_err(convert_error)
    }

    /// Evaluates an expression with the given context.
    pub fn evalExpr(&mut self, expr: &str, ctx: JsValue) -> Result<JsValue, JsError> {
        let ctx = js_to_mj_value(ctx)?;
        let e = self.inner.compile_expression(expr).map_err(convert_error)?;
        let result = e.eval(ctx).map_err(convert_error)?;
        serde_wasm_bindgen::to_value(&result).map_err(|err| JsError::new(&err.to_string()))
    }

    /// Registers a filter function.
    pub fn addFilter(&mut self, name: &str, func: Function) {
        self.inner
            .add_filter(name.to_string(), create_js_callback(func));
    }

    /// Registers a test function.
    pub fn addTest(&mut self, name: &str, func: Function) {
        self.inner
            .add_test(name.to_string(), create_js_callback(func));
    }

    /// Enables python compatibility.
    pub fn enablePyCompat(&mut self) {
        self.inner
            .set_unknown_method_callback(minijinja_contrib::pycompat::unknown_method_callback);
    }

    /// Enables or disables debug mode.
    #[wasm_bindgen(getter)]
    pub fn debug(&self) -> bool {
        self.inner.debug()
    }

    #[wasm_bindgen(setter)]
    pub fn set_debug(&mut self, yes: bool) {
        self.inner.set_debug(yes);
    }

    /// Enables or disables block trimming.
    #[wasm_bindgen(getter)]
    pub fn trimBlocks(&self) -> bool {
        self.inner.trim_blocks()
    }

    #[wasm_bindgen(setter)]
    pub fn set_trimBlocks(&mut self, yes: bool) {
        self.inner.set_trim_blocks(yes);
    }

    /// Enables or disables the lstrip blocks feature.
    #[wasm_bindgen(getter)]
    pub fn lstripBlocks(&self) -> bool {
        self.inner.lstrip_blocks()
    }

    #[wasm_bindgen(setter)]
    pub fn set_lstripBlocks(&mut self, yes: bool) {
        self.inner.set_lstrip_blocks(yes);
    }

    /// Enables or disables automatic trailing newline preservation.
    #[wasm_bindgen(getter)]
    pub fn keepTrailingNewline(&self) -> bool {
        self.inner.keep_trailing_newline()
    }

    #[wasm_bindgen(setter)]
    pub fn set_keepTrailingNewline(&mut self, yes: bool) {
        self.inner.set_keep_trailing_newline(yes);
    }

    /// Configures undefined behavior policy.
    #[wasm_bindgen(getter)]
    pub fn undefinedBehavior(&self) -> UndefinedBehavior {
        self.inner.undefined_behavior().into()
    }

    #[wasm_bindgen(setter)]
    pub fn set_undefinedBehavior(&mut self, value: UndefinedBehavior) -> Result<(), JsError> {
        self.inner.set_undefined_behavior(value.into());
        Ok(())
    }

    /// Configures the max-fuel for template evaluation.
    #[wasm_bindgen(getter)]
    pub fn fuel(&self) -> Option<u32> {
        self.inner.fuel().map(|x| x as u32)
    }

    #[wasm_bindgen(setter)]
    pub fn set_fuel(&mut self, value: Option<u32>) {
        self.inner.set_fuel(value.map(|x| x as u64));
    }

    /// Registers a value as global.
    #[wasm_bindgen]
    pub fn addGlobal(&mut self, name: &str, value: JsValue) -> Result<(), JsError> {
        self.inner
            .add_global(name.to_string(), js_to_mj_value(value)?);
        Ok(())
    }

    /// Removes a global again.
    #[wasm_bindgen]
    pub fn removeGlobal(&mut self, name: &str) {
        self.inner.remove_global(name);
    }
}

#[wasm_bindgen]
#[derive(Copy, Clone, Debug)]
pub enum UndefinedBehavior {
    Strict = "strict",
    Chainable = "chainable",
    Lenient = "lenient",
    SemiStrict = "semi_strct",
}

impl From<mj::UndefinedBehavior> for UndefinedBehavior {
    fn from(value: mj::UndefinedBehavior) -> Self {
        match value {
            mj::UndefinedBehavior::Strict => UndefinedBehavior::Strict,
            mj::UndefinedBehavior::Chainable => UndefinedBehavior::Chainable,
            mj::UndefinedBehavior::Lenient => UndefinedBehavior::Lenient,
            mj::UndefinedBehavior::SemiStrict => UndefinedBehavior::SemiStrict,
            _ => unreachable!(),
        }
    }
}

impl From<UndefinedBehavior> for mj::UndefinedBehavior {
    fn from(value: UndefinedBehavior) -> Self {
        match value {
            UndefinedBehavior::Strict => mj::UndefinedBehavior::Strict,
            UndefinedBehavior::Chainable => mj::UndefinedBehavior::Chainable,
            UndefinedBehavior::Lenient => mj::UndefinedBehavior::Lenient,
            UndefinedBehavior::SemiStrict => mj::UndefinedBehavior::SemiStrict,
            _ => unreachable!(),
        }
    }
}

fn convert_error(err: minijinja::Error) -> JsError {
    console_error_panic_hook::set_once();

    JsError::new(&format!("{:#}", err))
}

fn js_to_mj_value(value: JsValue) -> Result<Value, JsError> {
    if value.is_function() {
        Ok(Value::from_function(create_js_callback(Function::from(
            value,
        ))))
    } else if value.is_array() {
        let arr = Array::from(&value);
        let mut rv = Vec::new();
        for i in 0..arr.length() {
            rv.push(js_to_mj_value(arr.get(i))?);
        }
        Ok(Value::from(rv))
    } else if value.is_object() {
        let obj = Object::from(value);
        let entries = Object::entries(&obj);
        let mut map = BTreeMap::new();
        for i in 0..entries.length() {
            let entry = Array::from(&entries.get(i));
            let key = entry.get(0);
            let value = entry.get(1);
            map.insert(js_to_mj_value(key)?, js_to_mj_value(value)?);
        }
        Ok(Value::from(map))
    } else {
        Ok(serde_wasm_bindgen::from_value(value)?)
    }
}

fn create_js_callback(func: Function) -> impl Fn(&[Value]) -> Result<Value, Error> {
    let fragile_func = Fragile::new(func);
    move |args: &[Value]| -> Result<Value, Error> {
        let values = js_sys::Array::new();
        for arg in args {
            values.push(&serde_wasm_bindgen::to_value(arg).map_err(|err| {
                Error::new(
                    ErrorKind::InvalidOperation,
                    format!("failed to convert argument: {}", err),
                )
            })?);
        }
        let func = fragile_func.get();
        let rv = func.apply(&JsValue::null(), &values).unwrap();
        let ctx: Value = js_to_mj_value(rv).map_err(|err| {
            Error::new(
                ErrorKind::InvalidOperation,
                format!("failed to convert result: {:?}", err),
            )
        })?;
        Ok(ctx)
    }
}

/// `wkt | wkt_point_coordinates` gives the coordinates of a WKT point as
/// `{longitude, latitude, x, y}`: CRS84 degrees and Belgian Lambert 2008
/// (EPSG:3812) metres.
///
/// Reads a GeoSPARQL literal in Lambert 2008
/// (`<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(x y)`) or in CRS84
/// (`<http://www.opengis.net/def/crs/OGC/1.3/CRS84> POINT(lon lat)`, or
/// `POINT(lon lat)` without address, optionally prefixed with `SRID=4326;`).
/// The pair the point is written in comes back as written; the converted
/// pair is rounded to 7 decimals for degrees and 2 for metres (about 1 cm).
/// A pole has no `x` and `y`: the projection is undefined there.
/// None, undefined or an empty string gives none; any other value is an error.
fn wkt_point_coordinates(value: Value) -> Result<Value, Error> {
    use crate::crs::{
        Crs, DEGREE_DECIMALS, LAMBERT_DECIMALS, lambert2008_to_lon_lat, lon_lat_in_range,
        lon_lat_to_lambert2008, round_to,
    };
    if value.is_none() || value.is_undefined() {
        return Ok(Value::from(()));
    }
    let Some(raw) = value.as_str() else {
        return Err(invalid_wkt_point(&value.to_string()));
    };
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(Value::from(()));
    }
    let (crs, first, second) = parse_wkt_point(raw).ok_or_else(|| invalid_wkt_point(raw))?;
    let (longitude, latitude, lambert) = match crs {
        Crs::Crs84 => {
            // The projection is undefined at the poles: no x and y there.
            let lambert = lon_lat_in_range(first, second).then(|| {
                let (x, y) = lon_lat_to_lambert2008(first, second);
                (round_to(x, LAMBERT_DECIMALS), round_to(y, LAMBERT_DECIMALS))
            });
            (first, second, lambert)
        }
        Crs::Lambert2008 => {
            let (longitude, latitude) = lambert2008_to_lon_lat(first, second);
            (
                round_to(longitude, DEGREE_DECIMALS),
                round_to(latitude, DEGREE_DECIMALS),
                Some((first, second)),
            )
        }
    };
    let mut map = BTreeMap::new();
    map.insert("longitude".to_string(), Value::from(longitude));
    map.insert("latitude".to_string(), Value::from(latitude));
    if let Some((x, y)) = lambert {
        map.insert("x".to_string(), Value::from(x));
        map.insert("y".to_string(), Value::from(y));
    }
    Ok(Value::from(map))
}

/// The system and the two numbers of a WKT point, checked for range.
fn parse_wkt_point(raw: &str) -> Option<(crate::crs::Crs, f64, f64)> {
    use crate::crs::{Crs, split_wkt_literal};
    let (crs, geometry) = match raw.split_once(';') {
        Some((srid, geometry)) => {
            let (key, code) = srid.trim().split_once('=')?;
            if !key.trim().eq_ignore_ascii_case("SRID") || code.trim() != "4326" {
                return None;
            }
            (Crs::Crs84, geometry.trim())
        }
        None => split_wkt_literal(raw)?,
    };
    let keyword = geometry.get(..5)?;
    if !keyword.eq_ignore_ascii_case("POINT") {
        return None;
    }
    let body = geometry[5..].trim();
    let inner = body.strip_prefix('(')?.strip_suffix(')')?;
    let mut parts = inner.split_whitespace();
    let first: f64 = parts.next()?.parse().ok()?;
    let second: f64 = parts.next()?.parse().ok()?;
    let in_range = match crs {
        Crs::Crs84 => (-180.0..=180.0).contains(&first) && (-90.0..=90.0).contains(&second),
        Crs::Lambert2008 => first.is_finite() && second.is_finite(),
    };
    if parts.next().is_some() || !in_range {
        return None;
    }
    Some((crs, first, second))
}

fn invalid_wkt_point(raw: &str) -> Error {
    Error::new(
        ErrorKind::InvalidOperation,
        format!("wkt_point_coordinates: not a WKT point in CRS84 or EPSG:3812: {raw}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(template: &str, wkt: Value) -> Result<String, Error> {
        let mut env = mj::Environment::new();
        env.add_filter("wkt_point_coordinates", wkt_point_coordinates);
        env.render_str(template, mj::context! { wkt })
    }

    const COORDINATES: &str = "{% set p = wkt | wkt_point_coordinates %}{% if p %}{{ p.longitude }} {{ p.latitude }}{% else %}none{% endif %}";

    #[test]
    fn reads_longitude_and_latitude_by_name() {
        for wkt in [
            "SRID=4326;POINT(4.35 50.85)",
            "POINT(4.35 50.85)",
            " srid=4326 ; point ( 4.35  50.85 ) ",
        ] {
            assert_eq!(
                render(COORDINATES, Value::from(wkt)).unwrap(),
                "4.35 50.85",
                "{wkt}"
            );
        }
    }

    /// Expected values from pyproj 3.8.0: EPSG:4258 longitude 4.3517,
    /// latitude 50.8467 is EPSG:3812 648798.6954274337, 670699.9504878691.
    #[test]
    fn reads_lambert_2008_and_adds_x_and_y() {
        const ALL: &str = "{% set p = wkt | wkt_point_coordinates %}{{ p.longitude }} {{ p.latitude }} {{ p.x }} {{ p.y }}";
        assert_eq!(
            render(
                ALL,
                Value::from(
                    "<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(648798.6954274337 670699.9504878691)"
                )
            )
            .unwrap(),
            "4.3517 50.8467 648798.6954274337 670699.9504878691"
        );
        for wkt in [
            "POINT(4.3517 50.8467)",
            "SRID=4326;POINT(4.3517 50.8467)",
            "<http://www.opengis.net/def/crs/OGC/1.3/CRS84> POINT(4.3517 50.8467)",
        ] {
            assert_eq!(
                render(ALL, Value::from(wkt)).unwrap(),
                "4.3517 50.8467 648798.7 670699.95",
                "{wkt}"
            );
        }
    }

    /// A pole is a valid CRS84 point; Lambert 2008 has no x and y for it.
    #[test]
    fn a_pole_has_longitude_and_latitude_only() {
        assert_eq!(
            render(
                "{% set p = wkt | wkt_point_coordinates %}{{ p.latitude }} {% if p.x is defined %}x{% else %}no x{% endif %}",
                Value::from("POINT(0 90)")
            )
            .unwrap(),
            "90.0 no x"
        );
    }

    #[test]
    fn missing_value_gives_none() {
        for wkt in [
            Value::from(()),
            Value::UNDEFINED,
            Value::from(""),
            Value::from("  "),
        ] {
            assert_eq!(render(COORDINATES, wkt).unwrap(), "none");
        }
    }

    #[test]
    fn falls_back_to_the_second_point_when_the_first_is_missing() {
        let mut env = mj::Environment::new();
        env.add_filter("wkt_point_coordinates", wkt_point_coordinates);
        let out = env
            .render_str(
                "{% set p = (gps | wkt_point_coordinates) or (kpm | wkt_point_coordinates) %}{{ p.latitude }}",
                mj::context! { gps => Value::from(()), kpm => "SRID=4326;POINT(4.4 51.2)" },
            )
            .unwrap();
        assert_eq!(out, "51.2");
    }

    #[test]
    fn malformed_or_other_crs_is_an_error() {
        for wkt in [
            "SRID=31370;POINT(150000 170000)",
            "SRID=3812;POINT(650000 670000)",
            "<http://www.opengis.net/def/crs/EPSG/0/31370> POINT(150000 170000)",
            "POINT(150000 170000)",
            "POINT(4.35)",
            "POINT(4.35 50.85 12)",
            "POINT EMPTY",
            "POLYGON((0 0,1 0,1 1,0 0))",
            "not wkt",
        ] {
            assert!(render(COORDINATES, Value::from(wkt)).is_err(), "{wkt}");
        }
        assert!(render(COORDINATES, Value::from(42)).is_err());
    }
}
