//! Coordinate reference systems of GeoSPARQL WKT literals.
//!
//! A GeoSPARQL `wktLiteral` may name its coordinate system in front of the
//! shape, `<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(649999.72 670000.54)`;
//! without that address it is CRS84 (longitude, latitude in degrees). Two
//! systems are known here:
//!
//! - CRS84, longitude then latitude in degrees;
//! - Belgian Lambert 2008 (EPSG:3812), X (easting) then Y (northing) in metres.
//!
//! Lambert 2008 sits on ETRS89. ETRS89 and WGS84 degrees are treated as
//! identical, as PROJ itself does by default ("ETRS89 to WGS 84 (1)" is a null
//! transformation). The conversion is the closed-form Lambert Conformal Conic
//! (2SP) of EPSG Guidance Note 7-2 on the GRS80 ellipsoid: no projection
//! library and no grid, so it compiles to WebAssembly.
//!
//! WKT bodies are rewritten at text level: every coordinate tuple between
//! `(`, `,` and `)` has its first two numbers converted and any further
//! ordinates (Z, M) kept as written.

/// The address of CRS84, the default system of a `wktLiteral`.
pub const CRS84_URI: &str = "http://www.opengis.net/def/crs/OGC/1.3/CRS84";

/// The address of Belgian Lambert 2008.
pub const LAMBERT_2008_URI: &str = "http://www.opengis.net/def/crs/EPSG/0/3812";

/// Decimals Lambert 2008 X and Y are written with: 1 cm.
pub const LAMBERT_DECIMALS: usize = 2;

/// Decimals longitude and latitude are written with: about 1 cm.
pub const DEGREE_DECIMALS: usize = 7;

/// A coordinate system a `wktLiteral` can be written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crs {
    /// Longitude then latitude, degrees.
    Crs84,
    /// Belgian Lambert 2008 (EPSG:3812): X then Y, metres.
    Lambert2008,
}

impl Crs {
    /// The address this system is named by in front of a WKT body.
    pub fn uri(self) -> &'static str {
        match self {
            Crs::Crs84 => CRS84_URI,
            Crs::Lambert2008 => LAMBERT_2008_URI,
        }
    }

    fn from_uri(uri: &str) -> Option<Self> {
        match uri.trim() {
            CRS84_URI => Some(Crs::Crs84),
            LAMBERT_2008_URI => Some(Crs::Lambert2008),
            _ => None,
        }
    }
}

/// The coordinate system and the trimmed WKT body of a `wktLiteral` value.
///
/// No address means CRS84. `None` for an address of any other system, or an
/// unclosed `<`.
pub fn split_wkt_literal(value: &str) -> Option<(Crs, &str)> {
    let value = value.trim();
    match value.strip_prefix('<') {
        Some(rest) => {
            let (uri, body) = rest.split_once('>')?;
            Some((Crs::from_uri(uri)?, body.trim()))
        }
        None => Some((Crs::Crs84, value)),
    }
}

/// The WKT body of a `wktLiteral` value in CRS84 degrees, rounded to
/// [`DEGREE_DECIMALS`] when converted from Lambert 2008. A CRS84 body comes
/// back as written. `None` for an unknown system or an unreadable Lambert
/// 2008 body.
pub fn wkt_body_in_crs84(value: &str) -> Option<String> {
    match split_wkt_literal(value)? {
        (Crs::Crs84, body) => Some(body.to_owned()),
        (Crs::Lambert2008, body) => map_wkt_coordinates(
            body,
            |x, y| Some(lambert2008_to_lon_lat(x, y)),
            Some(DEGREE_DECIMALS),
        ),
    }
}

/// The WKT body with every coordinate tuple's first two numbers replaced by
/// `convert(first, second)`, formatted with `decimals` (trailing zeros
/// dropped) or, with `None`, in full precision.
///
/// `None` when the body is not a sequence of keywords and numeric tuples, a
/// tuple has fewer than two numbers, or `convert` refuses a tuple.
pub fn map_wkt_coordinates(
    body: &str,
    mut convert: impl FnMut(f64, f64) -> Option<(f64, f64)>,
    decimals: Option<usize>,
) -> Option<String> {
    let mut out = String::with_capacity(body.len());
    let mut segment_start = 0;
    for (index, delimiter) in body.char_indices() {
        if !matches!(delimiter, '(' | ')' | ',') {
            continue;
        }
        write_segment(
            &body[segment_start..index],
            &mut convert,
            decimals,
            &mut out,
        )?;
        if delimiter == ',' {
            out.push_str(", ");
        } else {
            out.push(delimiter);
        }
        segment_start = index + 1;
    }
    write_segment(&body[segment_start..], &mut convert, decimals, &mut out)?;
    Some(out)
}

/// One stretch of WKT between delimiters: empty, a keyword (`POLYGON`,
/// `POINT Z`, `EMPTY`) kept as written, or a coordinate tuple converted.
fn write_segment(
    segment: &str,
    convert: &mut impl FnMut(f64, f64) -> Option<(f64, f64)>,
    decimals: Option<usize>,
    out: &mut String,
) -> Option<()> {
    let segment = segment.trim();
    let Some(first) = segment.chars().next() else {
        return Some(());
    };
    if first.is_ascii_alphabetic() {
        out.push_str(segment);
        return Some(());
    }
    let mut numbers = segment.split_whitespace();
    let a: f64 = numbers.next()?.parse().ok()?;
    let b: f64 = numbers.next()?.parse().ok()?;
    let (a, b) = convert(a, b)?;
    out.push_str(&format_number(a, decimals));
    out.push(' ');
    out.push_str(&format_number(b, decimals));
    for rest in numbers {
        rest.parse::<f64>().ok()?;
        out.push(' ');
        out.push_str(rest);
    }
    Some(())
}

/// `value` rounded to `decimals`, without trailing zeros; full precision for
/// `None`.
pub fn format_number(value: f64, decimals: Option<usize>) -> String {
    let Some(decimals) = decimals else {
        return value.to_string();
    };
    let mut text = format!("{value:.decimals$}");
    if text.contains('.') {
        let trimmed = text.trim_end_matches('0').trim_end_matches('.').len();
        text.truncate(trimmed);
    }
    if text == "-0" {
        text = "0".to_owned();
    }
    text
}

/// `value` rounded to `decimals`.
pub fn round_to(value: f64, decimals: usize) -> f64 {
    format_number(value, Some(decimals))
        .parse()
        .unwrap_or(value)
}

/// Whether a longitude, latitude pair is in range for projection. The poles
/// are excluded: the Lambert projection sends them to infinity.
pub fn lon_lat_in_range(longitude: f64, latitude: f64) -> bool {
    (-180.0..=180.0).contains(&longitude) && latitude > -90.0 && latitude < 90.0
}

/// The constants of the EPSG:3812 projection, derived from its defining
/// parameters on GRS80.
struct Lambert2008 {
    e: f64,
    n: f64,
    a_f: f64,
    r_f: f64,
    lambda_0: f64,
}

/// GRS80 semi-major axis, metres.
const GRS80_A: f64 = 6_378_137.0;
/// GRS80 inverse flattening.
const GRS80_INVERSE_FLATTENING: f64 = 298.257_222_101;
/// EPSG:3812 false easting and northing, metres.
const FALSE_EASTING: f64 = 649_328.0;
const FALSE_NORTHING: f64 = 665_262.0;

fn degrees(d: f64, m: f64, s: f64) -> f64 {
    (d + m / 60.0 + s / 3600.0).to_radians()
}

impl Lambert2008 {
    fn new() -> Self {
        let f = 1.0 / GRS80_INVERSE_FLATTENING;
        let e = (f * (2.0 - f)).sqrt();
        // Standard parallels 49°50' and 51°10', false origin 50°47'52.134" N
        // 4°21'33.177" E (EPSG:3812).
        let phi_1 = degrees(49.0, 50.0, 0.0);
        let phi_2 = degrees(51.0, 10.0, 0.0);
        let phi_f = degrees(50.0, 47.0, 52.134);
        let lambda_0 = degrees(4.0, 21.0, 33.177);
        let m = |phi: f64| phi.cos() / (1.0 - (e * phi.sin()).powi(2)).sqrt();
        let t = |phi: f64| {
            let es = e * phi.sin();
            (std::f64::consts::FRAC_PI_4 - phi / 2.0).tan()
                / ((1.0 - es) / (1.0 + es)).powf(e / 2.0)
        };
        let n = (m(phi_1).ln() - m(phi_2).ln()) / (t(phi_1).ln() - t(phi_2).ln());
        let big_f = m(phi_1) / (n * t(phi_1).powf(n));
        let a_f = GRS80_A * big_f;
        let r_f = a_f * t(phi_f).powf(n);
        Self {
            e,
            n,
            a_f,
            r_f,
            lambda_0,
        }
    }

    fn t(&self, phi: f64) -> f64 {
        let es = self.e * phi.sin();
        (std::f64::consts::FRAC_PI_4 - phi / 2.0).tan()
            / ((1.0 - es) / (1.0 + es)).powf(self.e / 2.0)
    }

    fn forward(&self, longitude: f64, latitude: f64) -> (f64, f64) {
        let r = self.a_f * self.t(latitude.to_radians()).powf(self.n);
        let theta = self.n * (longitude.to_radians() - self.lambda_0);
        (
            FALSE_EASTING + r * theta.sin(),
            FALSE_NORTHING + self.r_f - r * theta.cos(),
        )
    }

    fn inverse(&self, x: f64, y: f64) -> (f64, f64) {
        let dx = x - FALSE_EASTING;
        let dy = self.r_f - (y - FALSE_NORTHING);
        let r = (dx * dx + dy * dy).sqrt();
        let theta = dx.atan2(dy);
        let t = (r / self.a_f).powf(1.0 / self.n);
        let mut phi = std::f64::consts::FRAC_PI_2 - 2.0 * t.atan();
        for _ in 0..20 {
            let es = self.e * phi.sin();
            let next = std::f64::consts::FRAC_PI_2
                - 2.0 * (t * ((1.0 - es) / (1.0 + es)).powf(self.e / 2.0)).atan();
            let converged = (next - phi).abs() < 1e-15;
            phi = next;
            if converged {
                break;
            }
        }
        (
            (theta / self.n + self.lambda_0).to_degrees(),
            phi.to_degrees(),
        )
    }
}

/// Lambert 2008 X, Y (metres) of a longitude, latitude (degrees). Not rounded.
pub fn lon_lat_to_lambert2008(longitude: f64, latitude: f64) -> (f64, f64) {
    Lambert2008::new().forward(longitude, latitude)
}

/// Longitude, latitude (degrees) of a Lambert 2008 X, Y (metres). Not rounded.
pub fn lambert2008_to_lon_lat(x: f64, y: f64) -> (f64, f64) {
    Lambert2008::new().inverse(x, y)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expected values from pyproj 3.8.0 / PROJ 9.8.1,
    /// `Transformer.from_crs("EPSG:4258", "EPSG:3812", always_xy=True)`.
    const PROJ_POINTS: [(&str, f64, f64, f64, f64); 3] = [
        (
            "Brussels",
            4.3517,
            50.8467,
            648_798.695_427_433_7,
            670_699.950_487_869_1,
        ),
        (
            "Ostend",
            2.9186,
            51.2254,
            548_695.936_704_061_7,
            713_805.226_483_056_7,
        ),
        (
            "Arlon",
            5.8167,
            49.6833,
            754_505.030_990_852_4,
            542_327.824_149_844_8,
        ),
    ];

    /// A millimetre, and the longitude/latitude angle it spans (well under
    /// 1e-7 degrees).
    const MM: f64 = 0.001;
    const MM_DEGREES: f64 = 1e-8;

    #[test]
    fn known_belgian_points_match_proj_both_ways() {
        for (name, lon, lat, x, y) in PROJ_POINTS {
            let (got_x, got_y) = lon_lat_to_lambert2008(lon, lat);
            assert!(
                (got_x - x).abs() < MM && (got_y - y).abs() < MM,
                "{name}: forward gave {got_x} {got_y}, PROJ {x} {y}"
            );
            let (got_lon, got_lat) = lambert2008_to_lon_lat(x, y);
            assert!(
                (got_lon - lon).abs() < MM_DEGREES && (got_lat - lat).abs() < MM_DEGREES,
                "{name}: inverse gave {got_lon} {got_lat}, PROJ {lon} {lat}"
            );
        }
        // The false origin itself (pyproj: 4.35921583333333, 50.79781500000001).
        let (lon, lat) = lambert2008_to_lon_lat(FALSE_EASTING, FALSE_NORTHING);
        assert!((lon - 4.359_215_833_333_33).abs() < MM_DEGREES);
        assert!((lat - 50.797_815).abs() < MM_DEGREES);
    }

    #[test]
    fn reads_the_address_in_front_of_the_shape() {
        assert_eq!(
            split_wkt_literal(" <http://www.opengis.net/def/crs/EPSG/0/3812> POINT(1 2) "),
            Some((Crs::Lambert2008, "POINT(1 2)"))
        );
        assert_eq!(
            split_wkt_literal("<http://www.opengis.net/def/crs/OGC/1.3/CRS84>POINT(4 50)"),
            Some((Crs::Crs84, "POINT(4 50)"))
        );
        assert_eq!(
            split_wkt_literal("POINT(4 50)"),
            Some((Crs::Crs84, "POINT(4 50)"))
        );
        // EPSG:4326 is latitude-first by definition; it is not CRS84.
        assert_eq!(
            split_wkt_literal("<http://www.opengis.net/def/crs/EPSG/0/4326> POINT(4 50)"),
            None
        );
        assert_eq!(
            split_wkt_literal("<http://www.opengis.net/def/crs/EPSG/0/3812 POINT(1 2)"),
            None
        );
    }

    #[test]
    fn rewrites_every_coordinate_of_any_shape() {
        let swap = |a: f64, b: f64| Some((b, a));
        assert_eq!(
            map_wkt_coordinates(
                "MULTIPOLYGON(((0 1,2 3,4 5,0 1)),((6 7, 8 9, 6 7)))",
                swap,
                Some(2)
            )
            .as_deref(),
            Some("MULTIPOLYGON(((1 0, 3 2, 5 4, 1 0)), ((7 6, 9 8, 7 6)))")
        );
        // Z ordinates are kept as written; keywords and EMPTY pass through.
        assert_eq!(
            map_wkt_coordinates(
                "GEOMETRYCOLLECTION(POINT Z(1 2 3.50),LINESTRING EMPTY)",
                swap,
                None
            )
            .as_deref(),
            Some("GEOMETRYCOLLECTION(POINT Z(2 1 3.50), LINESTRING EMPTY)")
        );
        assert_eq!(map_wkt_coordinates("POINT(1)", swap, None), None);
        assert_eq!(map_wkt_coordinates("POINT(1 x)", swap, None), None);
    }

    #[test]
    fn lambert_body_reads_as_rounded_degrees() {
        assert_eq!(
            wkt_body_in_crs84(
                "<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(649999.72 670000.54)"
            )
            .as_deref(),
            // pyproj: 4.368752611705384, 50.840412437913685
            Some("POINT(4.3687526 50.8404124)")
        );
        assert_eq!(
            wkt_body_in_crs84("POINT(4.123456789 50.1)").as_deref(),
            Some("POINT(4.123456789 50.1)")
        );
    }

    #[test]
    fn rounding_drops_trailing_zeros_and_negative_zero() {
        assert_eq!(format_number(649_999.719_987_584_3, Some(2)), "649999.72");
        assert_eq!(format_number(650_000.001, Some(2)), "650000");
        assert_eq!(format_number(-0.000_000_01, Some(7)), "0");
        assert_eq!(
            round_to(4.368_752_611_705_384, DEGREE_DECIMALS),
            4.368_752_6
        );
    }
}
