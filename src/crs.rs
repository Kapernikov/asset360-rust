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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

    /// The system an address names, compared exactly as `spargeo` compares
    /// it: an address with spaces inside the brackets names nothing.
    fn from_uri(uri: &str) -> Option<Self> {
        match uri {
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

/// The WKT body of a `wktLiteral` value in CRS84 degrees, in full precision.
/// A CRS84 body comes back as written. `None` for an unknown system or an
/// unreadable Lambert 2008 body.
pub fn wkt_body_in_crs84(value: &str) -> Option<String> {
    let (crs, body) = split_wkt_literal(value)?;
    convert_wkt_body(body, crs, Crs::Crs84, None)
}

/// The longest segment, in metres, a line or ring keeps when its WKT body is
/// converted to another system. A straight edge in one system is curved in
/// the other; converting only the vertices of a long edge would move its
/// middle (about 1.6 km for an edge across Belgium in Lambert 2008), so
/// longer edges get vertices added first. At 500 m the remaining gap is
/// under a centimetre.
pub const MAX_SEGMENT_METRES: f64 = 500.0;

/// The most vertices one WKT body may gain from splitting long edges: about
/// 10,000 km of edges. Belgium's border gains about 3,000. A body that would
/// gain more is refused, so a short query cannot make the server build a
/// huge geometry.
pub const MAX_ADDED_VERTICES: usize = 20_000;

/// The Lambert 2008 coordinates read, in metres: the EPSG:3812 area of use
/// plus about 50 km, the same range the consolidator frontend accepts.
pub const LAMBERT_X_RANGE: std::ops::RangeInclusive<f64> = 440_000.0..=860_000.0;
pub const LAMBERT_Y_RANGE: std::ops::RangeInclusive<f64> = 470_000.0..=840_000.0;

/// Whether a Lambert 2008 X, Y lies in [`LAMBERT_X_RANGE`] and
/// [`LAMBERT_Y_RANGE`].
pub fn lambert_in_range(x: f64, y: f64) -> bool {
    LAMBERT_X_RANGE.contains(&x) && LAMBERT_Y_RANGE.contains(&y)
}

/// Metres per degree of latitude, near enough to size the pieces of an edge.
const METRES_PER_DEGREE: f64 = 111_320.0;

/// A WKT body written in `from`, converted to `to` and formatted with
/// `decimals` (full precision for `None`). Lines and rings get extra
/// vertices so that no segment is longer than [`MAX_SEGMENT_METRES`] before
/// converting. The same system gives the body back as written.
///
/// `None` when the body cannot be read, a coordinate is out of range (a
/// Lambert 2008 one outside [`lambert_in_range`], a CRS84 one outside
/// [`lon_lat_in_range`]), or splitting would add more than
/// [`MAX_ADDED_VERTICES`].
pub fn convert_wkt_body(body: &str, from: Crs, to: Crs, decimals: Option<usize>) -> Option<String> {
    // Saturates for an absurd length; the vertex budget then refuses it.
    let pieces = |metres: f64| ((metres / MAX_SEGMENT_METRES).ceil() as usize).max(1);
    match (from, to) {
        (Crs::Crs84, Crs::Crs84) | (Crs::Lambert2008, Crs::Lambert2008) => Some(body.to_owned()),
        (Crs::Lambert2008, Crs::Crs84) => rewrite_wkt(
            body,
            &mut |x, y| lambert_in_range(x, y).then(|| lambert2008_to_lon_lat(x, y)),
            decimals,
            Some(&|a: &[f64], b: &[f64]| pieces((b[0] - a[0]).hypot(b[1] - a[1]))),
        ),
        (Crs::Crs84, Crs::Lambert2008) => rewrite_wkt(
            body,
            &mut |lon, lat| lon_lat_in_range(lon, lat).then(|| lon_lat_to_lambert2008(lon, lat)),
            decimals,
            Some(&|a: &[f64], b: &[f64]| {
                let mean_latitude = ((a[1] + b[1]) / 2.0).to_radians();
                let east = (b[0] - a[0]) * mean_latitude.cos();
                pieces(east.hypot(b[1] - a[1]) * METRES_PER_DEGREE)
            }),
        ),
    }
}

/// The WKT body with every coordinate tuple's first two numbers replaced by
/// `convert(first, second)`, formatted with `decimals` (trailing zeros
/// dropped) or, with `None`, in full precision. No vertices are added.
///
/// `None` when the body is not a sequence of keywords and numeric tuples, a
/// tuple has fewer than two numbers, or `convert` refuses a tuple.
pub fn map_wkt_coordinates(
    body: &str,
    mut convert: impl FnMut(f64, f64) -> Option<(f64, f64)>,
    decimals: Option<usize>,
) -> Option<String> {
    rewrite_wkt(body, &mut convert, decimals, None)
}

/// How many pieces the segment between two tuples is split into.
type Pieces<'a> = &'a dyn Fn(&[f64], &[f64]) -> usize;

/// [`map_wkt_coordinates`], with each segment of a line or ring split into
/// `pieces(previous, next)` equal parts before converting. Point lists
/// (`POINT`, `MULTIPOINT`) are never split. Interpolated tuples interpolate
/// every ordinate, Z and M included. `None` once more than
/// [`MAX_ADDED_VERTICES`] would be added.
fn rewrite_wkt(
    body: &str,
    convert: &mut dyn FnMut(f64, f64) -> Option<(f64, f64)>,
    decimals: Option<usize>,
    pieces: Option<Pieces<'_>>,
) -> Option<String> {
    let mut out = String::with_capacity(body.len());
    // Per open bracket: whether its tuples form a line or ring.
    let mut open: Vec<bool> = Vec::new();
    let mut keyword_is_line = true;
    let mut previous: Option<Vec<f64>> = None;
    let mut added = 0usize;
    let mut start = 0;
    let delimiters = body
        .char_indices()
        .filter(|(_, c)| matches!(c, '(' | ')' | ','))
        .chain(std::iter::once((body.len(), '\0')));
    for (index, delimiter) in delimiters {
        let segment = body[start..index].trim();
        start = index + delimiter.len_utf8();
        match segment.chars().next() {
            None => {}
            Some(first) if first.is_ascii_alphabetic() => {
                let name = segment.split_whitespace().next().unwrap_or_default();
                keyword_is_line =
                    !name.eq_ignore_ascii_case("POINT") && !name.eq_ignore_ascii_case("MULTIPOINT");
                out.push_str(segment);
            }
            Some(_) => {
                let words: Vec<&str> = segment.split_whitespace().collect();
                let tuple = words
                    .iter()
                    .map(|word| word.parse::<f64>().ok())
                    .collect::<Option<Vec<f64>>>()?;
                if tuple.len() < 2 {
                    return None;
                }
                // The tuple itself is checked before anything is added
                // towards it.
                let converted = convert(tuple[0], tuple[1])?;
                let in_line = open.last().copied().unwrap_or(false);
                if let (true, Some(pieces), Some(previous)) = (in_line, pieces, &previous) {
                    let count = pieces(previous, &tuple);
                    added = added.checked_add(count - 1)?;
                    if added > MAX_ADDED_VERTICES {
                        return None;
                    }
                    for step in 1..count {
                        let fraction = step as f64 / count as f64;
                        let between: Vec<f64> = previous
                            .iter()
                            .zip(&tuple)
                            .map(|(a, b)| a + (b - a) * fraction)
                            .collect();
                        let rest: Vec<String> = between[2..]
                            .iter()
                            .map(|value| format_number(*value, None))
                            .collect();
                        write_tuple(&mut out, convert(between[0], between[1])?, &rest, decimals);
                        out.push_str(", ");
                    }
                }
                let rest: Vec<String> = words[2..].iter().map(|word| (*word).to_owned()).collect();
                write_tuple(&mut out, converted, &rest, decimals);
                previous = Some(tuple);
            }
        }
        match delimiter {
            '(' => {
                open.push(keyword_is_line);
                previous = None;
                out.push('(');
            }
            ')' => {
                open.pop();
                previous = None;
                out.push(')');
            }
            ',' => out.push_str(", "),
            _ => {}
        }
    }
    Some(out)
}

/// One converted tuple: its two converted numbers, then any further
/// ordinates as given.
fn write_tuple(out: &mut String, (a, b): (f64, f64), rest: &[String], decimals: Option<usize>) {
    out.push_str(&format_number(a, decimals));
    out.push(' ');
    out.push_str(&format_number(b, decimals));
    for ordinate in rest {
        out.push(' ');
        out.push_str(ordinate);
    }
}

/// `value` rounded to `decimals`, without trailing zeros; full precision for
/// `None`.
///
/// A value exactly halfway between two roundings goes away from zero, as
/// DuckDB and the consolidator frontend round: 649999.125 to 2 decimals is
/// 649999.13, -0.125 is -0.13. Every other value rounds to the nearer of the
/// two, judged on its exact binary value, so 1.005 (stored just below
/// 1.005) gives 1.
pub fn format_number(value: f64, decimals: Option<usize>) -> String {
    let Some(decimals) = decimals else {
        return value.to_string();
    };
    // Rust's formatting rounds an exact tie to even. The next float away
    // from zero is no longer a tie and rounds the same way as the tie should.
    let value = if is_decimal_tie(value, decimals) {
        if value > 0.0 {
            value.next_up()
        } else {
            value.next_down()
        }
    } else {
        value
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

/// Whether `value` lies exactly halfway between two numbers of `decimals`
/// decimals. Written as an odd integer times a power of two, the value is
/// such a tie exactly when that power is `2^-(decimals + 1)`: times
/// `10^decimals` it is then an odd number of halves.
fn is_decimal_tie(value: f64, decimals: usize) -> bool {
    if !value.is_finite() || value == 0.0 {
        return false;
    }
    let bits = value.to_bits();
    let biased_exponent = ((bits >> 52) & 0x7ff) as i64;
    let fraction = bits & ((1 << 52) - 1);
    let (mantissa, exponent) = if biased_exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1 << 52), biased_exponent - 1075)
    };
    let odd_exponent = exponent + i64::from(mantissa.trailing_zeros());
    i64::try_from(decimals).is_ok_and(|decimals| odd_exponent == -decimals - 1)
}

/// `value` rounded to `decimals`, ties away from zero as in
/// [`format_number`].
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

static LAMBERT_2008: std::sync::LazyLock<Lambert2008> = std::sync::LazyLock::new(Lambert2008::new);

/// Lambert 2008 X, Y (metres) of a longitude, latitude (degrees). Not rounded.
pub fn lon_lat_to_lambert2008(longitude: f64, latitude: f64) -> (f64, f64) {
    LAMBERT_2008.forward(longitude, latitude)
}

/// Longitude, latitude (degrees) of a Lambert 2008 X, Y (metres). Not rounded.
pub fn lambert2008_to_lon_lat(x: f64, y: f64) -> (f64, f64) {
    LAMBERT_2008.inverse(x, y)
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
        // `spargeo` compares the address exactly, so spaces inside the
        // brackets name no system here either.
        assert_eq!(
            split_wkt_literal("< http://www.opengis.net/def/crs/OGC/1.3/CRS84 > POINT(4 50)"),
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

    /// The numbers of a WKT body, in order.
    fn numbers(body: &str) -> Vec<f64> {
        body.split(|c: char| !(c.is_ascii_digit() || c == '.' || c == '-'))
            .filter(|word| !word.is_empty())
            .map(|word| word.parse().unwrap())
            .collect()
    }

    #[test]
    fn lambert_body_reads_as_degrees() {
        let body = wkt_body_in_crs84(
            "<http://www.opengis.net/def/crs/EPSG/0/3812> POINT(649999.72 670000.54)",
        )
        .unwrap();
        // pyproj: 4.368752611705384, 50.840412437913685
        let [lon, lat] = numbers(&body)[..] else {
            panic!("{body}")
        };
        assert!((lon - 4.368_752_611_705_384).abs() < MM_DEGREES, "{body}");
        assert!((lat - 50.840_412_437_913_685).abs() < MM_DEGREES, "{body}");
        assert_eq!(
            wkt_body_in_crs84("POINT(4.123456789 50.1)").as_deref(),
            Some("POINT(4.123456789 50.1)")
        );
    }

    /// A 1.2 km edge becomes three pieces of 400 m; a point list never gets
    /// extra points.
    #[test]
    fn long_edges_get_vertices_before_converting() {
        let same = Crs::Lambert2008;
        let to_lambert = |body: &str| {
            let degrees = convert_wkt_body(body, same, Crs::Crs84, None).unwrap();
            convert_wkt_body(&degrees, Crs::Crs84, same, Some(2)).unwrap()
        };
        assert_eq!(
            to_lambert("LINESTRING(650000 670000, 651200 670000)"),
            "LINESTRING(650000 670000, 650400 670000, 650800 670000, 651200 670000)"
        );
        assert_eq!(
            to_lambert("MULTIPOINT(650000 670000, 651200 670000)"),
            "MULTIPOINT(650000 670000, 651200 670000)"
        );
        // Rings are split ring by ring, never across a ring boundary.
        assert_eq!(
            to_lambert(
                "POLYGON((650000 670000, 650600 670000, 650000 670000), \
                 (652000 672000, 652100 672000, 652000 672000))"
            ),
            "POLYGON((650000 670000, 650300 670000, 650600 670000, 650300 670000, \
             650000 670000), (652000 672000, 652100 672000, 652000 672000))"
        );
    }

    /// Lambert 2008 coordinates far outside Belgium, and bodies that would
    /// gain more than the vertex budget, are refused rather than built.
    #[test]
    fn refuses_what_would_build_a_huge_geometry() {
        let lambert = Crs::Lambert2008;
        assert_eq!(
            convert_wkt_body("POLYGON((0 0, 9e9 0, 0 0))", lambert, Crs::Crs84, None),
            None
        );
        assert_eq!(
            convert_wkt_body("POINT(650000 900000)", lambert, Crs::Crs84, None),
            None
        );
        // Belgium's corners, in range, but edges going back and forth
        // across it until they would add more than the budget.
        let edge = "440000 470000, 860000 840000";
        let mut ring = vec![edge; 12];
        ring.push("440000 470000");
        let body = format!("LINESTRING({})", ring.join(", "));
        assert_eq!(convert_wkt_body(&body, lambert, Crs::Crs84, None), None);
        // A whole-world degree edge is refused the same way.
        assert_eq!(
            convert_wkt_body(
                "POLYGON((-179 0, 179 0, -179 1, -179 0))",
                Crs::Crs84,
                lambert,
                None
            ),
            None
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

    /// Exact halfway values round away from zero, as DuckDB and the
    /// frontend write them; everything else rounds to the nearer value of
    /// its exact binary value.
    #[test]
    fn exact_ties_round_away_from_zero() {
        assert_eq!(format_number(649_999.125, Some(2)), "649999.13");
        assert_eq!(format_number(649_999.375, Some(2)), "649999.38");
        assert_eq!(format_number(-0.125, Some(2)), "-0.13");
        // A CRS84 tie at 7 decimals is an odd multiple of 2^-8.
        assert_eq!(format_number(-0.128_906_25, Some(7)), "-0.1289063");
        assert_eq!(format_number(4.128_906_25, Some(7)), "4.1289063");
        // Near ties that are not exact ties: 649999.1249999999 lies below
        // the tie, and 1.005 is stored as 1.00499999999999989...
        assert_eq!(format_number(649_999.124_999_999_9, Some(2)), "649999.12");
        assert_eq!(format_number(1.005, Some(2)), "1");
        assert_eq!(format_number(-0.15, Some(1)), "-0.1");
        assert_eq!(round_to(649_999.125, LAMBERT_DECIMALS), 649_999.13);
    }
}
