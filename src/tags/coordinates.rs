use super::comment_gps;
use std::path::Path;
use xmp_toolkit::{XmpMeta, XmpValue, xmp_ns};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Coordinates {
    latitude: f64,
    longitude: f64,
}

impl Coordinates {
    pub(super) fn from_pair((latitude, longitude): (f64, f64)) -> Option<Self> {
        (latitude.abs() <= 90.0
            && longitude.abs() <= 180.0
            && (latitude != 0.0 || longitude != 0.0))
            .then_some(Self {
                latitude: if latitude == 0.0 { 0.0 } else { latitude },
                longitude: if longitude == 0.0 { 0.0 } else { longitude },
            })
    }

    pub(super) fn csv(self) -> (String, String) {
        (
            format!("{:.6}", self.latitude),
            format!("{:.6}", self.longitude),
        )
    }

    pub(super) fn write(self, xmp: &mut XmpMeta) -> anyhow::Result<()> {
        for (name, value, pos, neg) in [
            ("GPSLatitude", self.latitude, 'N', 'S'),
            ("GPSLongitude", self.longitude, 'E', 'W'),
        ] {
            // Round once before splitting so minutes can carry into the next degree.
            const SCALE: u64 = 10_000_000_000;
            let ticks = (value.abs() * 60.0 * SCALE as f64).round() as u64;
            let degrees = ticks / (60 * SCALE);
            let minutes = ticks / SCALE % 60;
            let fraction = ticks % SCALE;
            let direction = if value < 0.0 { neg } else { pos };
            xmp.set_property(
                xmp_ns::EXIF,
                name,
                &XmpValue::new(format!("{degrees},{minutes}.{fraction:010}{direction}")),
            )?;
        }
        Ok(())
    }
}

fn gps_value(raw: &str, positive: char, negative: char) -> Option<f64> {
    let raw = raw.trim();
    let (body, sign) = if let Some(s) = raw.strip_suffix(positive) {
        (s, 1.0)
    } else if let Some(s) = raw.strip_suffix(negative) {
        (s, -1.0)
    } else {
        return raw.parse().ok();
    };
    let mut parts = body.split(',');
    let degrees: f64 = parts.next()?.parse().ok()?;
    let minutes: f64 = parts.next()?.parse().ok()?;
    let seconds = parts.next().unwrap_or("0").parse::<f64>().ok()?;
    (degrees >= 0.
        && (0.0..60.).contains(&minutes)
        && (0.0..60.).contains(&seconds)
        && parts.next().is_none())
    .then_some(sign * (degrees + minutes / 60. + seconds / 3600.))
}

// A sidecar read never falls back to its sibling media. A media read may also inspect
// container comments that the XMP toolkit does not expose.
pub(super) fn coordinates(xmp: Option<&XmpMeta>, media: Option<&Path>) -> Option<Coordinates> {
    xmp.and_then(|xmp| {
        let lat = xmp.property(xmp_ns::EXIF, "GPSLatitude")?;
        let lon = xmp.property(xmp_ns::EXIF, "GPSLongitude")?;
        Coordinates::from_pair((
            gps_value(&lat.value, 'N', 'S')?,
            gps_value(&lon.value, 'E', 'W')?,
        ))
    })
    .or_else(|| {
        let xmp = xmp?;
        [
            (xmp_ns::EXIF, "UserComment"),
            (xmp_ns::DC, "description"),
            (xmp_ns::TIFF, "ImageDescription"),
        ]
        .into_iter()
        .find_map(|(ns, name)| {
            xmp.property(ns, name)
                .and_then(|p| comment_gps::pair(&p.value))
                .or_else(|| {
                    xmp.property_array(ns, name)
                        .find_map(|p| comment_gps::pair(&p.value))
                })
        })
    })
    .or_else(|| comment_gps::media(media?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rounding_carries_to_the_next_degree_and_negative_zero_is_normalized() {
        let almost_forty = 40.0_f64.next_down();
        let coords = Coordinates::from_pair((-almost_forty, -0.0)).unwrap();
        let mut xmp = XmpMeta::default();
        coords.write(&mut xmp).unwrap();
        assert_eq!(
            xmp.property(xmp_ns::EXIF, "GPSLatitude").unwrap().value,
            "40,0.0000000000S"
        );
        assert_eq!(coordinates(Some(&xmp), None).unwrap().csv(), coords.csv());
        assert_eq!(coords.csv().1, "0.000000");
    }
    #[test]
    fn placeholder_falls_back_to_comments_and_valid_standard_pair_wins() {
        let mut xmp = XmpMeta::default();
        for (field, value) in [
            ("GPSLatitude", "0,0N"),
            ("GPSLongitude", "0,0E"),
            ("UserComment", "lat:-12.25 lon:0"),
        ] {
            xmp.set_property(xmp_ns::EXIF, field, &XmpValue::new(value.to_owned()))
                .unwrap();
        }
        let gps = coordinates(Some(&xmp), None).unwrap();
        assert_eq!((gps.latitude, gps.longitude), (-12.25, 0.0));
        xmp.set_property(
            xmp_ns::EXIF,
            "GPSLatitude",
            &XmpValue::new("48,30,0N".to_owned()),
        )
        .unwrap();
        assert_eq!(coordinates(Some(&xmp), None).unwrap().latitude, 48.5);
    }
}
