//! Coordinates explicitly labeled inside camera comments.
use regex::Regex;
use std::{
    fs::File,
    io::{self, BufReader, Read, Seek, SeekFrom},
    path::Path,
    sync::LazyLock,
};

pub(super) fn pair(text: &str) -> Option<(f64, f64)> {
    static FIELD: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(lat(?:itude)?|lon(?:gitude)?)\s*[:=]\s*([+-]?[0-9]+(?:\.[0-9]+)?)")
            .unwrap()
    });
    let (mut lat, mut lon) = (None, None);
    for fields in FIELD.captures_iter(text) {
        let value = fields.get(2)?;
        let rest = &text[value.end()..];
        // A hemisphere suffix or decimal comma would change the numeric interpretation.
        let suffix = rest
            .trim_start()
            .split(|c: char| !c.is_ascii_alphabetic())
            .next()
            .unwrap_or("");
        if ["N", "S", "E", "W"]
            .iter()
            .any(|h| suffix.eq_ignore_ascii_case(h))
            || rest
                .strip_prefix(',')
                .is_some_and(|s| s.starts_with(|c: char| c.is_ascii_digit()))
        {
            return None;
        }
        if rest
            .chars()
            .next()
            .is_some_and(|c| !c.is_whitespace() && !",;|\0".contains(c))
        {
            return None;
        }
        let n = value.as_str().parse::<f64>().ok()?;
        let (slot, max) = if fields[1].to_ascii_lowercase().starts_with("lat") {
            (&mut lat, 90.)
        } else {
            (&mut lon, 180.)
        };
        if !n.is_finite() || n.abs() > max || slot.replace(n).is_some_and(|prev| prev != n) {
            return None;
        }
    }
    let pair = (lat?, lon?);
    (pair != (0.0, 0.0)).then_some(pair)
}

fn jpeg(file: &mut BufReader<File>) -> io::Result<Option<(f64, f64)>> {
    let mut marker = [0; 2];
    file.read_exact(&mut marker)?;
    if marker != [255, 216] {
        return Ok(None);
    }
    loop {
        file.read_exact(&mut marker)?;
        if marker[0] != 255 {
            return Ok(None);
        }
        while marker[1] == 255 {
            file.read_exact(&mut marker[1..])?;
        }
        if matches!(marker[1], 0xda | 0xd9) {
            return Ok(None);
        }
        let mut len = [0; 2];
        file.read_exact(&mut len)?;
        let Some(n) = u16::from_be_bytes(len).checked_sub(2) else {
            return Ok(None);
        };
        if matches!(marker[1], 0xfe | 0xe1) {
            let mut bytes = vec![0; n as usize];
            file.read_exact(&mut bytes)?;
            let coords = if marker[1] == 0xfe {
                pair(&String::from_utf8_lossy(&bytes))
            } else {
                bytes.strip_prefix(b"Exif\0\0").and_then(|tiff| {
                    let exif = exif::Reader::new().read_raw(tiff.to_vec()).ok()?;
                    // Windows XPComment is UTF-16LE, regardless of TIFF byte order.
                    let field =
                        exif.get_field(exif::Tag(exif::Context::Tiff, 0x9c9c), exif::In::PRIMARY)?;
                    let exif::Value::Byte(raw) = &field.value else {
                        return None;
                    };
                    let words: Vec<_> = raw
                        .chunks_exact(2)
                        .map(|c| u16::from_le_bytes([c[0], c[1]]))
                        .collect();
                    pair(&String::from_utf16(&words).ok()?)
                })
            };
            if let Some(coords) = coords {
                return Ok(Some(coords));
            }
        } else {
            file.seek_relative(i64::from(n))?;
        }
    }
}

// QuickTime's iTunes comment lives in moov/udta/meta/ilst/©cmt/data.
// Seek over media samples, even when moov is at the end of a recording.
fn boxes(file: &mut BufReader<File>, end: u64, parent: &[u8; 4]) -> io::Result<Option<(f64, f64)>> {
    loop {
        let start = file.stream_position()?;
        if end.saturating_sub(start) < 8 {
            break;
        }
        let mut head = [0; 8];
        file.read_exact(&mut head)?;
        let n = u32::from_be_bytes(head[..4].try_into().unwrap());
        let size = match n {
            0 => end - start,
            1 => {
                let mut b = [0; 8];
                file.read_exact(&mut b)?;
                u64::from_be_bytes(b)
            }
            _ => u64::from(n),
        };
        let header_end = file.stream_position()?;
        let Some(next) = start
            .checked_add(size)
            .filter(|p| *p <= end && *p >= header_end)
        else {
            return Ok(None);
        };
        let kind: &[u8; 4] = head[4..].try_into().unwrap();
        let body = next - header_end;
        if matches!(
            (parent, kind),
            (b"root", b"moov")
                | (b"moov", b"udta")
                | (b"udta" | b"moov", b"meta")
                | (b"meta", b"ilst")
                | (b"ilst", b"\xa9cmt")
        ) {
            if kind != b"meta" || body >= 4 {
                if kind == b"meta" {
                    file.seek_relative(4)?;
                }
                if let Some(p) = boxes(file, next, kind)? {
                    return Ok(Some(p));
                }
            }
        } else if parent == b"\xa9cmt" && kind == b"data" && (8..=65536).contains(&body) {
            file.seek_relative(8)?;
            let mut text = vec![0; (body - 8) as usize];
            file.read_exact(&mut text)?;
            if let Some(p) = pair(&String::from_utf8_lossy(&text)) {
                return Ok(Some(p));
            }
        }
        file.seek(SeekFrom::Start(next))?;
    }
    Ok(None)
}

pub(super) fn media(path: &Path) -> Option<(f64, f64)> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    if !matches!(ext.as_str(), "jpg" | "jpeg" | "mp4" | "mov") {
        return None;
    }
    let mut file = BufReader::new(File::open(path).ok()?);
    if ext == "jpg" || ext == "jpeg" {
        jpeg(&mut file).ok()?
    } else {
        let end = file.get_ref().metadata().ok()?.len();
        boxes(&mut file, end, b"root").ok()?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn labeled_coordinates_require_a_complete_valid_pair() {
        assert_eq!(pair("TEMP:4,LON:-100.5,lAtitude=0"), Some((0., -100.5)));
        for s in [
            "1, 2",
            "lat:0 lon:0",
            "lat:91 lon:10",
            "lat:2 lon:4E",
            "lat:4",
            "lat:2 S lon:3 E",
            "lat:2,4 lon:3",
            "lat:1 lat:2 lon:3",
        ] {
            assert_eq!(pair(s), None);
        }
    }
}
