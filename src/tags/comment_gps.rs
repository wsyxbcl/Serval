//! Coordinates explicitly labeled inside camera comments.
use super::coordinates::Coordinates;
use regex::Regex;
use std::{
    fs::File,
    io::{self, BufReader, Read, Seek, SeekFrom},
    path::Path,
    sync::LazyLock,
};

pub(super) fn pair(text: &str) -> Option<Coordinates> {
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
            .is_some_and(|c| !c.is_whitespace() && !",;|)]\0".contains(c))
        {
            return None;
        }
        let number = value.as_str().parse::<f64>().ok()?;
        let slot = if fields[1].to_ascii_lowercase().starts_with("lat") {
            &mut lat
        } else {
            &mut lon
        };
        if slot
            .replace(number)
            .is_some_and(|previous| previous != number)
        {
            return None;
        }
    }
    Coordinates::from_pair((lat?, lon?))
}

const JPEG_MARKER: u8 = 0xff;
const JPEG_SOI: [u8; 2] = [JPEG_MARKER, 0xd8];
const JPEG_SOS: u8 = 0xda;
const JPEG_EOI: u8 = 0xd9;
const JPEG_COM: u8 = 0xfe;

fn jpeg(file: &mut BufReader<File>) -> io::Result<Option<Coordinates>> {
    let mut marker = [0; 2];
    file.read_exact(&mut marker)?;
    if marker != JPEG_SOI {
        return Ok(None);
    }
    loop {
        file.read_exact(&mut marker)?;
        if marker[0] != JPEG_MARKER {
            return Ok(None);
        }
        while marker[1] == JPEG_MARKER {
            file.read_exact(&mut marker[1..])?;
        }
        if matches!(marker[1], JPEG_SOS | JPEG_EOI) {
            return Ok(None);
        }
        let mut len = [0; 2];
        file.read_exact(&mut len)?;
        let Some(payload_size) = u16::from_be_bytes(len).checked_sub(2) else {
            return Ok(None);
        };
        if marker[1] == JPEG_COM {
            let mut bytes = vec![0; payload_size as usize];
            file.read_exact(&mut bytes)?;
            if let Some(coords) = pair(&String::from_utf8_lossy(&bytes)) {
                return Ok(Some(coords));
            }
        } else {
            file.seek_relative(i64::from(payload_size))?;
        }
    }
}

// QuickTime's iTunes comment lives in moov/udta/meta/ilst/©cmt/data.
// Seek over media samples, even when moov is at the end of a recording.
fn boxes(
    file: &mut BufReader<File>,
    end: u64,
    parent: &[u8; 4],
) -> io::Result<Option<Coordinates>> {
    loop {
        let start = file.stream_position()?;
        if end.saturating_sub(start) < 8 {
            break;
        }
        let mut head = [0; 8];
        file.read_exact(&mut head)?;
        let size_field = u32::from_be_bytes(head[..4].try_into().unwrap());
        let box_size = match size_field {
            0 => end - start,
            1 => {
                if end - start < 16 {
                    return Ok(None);
                }
                let mut extended_size = [0; 8];
                file.read_exact(&mut extended_size)?;
                u64::from_be_bytes(extended_size)
            }
            _ => u64::from(size_field),
        };
        let header_end = file.stream_position()?;
        let Some(next) = start
            .checked_add(box_size)
            .filter(|&box_end| box_end <= end && box_end >= header_end)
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
            if kind == b"meta" && body >= 4 {
                // ISO meta starts with zero version/flags. QuickTime may start with a child atom.
                let mut prefix = [0; 4];
                file.read_exact(&mut prefix)?;
                if prefix != [0; 4] {
                    file.seek(SeekFrom::Start(header_end))?;
                }
            }
            if let Some(coords) = boxes(file, next, kind)? {
                return Ok(Some(coords));
            }
        } else if parent == b"\xa9cmt" && kind == b"data" && (8..=65536).contains(&body) {
            let mut data_header = [0; 8];
            file.read_exact(&mut data_header)?;
            let mut payload = vec![0; (body - 8) as usize];
            file.read_exact(&mut payload)?;
            let encoding = u32::from_be_bytes(data_header[..4].try_into().unwrap());
            let coords = match encoding {
                1 => std::str::from_utf8(&payload).ok().and_then(pair),
                2 if payload.len().is_multiple_of(2) => {
                    let words: Vec<_> = payload
                        .chunks_exact(2)
                        .map(|bytes| u16::from_be_bytes([bytes[0], bytes[1]]))
                        .collect();
                    String::from_utf16(&words).ok().as_deref().and_then(pair)
                }
                _ => None,
            };
            if coords.is_some() {
                return Ok(coords);
            }
        }
        file.seek(SeekFrom::Start(next))?;
    }
    Ok(None)
}

pub(super) fn media(path: &Path) -> Option<Coordinates> {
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
    fn reads_mp4_and_quicktime_comment_atoms() {
        fn atom(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
            let size = (8 + payload.len()) as u32;
            [size.to_be_bytes().as_slice(), kind, payload].concat()
        }
        let dir = tempfile::tempdir().unwrap();
        let comment = "(lat=30.5, lon=104.2)";
        let expected = Coordinates::from_pair((30.5, 104.2));
        for (name, prefix, encoding) in [
            ("camera.mp4", &[0; 4][..], 1u32),
            ("camera.mov", &[][..], 2u32),
        ] {
            let text = if encoding == 2 {
                comment.encode_utf16().flat_map(u16::to_be_bytes).collect()
            } else {
                comment.as_bytes().to_vec()
            };
            let data = [encoding.to_be_bytes().as_slice(), &[0; 4], &text].concat();
            let item = atom(b"\xa9cmt", &atom(b"data", &data));
            let meta = atom(b"meta", &[prefix, &atom(b"ilst", &item)].concat());
            let path = dir.path().join(name);
            std::fs::write(&path, atom(b"moov", &atom(b"udta", &meta))).unwrap();
            assert_eq!(media(&path), expected, "{name}");
        }
    }
    #[test]
    fn labeled_coordinates_require_a_complete_valid_pair() {
        assert_eq!(
            pair("TEMP:4,LON:-100.5,lAtitude=0"),
            Coordinates::from_pair((0., -100.5))
        );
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
