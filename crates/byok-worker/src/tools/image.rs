//! Images for a model, no larger than what the vendors take.

use super::text::size;
use super::{Answer, Image, MAX_FILE, Stop};
use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, ImageResult, Limits};
use std::io::Cursor;

const MAX_SIDE: u32 = 2000;
/// A frame to pi-runtime holds 4 MiB, and base64 makes four characters of three bytes. Pi allows
/// 4.5 MB of base64.
const MAX_IMAGE: usize = 3_000_000;

/// The type of an image that a model can get, from the start of the file.
pub(super) fn kind(start: &[u8]) -> Option<ImageFormat> {
    let number = |at: usize| {
        let bytes = start.get(at..at + 4)?;
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    };
    if start.starts_with(b"\xff\xd8\xff") {
        return (start.get(3) != Some(&0xf7)).then_some(ImageFormat::Jpeg);
    }
    if start.starts_with(b"\x89PNG\r\n\x1a\n") {
        let header = start.get(8..16) == Some(b"\0\0\0\x0dIHDR".as_slice());
        return (header && !is_animated(start)).then_some(ImageFormat::Png);
    }
    if start.starts_with(b"GIF87a") || start.starts_with(b"GIF89a") {
        return Some(ImageFormat::Gif);
    }
    if start.starts_with(b"RIFF") && start.get(8..12) == Some(b"WEBP") {
        return Some(ImageFormat::WebP);
    }
    // Text can begin with BM too, so the header must make sense.
    let known = number(14).is_some_and(|header| header == 12 || (40..=124).contains(&header));
    (start.starts_with(b"BM") && known).then_some(ImageFormat::Bmp)
}

/// An animated PNG says so before its first pixels.
fn is_animated(png: &[u8]) -> bool {
    let mut at = 8;
    while let Some(chunk) = png.get(at..at + 8) {
        let (length, name) = chunk.split_at(4);
        if name == b"acTL" {
            return true;
        }
        if name == b"IDAT" {
            return false;
        }
        let length = length
            .iter()
            .fold(0, |sum, byte| sum << 8 | usize::from(*byte));
        at += 12 + length;
    }
    false
}

pub(super) fn answer(bytes: &[u8], kind: ImageFormat, stop: &Stop) -> Result<Answer, String> {
    if bytes.len() > MAX_FILE {
        return Err(format!("The image is larger than {}.", size(MAX_FILE)));
    }
    // A model takes no BMP.
    let shown = if kind == ImageFormat::Bmp {
        ImageFormat::Png
    } else {
        kind
    };
    let mut notes = vec![format!("Read image file [{}]", kind.to_mime_type())];
    let image = decoded(bytes, kind);
    let result = match image {
        Ok(image) if kind != shown => {
            notes.push("[Image converted from image/bmp to image/png.]".into());
            match encoded(&image, ImageFormat::Png) {
                Ok(png) if fits(&image) && png.len() <= MAX_IMAGE => Some((png, shown)),
                _ => smaller(&image, MAX_IMAGE, &mut notes, stop)?,
            }
        }
        Ok(image) if fits(&image) && bytes.len() <= MAX_IMAGE => Some((bytes.into(), shown)),
        Ok(image) => smaller(&image, MAX_IMAGE, &mut notes, stop)?,
        Err(_) => None,
    };
    let Some((bytes, sent)) = result else {
        let why = if kind != shown && notes.len() == 1 {
            "converted to a supported inline image format"
        } else {
            "resized below the inline image size limit"
        };
        return Ok(format!("{}\n[Image omitted: could not be {why}.]", notes[0]).into());
    };
    notes[0] = format!("Read image file [{}]", sent.to_mime_type());
    Ok(Answer {
        text: notes.join("\n"),
        image: Some(Image {
            mime_type: sent.to_mime_type(),
            bytes,
        }),
        details: None,
        failed: false,
    })
}

fn fits(image: &DynamicImage) -> bool {
    image.width() <= MAX_SIDE && image.height() <= MAX_SIDE
}

/// An image that a user attaches, in `limit` bytes at most.
pub(crate) fn attached(bytes: Vec<u8>, limit: usize) -> Result<Image, String> {
    use ImageFormat::{Gif, Jpeg, Png, WebP};
    let kind = image::guess_format(&bytes).map_err(|error| error.to_string())?;
    if ![Png, Jpeg, Gif, WebP].contains(&kind) {
        return Err(format!("no model takes {}", kind.to_mime_type()));
    }
    let image = decoded(&bytes, kind).map_err(|error| error.to_string())?;
    let limit = limit.min(MAX_IMAGE);
    let (bytes, kind) = if fits(&image) && bytes.len() <= limit {
        (bytes, kind)
    } else {
        let smaller = smaller(&image, limit, &mut Vec::new(), &Stop::default())?;
        smaller.ok_or_else(|| format!("it cannot be made smaller than {}", size(limit)))?
    };
    Ok(Image {
        mime_type: kind.to_mime_type(),
        bytes,
    })
}

/// Upright, as the camera has noted it.
fn decoded(bytes: &[u8], kind: ImageFormat) -> ImageResult<DynamicImage> {
    let mut decoder = ImageReader::with_format(Cursor::new(bytes), kind).into_decoder()?;
    let orientation = decoder.orientation()?;
    // `from_decoder` does not look at the limits. A small file can hold a huge image.
    Limits::default().reserve(decoder.total_bytes())?;
    let mut image = DynamicImage::from_decoder(decoder)?;
    image.apply_orientation(orientation);
    Ok(image)
}

fn encoded(image: &DynamicImage, kind: ImageFormat) -> ImageResult<Vec<u8>> {
    let mut bytes = Cursor::new(Vec::new());
    image.write_to(&mut bytes, kind)?;
    Ok(bytes.into_inner())
}

fn jpeg(image: &DynamicImage, quality: u8) -> ImageResult<Vec<u8>> {
    let mut bytes = Vec::new();
    JpegEncoder::new_with_quality(&mut bytes, quality).encode_image(&image.to_rgb8())?;
    Ok(bytes)
}

/// Makes the image smaller until it fits, and tells the model by how much.
fn smaller(
    image: &DynamicImage,
    limit: usize,
    notes: &mut Vec<String>,
    stop: &Stop,
) -> Result<Option<(Vec<u8>, ImageFormat)>, String> {
    let (width, height) = (image.width(), image.height());
    let scaled = |side: u32, by: u32, of: u32| {
        (f64::from(side) * f64::from(by) / f64::from(of))
            .round()
            .max(1.0) as u32
    };
    let mut to = (width, height);
    if to.0 > MAX_SIDE {
        to = (MAX_SIDE, scaled(to.1, MAX_SIDE, to.0));
    }
    if to.1 > MAX_SIDE {
        to = (scaled(to.0, MAX_SIDE, to.1), MAX_SIDE);
    }
    loop {
        stop.check()?;
        let resized = image.resize_exact(to.0, to.1, FilterType::Lanczos3);
        let png = encoded(&resized, ImageFormat::Png).map(|bytes| (bytes, ImageFormat::Png));
        let as_jpeg = |quality| jpeg(&resized, quality).map(|bytes| (bytes, ImageFormat::Jpeg));
        let mut first: Vec<_> = [png, as_jpeg(80)].into_iter().flatten().collect();
        first.sort_by_key(|(bytes, _)| bytes.len());
        let worse = [70, 55, 40]
            .into_iter()
            .filter_map(|quality| as_jpeg(quality).ok());
        let fitting = first
            .into_iter()
            .chain(worse)
            .find(|(bytes, _)| bytes.len() <= limit);
        if let Some(fitting) = fitting {
            notes.push(format!(
                "[Image: original {width}x{height}, displayed at {}x{}. Multiply coordinates by \
                 {:.2} to map to original image.]",
                to.0,
                to.1,
                f64::from(width) / f64::from(to.0)
            ));
            return Ok(Some(fitting));
        }
        if to == (1, 1) {
            return Ok(None);
        }
        to = ((to.0 * 3 / 4).max(1), (to.1 * 3 / 4).max(1));
    }
}

#[test]
fn an_image_that_takes_too_much_memory_is_refused_before_it_is_decoded() {
    let mut bmp = vec![0; 54];
    bmp[..2].copy_from_slice(b"BM");
    for (at, value) in [
        (10, 54),
        (14, 40),
        (18, 20_000),
        (22, 20_000),
        (26, 0x18_0001),
    ] {
        bmp[at..at + 4].copy_from_slice(&u32::to_le_bytes(value));
    }
    let error = decoded(&bmp, ImageFormat::Bmp).unwrap_err();
    assert!(matches!(error, image::ImageError::Limits(_)), "{error}");
}

#[test]
fn an_image_that_is_too_large_for_a_frame_is_encoded_again() {
    let mut png = encoded(&DynamicImage::new_rgb8(3, 2), ImageFormat::Png).unwrap();
    // A decoder does not look at what comes after the end.
    png.resize(MAX_IMAGE + 1, 0);
    let answer = answer(&png, ImageFormat::Png, &Stop::default()).unwrap();
    assert!(answer.image.unwrap().bytes.len() <= MAX_IMAGE);
}
